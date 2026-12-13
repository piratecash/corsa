package chatlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// layered_delivery.go holds the writes of the two delivery statuses that
// layered direct messages add (migration 0010):
//
//   - awaiting_key — an outgoing message held, sealed locally, until the
//     recipient's layer key is known. It is inserted by AppendAwaitingKey
//     and leaves that status only by ReplaceAwaitingKey or by a local
//     verdict; it never reaches the node.
//   - undeliverable — the terminal status of an outgoing message, with its
//     domain.UndeliverableReason in metadata.
//
// Every status change here asks domain.DeliveryTransitionAllowed, through
// the table, and writes with a conditional UPDATE whose WHERE clause is that
// table: two writers racing on one row cannot both succeed, and a row that
// moved on meanwhile is simply not matched.

// metadataUndeliverableReason is the metadata key of a terminal row's
// reason. It is present exactly while the row is undeliverable.
const metadataUndeliverableReason = "undeliverable_reason"

// metadataUnreadableReported marks a confirmed row its recipient reported
// unreadable afterwards: too late to change the status, kept for the view.
const metadataUnreadableReported = "unreadable_reported"

// Metadata keys of the unsigned-receipt tally of a layered row.
const (
	metadataUnsignedDeliveredCount   = "unsigned_delivered_count"
	metadataUnsignedDeliveredFirstAt = "unsigned_delivered_first_at"
	metadataUnsignedDeliveredLastAt  = "unsigned_delivered_last_at"
)

// metadataObjectSQL is a row's metadata as a JSON object. A blob that is
// not one is replaced by an empty object: json_set and json_patch on a
// non-object return it unchanged while still counting the row as written.
const metadataObjectSQL = `CASE WHEN metadata IS NULL OR NOT json_valid(metadata) OR json_type(metadata) <> 'object' THEN '{}' ELSE metadata END`

// metadataTextSQL reads one top-level text member of a row's metadata, NULL
// for metadata that is not valid JSON. json_extract itself fails on invalid
// JSON, which would turn one damaged row into an error for the whole query.
func metadataTextSQL(key string) string {
	return `CASE WHEN json_valid(metadata) THEN json_extract(metadata, '$.` + key + `') END`
}

// AwaitingKeyReplacement is what ReplaceAwaitingKey did.
type AwaitingKeyReplacement uint8

const (
	// AwaitingKeyReplaced — the pending row now holds the sealed envelope,
	// in place: same rowid, same position in the conversation.
	AwaitingKeyReplaced AwaitingKeyReplacement = iota + 1
	// AwaitingKeyRowGone — no row under that reference awaits a key: the
	// message was deleted, or an earlier call already replaced it. Nothing
	// was written, and nothing may be sent for it.
	AwaitingKeyRowGone
)

// UnsignedDeliveredOutcome is what RecordUnsignedDelivered did with one
// unsigned delivered receipt.
type UnsignedDeliveredOutcome uint8

const (
	// UnsignedDeliveredNotApplicable — no sent layered row under that
	// reference: missing, already past sent, or not of a layer profile. The
	// limit does not apply and nothing was counted.
	UnsignedDeliveredNotApplicable UnsignedDeliveredOutcome = iota + 1
	// UnsignedDeliveredNotCounted — the receipt came too soon after the
	// previous counted one and the limit is not reached.
	UnsignedDeliveredNotCounted
	// UnsignedDeliveredCounted — the receipt was counted; the limit is not
	// reached.
	UnsignedDeliveredCounted
	// UnsignedDeliveredLimitReached — the limit is reached, whether or not
	// this receipt counted: the message is to be settled no_signed_receipt.
	UnsignedDeliveredLimitReached
)

var unsignedDeliveredOutcomeNames = map[UnsignedDeliveredOutcome]string{
	UnsignedDeliveredNotApplicable: "not_applicable",
	UnsignedDeliveredNotCounted:    "not_counted",
	UnsignedDeliveredCounted:       "counted",
	UnsignedDeliveredLimitReached:  "limit_reached",
}

// String returns the log label of the outcome.
func (o UnsignedDeliveredOutcome) String() string {
	if name, ok := unsignedDeliveredOutcomeNames[o]; ok {
		return name
	}
	return fmt.Sprintf("unknown(%d)", uint8(o))
}

// AppendAwaitingKey inserts an outgoing message that waits for the
// recipient's layer key. It is born never emitted and not on the wire, in
// the same write that creates it: deleting it must never ask the peer about
// a message the peer cannot have, and its badge must not claim it went out.
// The caller's metadata keys (the decision snapshot) are kept.
//
// Reports whether the row was inserted; false means a row with that exact
// reference already exists. A malformed entry is ErrInvalidEntry.
func (s *Store) AppendAwaitingKey(ctx context.Context, entry Entry) (bool, error) {
	if entry.DeliveryStatus != "" && entry.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		return false, fmt.Errorf("%w: a pending message is stored as %s, not %s", ErrInvalidEntry, domain.DeliveryStatusAwaitingKey, entry.DeliveryStatus)
	}
	if entry.Sender != s.identityAddr.String() || entry.Recipient == "" || entry.Recipient == entry.Sender {
		return false, fmt.Errorf("%w: a pending message is this identity's own message to a contact", ErrInvalidEntry)
	}
	if !validFlag(entry.Flag) {
		return false, fmt.Errorf("%w: flag %q", ErrInvalidEntry, entry.Flag)
	}
	metadata, err := withNeverEmitted(entry.Metadata)
	if err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO messages (id, topic, sender, recipient, body, flag, delivery_status, ttl_seconds, metadata, created_at)
		 VALUES (?, 'dm', ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(topic,id,sender,recipient) DO NOTHING`,
		entry.ID, entry.Sender, entry.Recipient, entry.Body, entry.Flag,
		domain.DeliveryStatusAwaitingKey, entry.TTLSeconds, metadata, entry.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("chatlog: insert pending %s: %w", entry.ID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

// withNeverEmitted returns metadata with never_emitted set and on_wire
// explicitly false (see NeverEmittedMetadata), keeping every other key.
func withNeverEmitted(metadata string) (string, error) {
	if strings.TrimSpace(metadata) == "" {
		return NeverEmittedMetadata, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(metadata), &fields); err != nil || fields == nil {
		return "", fmt.Errorf("%w: metadata is not a JSON object", ErrInvalidEntry)
	}
	fields["never_emitted"] = json.RawMessage("true")
	fields["on_wire"] = json.RawMessage("false")
	encoded, err := json.Marshal(fields)
	if err != nil {
		return "", fmt.Errorf("chatlog: encode pending metadata: %w", err)
	}
	return string(encoded), nil
}

// ReplaceAwaitingKey puts the sealed envelope into a pending row, in place,
// and moves it to sent: one conditional UPDATE, so the message keeps its
// rowid — its place in the conversation — and never_emitted and the
// decision snapshot stay in its metadata. policy is the receipt policy of
// the envelope, stored as an ordinary send stores it.
//
// It never inserts. A row that is gone or no longer awaiting a key is
// AwaitingKeyRowGone, and the caller must not send anything for it.
func (s *Store) ReplaceAwaitingKey(ctx context.Context, ref domain.MessageRef, body string, policy domain.ReceiptSignaturePolicy) (AwaitingKeyReplacement, error) {
	fields, err := receiptSignatureMetadataFields(policy)
	if err != nil {
		return 0, err
	}
	patch := "{" + strings.Join(fields, ",") + "}"
	replaced, err := s.transitionRow(ctx, ref, domain.DeliveryStateOf(domain.DeliveryStatusSent), domain.DeliveryOpReplaceAwaitingKey,
		`, body = ?, metadata = json_patch(`+metadataObjectSQL+`, ?)`, []any{body, patch})
	if err != nil {
		return 0, err
	}
	if !replaced {
		return AwaitingKeyRowGone, nil
	}
	return AwaitingKeyReplaced, nil
}

// AwaitingKeyOutgoing returns this identity's pending messages in the order
// they were composed (rowid), each with its RowID. It is what wakes the
// queue at startup; a pending row whose sender is not this identity was not
// written by it and is not returned.
func (s *Store) AwaitingKeyOutgoing(ctx context.Context) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, rowid
		 FROM messages
		 WHERE topic = 'dm' AND sender = ? AND delivery_status = ?
		 ORDER BY rowid ASC`,
		s.identityAddr.String(), domain.DeliveryStatusAwaitingKey)
	if err != nil {
		return nil, fmt.Errorf("chatlog: pending outgoing: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanEntriesWithRowID(rows)
}

// AwaitingKeyOutgoingTo is the queue of one recipient: this identity's
// pending messages to it, head first, each with its RowID. The order is the
// time each joined the queue (created_at, which the send path writes as
// UTC whole seconds) and, within one second, the order they were written
// in (rowid). The send path keeps that time from going back for an
// ordinary message, and gives a recovery re-send its original's, so the
// re-send takes the original's place ahead of messages composed later.
func (s *Store) AwaitingKeyOutgoingTo(ctx context.Context, recipient domain.PeerIdentity) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, rowid
		 FROM messages
		 WHERE topic = 'dm' AND sender = ? AND recipient = ? AND delivery_status = ?
		 ORDER BY created_at ASC, rowid ASC`,
		s.identityAddr.String(), recipient.String(), domain.DeliveryStatusAwaitingKey)
	if err != nil {
		return nil, fmt.Errorf("chatlog: pending outgoing to a recipient: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanEntriesWithRowID(rows)
}

// MarkUndeliverable settles one message as undeliverable for reason, if its
// current status is from. A change the transition table does not allow —
// a confirmed message, a reason that does not belong to from — is refused
// with domain.ErrDeliveryTransitionRefused before anything is written.
// Returns true if the row changed; false if it is gone or no longer from.
//
// Only the status and the reason change: never_emitted, the receipt policy
// and the rest of the metadata stay.
func (s *Store) MarkUndeliverable(ctx context.Context, ref domain.MessageRef, from domain.DeliveryStatus, reason domain.UndeliverableReason) (bool, error) {
	to := domain.UndeliverableDeliveryState(reason)
	if err := domain.RequireDeliveryTransition(domain.DeliveryStateOf(from), to, domain.DeliveryOpSettleUndeliverable); err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET delivery_status = ?, updated_at = ?,
		   metadata = json_set(`+metadataObjectSQL+`, '$.`+metadataUndeliverableReason+`', ?)
		 WHERE topic = ? AND id = ? AND sender = ? AND recipient = ? AND delivery_status = ?`,
		domain.DeliveryStatusUndeliverable, statusChangeTime(), reason.String(),
		ref.Topic, ref.ID, ref.Sender, ref.Recipient, from)
	if err != nil {
		return false, fmt.Errorf("chatlog: settle %s undeliverable: %w", ref.ID, err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return changed > 0, nil
}

// MarkLayeredSentUndeliverable settles, for reason, every message of a
// layer profile this identity sent to recipient that is still sent, and
// returns their references so the caller can stop each one's delivery. It
// is the verdict about a contact rather than a message: a recipient whose
// build cannot read the layer can read none of them. Classic messages to
// the recipient and messages it already confirmed are left alone.
func (s *Store) MarkLayeredSentUndeliverable(ctx context.Context, recipient domain.PeerIdentity, reason domain.UndeliverableReason) ([]domain.MessageRef, error) {
	sent := domain.DeliveryStateOf(domain.DeliveryStatusSent)
	if err := domain.RequireDeliveryTransition(sent, domain.UndeliverableDeliveryState(reason), domain.DeliveryOpSettleUndeliverable); err != nil {
		return nil, err
	}
	layered, err := domain.ReceiptSignatureLayeredStrict.MarshalText()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`UPDATE messages SET delivery_status = ?, updated_at = ?,
		   metadata = json_set(`+metadataObjectSQL+`, '$.`+metadataUndeliverableReason+`', ?)
		 WHERE topic = 'dm' AND sender = ? AND recipient = ? AND delivery_status = ?
		   AND `+metadataTextSQL(metadataReceiptSignaturePolicy)+` = ?
		 RETURNING topic, id, sender, recipient`,
		domain.DeliveryStatusUndeliverable, statusChangeTime(), reason.String(),
		s.identityAddr.String(), recipient.String(), domain.DeliveryStatusSent, string(layered))
	if err != nil {
		return nil, fmt.Errorf("chatlog: settle layered messages undeliverable: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var refs []domain.MessageRef
	for rows.Next() {
		var ref domain.MessageRef
		if err := rows.Scan(&ref.Topic, &ref.ID, &ref.Sender, &ref.Recipient); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return refs, rows.Close()
}

// RestoreDeliveredFromNoSignedReceipt is the one way out of a terminal
// status: a message settled no_signed_receipt becomes delivered when a
// signed receipt from its recipient arrives after all. The caller has
// verified that receipt. Any other row is left alone; returns true if the
// row changed. The reason leaves the metadata with the status.
func (s *Store) RestoreDeliveredFromNoSignedReceipt(ctx context.Context, ref domain.MessageRef) (bool, error) {
	return s.transitionRow(ctx, ref, domain.DeliveryStateOf(domain.DeliveryStatusDelivered), domain.DeliveryOpLateSignedReceipt,
		`, metadata = json_remove(`+metadataObjectSQL+`, '$.`+metadataUndeliverableReason+`')`, nil)
}

// RecordUnsignedDelivered counts an unsigned delivered receipt for a sent
// message of a layer profile, at the moment at, and answers whether the
// limit on such receipts is reached (domain.UnsignedDeliveredTally). The
// tally lives in the row's metadata and survives a restart. Only the
// metadata changes; settling the message is the caller's next step.
func (s *Store) RecordUnsignedDelivered(ctx context.Context, ref domain.MessageRef, at time.Time) (UnsignedDeliveredOutcome, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	var status domain.DeliveryStatus
	var metadata string
	err = tx.QueryRowContext(ctx, `SELECT delivery_status, metadata FROM messages WHERE topic = ? AND id = ? AND sender = ? AND recipient = ?`,
		ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&status, &metadata)
	if errors.Is(err, sql.ErrNoRows) {
		return UnsignedDeliveredNotApplicable, nil
	}
	if err != nil {
		return 0, fmt.Errorf("chatlog: read %s for its unsigned receipts: %w", ref.ID, err)
	}
	if status != domain.DeliveryStatusSent {
		return UnsignedDeliveredNotApplicable, nil
	}
	policy, err := ReceiptSignaturePolicyFromMetadata(metadata)
	if err != nil {
		return 0, fmt.Errorf("chatlog: receipt policy of %s: %w", ref.ID, err)
	}
	if policy != domain.ReceiptSignatureLayeredStrict {
		return UnsignedDeliveredNotApplicable, nil
	}
	tally, err := unsignedDeliveredTallyFromMetadata(metadata)
	if err != nil {
		return 0, fmt.Errorf("chatlog: unsigned receipts of %s: %w", ref.ID, err)
	}

	next, counted := tally.Record(at)
	if counted {
		first, last := next.First().Time(), next.Last().Time()
		if _, err := tx.ExecContext(ctx,
			`UPDATE messages SET metadata = json_set(`+metadataObjectSQL+`,
			   '$.`+metadataUnsignedDeliveredCount+`', ?,
			   '$.`+metadataUnsignedDeliveredFirstAt+`', ?,
			   '$.`+metadataUnsignedDeliveredLastAt+`', ?)
			 WHERE topic = ? AND id = ? AND sender = ? AND recipient = ? AND delivery_status = ?`,
			int64(next.Count()), first.UTC().Format(time.RFC3339Nano), last.UTC().Format(time.RFC3339Nano),
			ref.Topic, ref.ID, ref.Sender, ref.Recipient, domain.DeliveryStatusSent); err != nil {
			return 0, fmt.Errorf("chatlog: count unsigned receipt of %s: %w", ref.ID, err)
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
	}

	switch {
	case next.LimitReached(at):
		return UnsignedDeliveredLimitReached, nil
	case counted:
		return UnsignedDeliveredCounted, nil
	default:
		return UnsignedDeliveredNotCounted, nil
	}
}

// unsignedDeliveredMetadata is the tally as stored. All three members are
// written together; a row without them has counted nothing.
type unsignedDeliveredMetadata struct {
	Count   *uint32    `json:"unsigned_delivered_count"`
	FirstAt *time.Time `json:"unsigned_delivered_first_at"`
	LastAt  *time.Time `json:"unsigned_delivered_last_at"`
}

func unsignedDeliveredTallyFromMetadata(metadata string) (domain.UnsignedDeliveredTally, error) {
	var stored unsignedDeliveredMetadata
	if strings.TrimSpace(metadata) != "" {
		if err := json.Unmarshal([]byte(metadata), &stored); err != nil {
			return domain.UnsignedDeliveredTally{}, err
		}
	}
	switch {
	case stored.Count == nil && stored.FirstAt == nil && stored.LastAt == nil:
		return domain.NewUnsignedDeliveredTally(), nil
	case stored.Count == nil || stored.FirstAt == nil || stored.LastAt == nil:
		return domain.UnsignedDeliveredTally{}, fmt.Errorf("%w: incomplete stored tally", domain.ErrInvalidUnsignedDeliveredTally)
	default:
		return domain.RestoreUnsignedDeliveredTally(*stored.Count, *stored.FirstAt, *stored.LastAt)
	}
}

// undeliverableMetadata is the terminal reason as stored.
type undeliverableMetadata struct {
	Reason *domain.UndeliverableReason `json:"undeliverable_reason"`
}

// UndeliverableReasonFromMetadata reads the terminal reason a row's
// metadata stores, and whether it stores one. Empty metadata stores none; a
// reason that is not one of the reasons is an error, never a default.
func UndeliverableReasonFromMetadata(metadata string) (domain.UndeliverableReason, bool, error) {
	if strings.TrimSpace(metadata) == "" {
		return 0, false, nil
	}
	var stored undeliverableMetadata
	if err := json.Unmarshal([]byte(metadata), &stored); err != nil {
		return 0, false, err
	}
	if stored.Reason == nil {
		return 0, false, nil
	}
	return *stored.Reason, true, nil
}

// transitionRow changes one exact row to the state to, where — and only
// where — the transition table lets op do it from the row's current state.
// extraSet appends assignments (with extraArgs) to the same UPDATE, so the
// status and whatever moves with it change in one statement. Returns true
// if the row changed; a row in any other state is not matched.
func (s *Store) transitionRow(ctx context.Context, ref domain.MessageRef, to domain.DeliveryState, op domain.DeliveryOperation, extraSet string, extraArgs []any) (bool, error) {
	predicate, predicateArgs, possible := transitionSourcePredicate(to, op)
	if !possible {
		return false, nil
	}
	args := append([]any{to.Status(), statusChangeTime()}, extraArgs...)
	args = append(args, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	args = append(args, predicateArgs...)
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET delivery_status = ?, updated_at = ?`+extraSet+`
		 WHERE topic = ? AND id = ? AND sender = ? AND recipient = ? AND `+predicate,
		args...)
	if err != nil {
		return false, fmt.Errorf("chatlog: %s %s to %s: %w", op, ref.ID, to, err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return changed > 0, nil
}

// transitionSourcePredicate is the table read as a WHERE fragment: the rows
// op may change into to, with the fragment's arguments. possible is false
// when op cannot reach to from anywhere.
func transitionSourcePredicate(to domain.DeliveryState, op domain.DeliveryOperation) (string, []any, bool) {
	sources := domain.DeliveryTransitionSources(to, op)
	if len(sources) == 0 {
		return "", nil, false
	}
	terms := make([]string, 0, len(sources))
	args := make([]any, 0, 2*len(sources))
	for _, from := range sources {
		reason, terminal := from.Reason()
		if !terminal {
			terms = append(terms, `delivery_status = ?`)
			args = append(args, from.Status())
			continue
		}
		terms = append(terms, `(delivery_status = ? AND `+metadataTextSQL(metadataUndeliverableReason)+` = ?)`)
		args = append(args, from.Status(), reason.String())
	}
	return "(" + strings.Join(terms, " OR ") + ")", args, true
}

// statusChangeTime is the updated_at stamp of a status change. It records
// when this node wrote the change and takes no part in any decision about
// the message, which is why it is read from the wall clock here.
func statusChangeTime() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

// NoteUnreadableAfterConfirmation marks a message its recipient already
// confirmed — delivered or seen — as reported unreadable by it later. The
// confirmation stands: a terminal status is never set over it, so only the
// metadata changes. Returns true when this call wrote the mark; false for a
// row that is not confirmed, already marked, or gone.
func (s *Store) NoteUnreadableAfterConfirmation(ctx context.Context, ref domain.MessageRef) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET metadata = json_set(`+metadataObjectSQL+`, '$.`+metadataUnreadableReported+`', json('true'))
		 WHERE topic = ? AND id = ? AND sender = ? AND recipient = ? AND delivery_status IN (?, ?)
		   AND json_extract(`+metadataObjectSQL+`, '$.`+metadataUnreadableReported+`') IS NOT 1`,
		ref.Topic, ref.ID, ref.Sender, ref.Recipient, domain.DeliveryStatusDelivered, domain.DeliveryStatusSeen)
	if err != nil {
		return false, fmt.Errorf("chatlog: mark %s reported unreadable: %w", ref.ID, err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return changed > 0, nil
}

// unreadableReportedMetadata is the late-notice mark as stored.
type unreadableReportedMetadata struct {
	Reported *bool `json:"unreadable_reported"`
}

// UnreadableReportedFromMetadata reads whether a confirmed row was reported
// unreadable by its recipient afterwards (NoteUnreadableAfterConfirmation).
// Empty metadata, or metadata without the mark, reports nothing.
func UnreadableReportedFromMetadata(metadata string) (bool, error) {
	if strings.TrimSpace(metadata) == "" {
		return false, nil
	}
	var stored unreadableReportedMetadata
	if err := json.Unmarshal([]byte(metadata), &stored); err != nil {
		return false, err
	}
	return stored.Reported != nil && *stored.Reported, nil
}
