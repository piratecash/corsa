// Package chatlog is the SQLite-backed repository of chat history.
//
// It owns SQL, row scanning and transactions for its own tables and nothing
// else. The database file, its schema and its lifecycle belong to
// internal/core/storage, which opens the shared state database once at the
// composition root and hands this package a non-owning executor. A schema
// change is therefore a new migration in storage's catalog — this package
// contains no DDL, no driver import and no Close.
//
// Messages are stored as-is: incoming DM bodies are already sealed envelopes,
// and outgoing DMs are encrypted with the sender's own key before storage.
// Reading a chatlog always requires decryption via the identity key.
package chatlog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/storage"
)

// Message delivery statuses the ordinary append writes. The two statuses of
// layered delivery — awaiting_key and undeliverable — have no short name
// here on purpose: each is written only by its own method (layered_delivery.go).
const (
	StatusSent      = domain.DeliveryStatusSent      // outgoing message accepted locally
	StatusDelivered = domain.DeliveryStatusDelivered // delivery receipt received from recipient node
	StatusSeen      = domain.DeliveryStatusSeen      // recipient opened the conversation
)

// Message flags.
const (
	FlagNone          = ""                // default — no special behavior
	FlagImmutable     = "immutable"       // nobody may delete the message
	FlagSenderDelete  = "sender-delete"   // only the sender may delete it
	FlagAnyDelete     = "any-delete"      // any participant may delete it
	FlagAutoDeleteTTL = "auto-delete-ttl" // auto-deleted after ttl_seconds
)

// Entry is a single chatlog record.
type Entry struct {
	ID             string                `json:"id"`
	Sender         string                `json:"sender"`
	Recipient      string                `json:"recipient"`
	Body           string                `json:"body"`
	CreatedAt      string                `json:"created_at"`
	Flag           string                `json:"flag,omitempty"`
	DeliveryStatus domain.DeliveryStatus `json:"delivery_status,omitempty"`
	TTLSeconds     int                   `json:"ttl_seconds,omitempty"`
	Metadata       string                `json:"metadata,omitempty"` // arbitrary JSON for future extensibility
	// RowID is the row's arrival sequence — SQLite's rowid, the order in
	// which THIS node learned of the messages. It is filled only by the
	// readers that answer "which row is last" (see lastArrivedOrder), because
	// they are the only ones whose answer has to be compared against an
	// answer from somewhere else: the sidebar learns about a message twice,
	// once from the store and once from the live event, and the two carry no
	// other value that can order them. Zero means "not asked for", not "first
	// row".
	//
	// Kept out of the JSON surface: it is an internal ordering handle, not a
	// fact about the message, and the console dumps entries verbatim.
	RowID int64 `json:"-"`
}

// ConversationSummary holds metadata for a single conversation peer.
type ConversationSummary struct {
	PeerAddress string    `json:"peer_address"`
	LastMessage time.Time `json:"last_message"`
	Count       int       `json:"count"`
	UnreadCount int       `json:"unread_count"`
}

// Store is the chatlog repository. It issues SQL against the shared state
// database but never owns it: opening, migrating and closing the file are the
// composition root's job through internal/core/storage.
type Store struct {
	db           storage.Executor
	identityAddr domain.PeerIdentity // full 40-char identity address
}

// NewStore builds the repository on an already opened and migrated shared
// database.
//
// db must not be nil. Running without persistence is a decision the
// composition root makes by not building a Store at all — a store that
// silently swallows writes is how a node used to come up looking healthy
// while losing every message.
func NewStore(db storage.Executor, identity domain.PeerIdentity) *Store {
	return &Store{db: db, identityAddr: identity}
}

// For DMs the peer is the other party; for global/broadcast use topic "global".
func (s *Store) Append(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) error {
	_ = selfAddress
	_, err := s.appendEntry(ctx, topic, entry, appendLegacyIgnoreInvalid)
	return err
}

// AppendReportNew works like Append but also reports whether the entry was
// actually inserted (true) or its exact reference already existed (false).
// Unlike the boolless legacy Append, invalid constraints return an error;
// false,nil must never classify a rejected new entry as a stored duplicate.
//
// selfAddress is READ BY NOTHING here any more. It used to decide which
// conversation the row belongs to, so the insert could lift that conversation's
// durable refusal of the id's reactions; that refusal is gone (see
// delete_intents.go). The parameter stays only because Append and this method
// have ~150 call sites between them and removing it is a mechanical change of
// its own — not because the value matters. Nothing should start passing
// something meaningful to it.
func (s *Store) AppendReportNew(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) (bool, error) {
	_ = selfAddress
	return s.appendEntry(ctx, topic, entry, appendExactIdentityConflict)
}

// ErrInvalidEntry is a rejected entry, not a duplicate or a transient write
// failure. The receipt-producing adapter must leave it with the sender.
var ErrInvalidEntry = errors.New("chatlog: invalid message entry")

type appendPolicy uint8

const (
	appendLegacyIgnoreInvalid appendPolicy = iota
	appendExactIdentityConflict
)

// appendableStatus reports whether the ordinary append may write status.
func appendableStatus(status domain.DeliveryStatus) bool {
	switch status {
	case StatusSent, StatusDelivered, StatusSeen:
		return true
	default:
		return false
	}
}

// validFlag mirrors the CHECK constraint on messages.flag.
func validFlag(flag string) bool {
	switch flag {
	case FlagNone, FlagImmutable, FlagSenderDelete, FlagAnyDelete, FlagAutoDeleteTTL:
		return true
	default:
		return false
	}
}

func (s *Store) appendEntry(ctx context.Context, topic string, entry Entry, policy appendPolicy) (bool, error) {
	status := entry.DeliveryStatus
	if status == "" {
		status = StatusSent
	}
	// A pending or terminal row is never created by the ordinary append: the
	// first is inserted only by AppendAwaitingKey, the second is reached only
	// by a transition. The CHECK constraint admits both since 0010, so the
	// legacy append — which used to lose such a row to that constraint under
	// OR IGNORE — has to refuse it here, the same silent way.
	if !appendableStatus(status) {
		if policy == appendLegacyIgnoreInvalid {
			return false, nil
		}
		return false, ErrInvalidEntry
	}
	if policy == appendExactIdentityConflict {
		// Mirror the finite CHECK enums so callers can distinguish rejection
		// from a transient backend failure without parsing driver errors.
		if (topic != "dm" && topic != "global") || !validFlag(entry.Flag) {
			return false, ErrInvalidEntry
		}
	}

	// One statement, no transaction: the row is all this writes. It used to
	// carry a second write — lifting the durable refusal of the id's reactions
	// — and the two had to commit together. Nothing durable remembers a
	// deletion any more (see delete_intents.go), so there is nothing here to
	// undo.
	query := `INSERT INTO messages (id, topic, sender, recipient, body, flag, delivery_status, ttl_seconds, metadata, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(topic,id,sender,recipient) DO NOTHING`
	if policy == appendLegacyIgnoreInvalid {
		query = `INSERT OR IGNORE INTO messages (id, topic, sender, recipient, body, flag, delivery_status, ttl_seconds, metadata, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	}
	res, err := s.db.ExecContext(ctx, query,
		entry.ID, topic, entry.Sender, entry.Recipient, entry.Body,
		entry.Flag, status, entry.TTLSeconds, entry.Metadata, entry.CreatedAt,
	)
	if err != nil {
		return false, fmt.Errorf("chatlog: insert %s: %w", entry.ID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return rows > 0, nil
}

// UpdateStatus updates the delivery_status of a message by ID.
// The update is monotonic: a status can only move forward in the
// lifecycle (sent → delivered → seen). Attempts to regress
// (e.g. seen → delivered) are silently ignored and return false.
// Returns true if the message was found and actually updated.
func (s *Store) UpdateStatus(ctx context.Context, topic string, peerAddress domain.PeerIdentity, messageID domain.MessageID, status domain.DeliveryStatus) (bool, error) {
	query, args := s.peerQuery(topic, peerAddress, `SELECT topic,id,sender,recipient FROM messages WHERE id=? AND `, ` LIMIT 2`)
	args = append([]interface{}{messageID}, args...)
	ref, found, err := uniqueMessageRefQuery(ctx, s.db, query, args...)
	if err != nil || !found {
		return false, err
	}
	return s.UpdateStatusRef(ctx, ref, status)
}

// UpdateStatusRef applies a receipt to one exact message: it moves the row
// to status only where the transition table lets a receipt do so — sent →
// delivered → seen. A pending (awaiting_key) or terminal (undeliverable) row
// is never touched here, and neither status is ever set here: each has its
// own method (layered_delivery.go). Returns true if the row changed.
//
// Scoped to the CONVERSATION, not to the id alone. A receipt names a message
// and a peer, and the peer is half of the claim: matching on the id by itself
// let a receipt from anyone who knew the id rewrite the delivery status of a
// message sent to somebody else.
func (s *Store) UpdateStatusRef(ctx context.Context, ref domain.MessageRef, status domain.DeliveryStatus) (bool, error) {
	if !status.Valid() {
		return false, fmt.Errorf("chatlog: update status %s: %w: %q", ref.ID, domain.ErrInvalidDeliveryStatus, string(status))
	}
	return s.transitionRow(ctx, ref, domain.DeliveryStateOf(status), domain.DeliveryOpReceipt, "", nil)
}

// Read returns the conversation entries in the order this node learned of
// them. The context deadline is propagated to SQLite so callers can bound
// I/O time.
//
// The ordering key is rowid, not created_at — see lastArrivedOrder for the
// whole argument, which the thread shares with the sidebar. The short form:
// created_at is the stamp the SENDER printed, and a peer whose clock lags
// writes a reply that reads as older than the message it answers, so the
// answer is drawn above the question. Ordering a conversation by a number
// no remote clock can reach is the only way the thread on screen matches
// the sequence the user lived through.
func (s *Store) Read(ctx context.Context, topic string, peerAddress domain.PeerIdentity) ([]Entry, error) {
	// rowid comes back with the row, not only as the ordering key: callers
	// need the number itself. A reader that has to tell "stored after my
	// read" from "deleted while I read" has nothing else to go by, and the
	// live cache places an arriving message against it. See
	// service.ConversationCache.Load.
	query, args := s.peerQuery(topic, peerAddress,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, rowid
		 FROM messages WHERE `, ` ORDER BY rowid ASC`)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("chatlog: read: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanEntriesWithRowID(rows)
}

// UnconfirmedSeen returns the inbound DM entries this identity has marked
// "seen" whose seen receipt has not yet been confirmed by the original
// sender (no row in the seen_ack journal). since bounds the scan to
// recently-updated rows so a first run on a long history does not reseed
// the whole archive. Durable source for the seen half of the sender-side
// retry scheduler (node.SeenAckJournal).
func (s *Store) UnconfirmedSeen(ctx context.Context, self domain.PeerIdentity, since time.Time) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata
		 FROM messages
		 WHERE topic = 'dm' AND recipient = ? AND delivery_status = ?
		   AND updated_at >= ?
		   AND NOT EXISTS (SELECT 1 FROM seen_ack j WHERE j.id=messages.id AND j.topic=messages.topic AND j.sender=messages.sender AND j.recipient=messages.recipient)
		 ORDER BY updated_at ASC`,
		self.String(), StatusSeen, since.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, fmt.Errorf("chatlog: unconfirmed seen: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanEntries(rows)
}

// MarkDeliveryFailed durably records that automatic retries for the
// locally-sent message were abandoned (TTL expiry / attempts cap), so
// SentMessageIDs returns the newest ids of DMs this node AUTHORED,
// whatever their delivery status.
//
// The retry engine reseeds only rows still at `sent`, because those are the
// ones it still owes work. But the node also keeps a memory-only set of
// "messages we sent", and that set answers a different question: whether an
// arriving receipt is solicited. After a restart the set is empty for every
// message that had already reached `delivered` — and the `seen` that comes
// when the recipient finally opens the conversation is then rejected as
// unsolicited, leaving the row at `delivered` and the reader's seen retry
// unacked. This is what refills it.
// Bounded by COUNT rather than by age: a receipt does not expire, so a
// cutoff would reject a genuine one for an older conversation. The caller
// keeps them in a bounded set and asks for as many as that set holds.
func (s *Store) SentMessageIDs(ctx context.Context, self domain.PeerIdentity, limit int) ([]domain.MessageID, error) {
	refs, err := s.SentMessageRefs(ctx, self, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]domain.MessageID, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, _, err := uniqueMessageRef(ctx, s.db, ref.ID); err != nil {
			return nil, err
		}
		if _, duplicate := seen[ref.ID]; duplicate {
			return nil, ErrAmbiguousMessage
		}
		seen[ref.ID] = struct{}{}
		ids = append(ids, domain.MessageID(ref.ID))
	}
	return ids, nil
}

// UndeliveredOutgoing stops reseeding it. Idempotent.
func (s *Store) MarkDeliveryFailed(ctx context.Context, messageID string) error {
	ref, found, err := uniqueMessageRef(ctx, s.db, messageID)
	if err != nil || !found {
		return err
	}
	return s.MarkDeliveryFailedRef(ctx, ref)
}

// MarkSeenConfirmed is the compatibility ID-only entry point. An ambiguous
// id is an error, never an acknowledgement of every matching incoming message.
func (s *Store) MarkSeenConfirmed(ctx context.Context, messageID string) error {
	ref, found, err := uniqueMessageRef(ctx, s.db, messageID)
	if err != nil || !found {
		return err
	}
	return s.MarkSeenConfirmedRef(ctx, ref)
}

// UndeliveredOutgoing returns the DM entries this identity SENT that are
// still in the "sent" delivery status — the durable source for the
// sender-side end-to-end delivery retry scheduler (node.DeliveryOutbox).
//
// since bounds the scan to rows created at or after it. A ZERO since means
// no bound, which is what the desktop adapter passes: a delivery ends when
// the recipient confirms it, when its author withdraws it, or when its own
// TTL expires, and "the app was restarted" is none of those. See the
// horizon comment in service/message_store_adapter.go for why the old
// seven-day bound is no longer needed to keep ancient DMs out of the mesh.
//
// now is the instant TTL expiry is judged against — see the journal
// predicate below, which needs it per row.
func (s *Store) UndeliveredOutgoing(ctx context.Context, self domain.PeerIdentity, since, now time.Time) ([]Entry, error) {
	// A recovery-superseded original must never re-enter the ordinary
	// retry path: its replacement is already in flight under a new id, and
	// re-sending the OLD ciphertext would race the replacement with the
	// very payload the receiver could not read. The exclusion reads the
	// JSON field itself (json_extract), mirroring decodeRecoveryMarks: a
	// null value, a non-object blob or the key nested inside some other
	// value all count as NOT superseded — a LIKE substring test would
	// wrongly drop those rows.
	// The delivery_failed journal is honoured only where the row has
	// ACTUALLY expired. Abandonment has exactly one cause now — a message
	// outliving its own TTL — so a journalled row that is still within its
	// TTL, or has none at all, was put there by a rule that no longer
	// exists: the retry cap this engine used to have, which gave up after
	// twenty attempts (~3.5 hours) regardless of how long the message was
	// entitled to live. Testing for the mere PRESENCE of a TTL is not
	// enough, because that cap could abandon a message with a day-long TTL
	// three hours into it; the test has to be created_at + ttl_seconds.
	// See node/delivery_retry.go.
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata
		 FROM messages
		 WHERE topic = 'dm' AND sender = ? AND delivery_status = ?
		   AND created_at >= ?
		   AND (NOT EXISTS (SELECT 1 FROM delivery_failed j WHERE j.id=messages.id AND j.topic=messages.topic AND j.sender=messages.sender AND j.recipient=messages.recipient)
		        OR COALESCE(ttl_seconds, 0) <= 0
		        OR datetime(created_at, '+' || ttl_seconds || ' seconds') > datetime(?))
		   AND (metadata IS NULL OR NOT json_valid(metadata)
		        OR COALESCE(json_extract(metadata, '$.superseded_by'), '') = '')
		 ORDER BY created_at ASC`,
		self.String(), StatusSent,
		since.UTC().Format(time.RFC3339Nano), now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, fmt.Errorf("chatlog: undelivered outgoing: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanEntries(rows)
}

// ReadLast returns the newest n entries of a conversation, oldest first.
//
// "Newest" is the same question ReadLastEntry answers and is settled the same
// way — by arrival, not by the senders' stamps. Taking the largest created_at
// instead would let a peer running fast pin its message inside the window and
// push a genuinely later one out of it.
//
// row_id is carried out of the subquery, not just used inside it: an entry
// that reaches the UI without its sequence cannot be placed against a live
// message, and the caller's only recourse is a second round-trip to the store.
func (s *Store) ReadLast(ctx context.Context, topic string, peerAddress domain.PeerIdentity, n int) ([]Entry, error) {
	// Use a subquery to get the last N, then re-order ascending.
	innerQuery, args := s.peerQuery(topic, peerAddress,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, rowid AS row_id
		 FROM messages WHERE `, ` ORDER BY rowid DESC LIMIT ?`)
	args = append(args, n)

	query := fmt.Sprintf(`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, row_id
		FROM (%s) sub ORDER BY row_id ASC`, innerQuery)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("chatlog: read last: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanEntriesWithRowID(rows)
}

// ListConversations lists every DM conversation. Conversations with unread
// messages come first, then by the arrival of their last message.
//
// LastMessage is the created_at OF THE LAST ARRIVED ROW, not the largest
// created_at in the conversation — see lastArrivedOrder for why those differ
// and why this one is the honest answer. The join is what fetches it: the
// aggregate finds the row (MAX(rowid)) and the join reads its stamp, rather
// than relying on SQLite's bare-column-with-max behaviour, which is easy to
// break by accident and impossible to notice when it is.
func (s *Store) ListConversations(ctx context.Context) ([]ConversationSummary, error) {
	selfAddr := s.identityAddr
	rows, err := s.db.QueryContext(ctx, `
		SELECT grouped.peer_address, last.created_at AS last_message, grouped.cnt, grouped.unread_count
		FROM (
			SELECT
				CASE WHEN sender = ? THEN recipient ELSE sender END AS peer_address,
				MAX(rowid) AS last_rowid,
				COUNT(*) AS cnt,
				SUM(CASE WHEN sender != ? AND recipient = ? AND delivery_status != 'seen' THEN 1 ELSE 0 END) AS unread_count
			FROM messages
			WHERE topic = 'dm' AND (sender = ? OR recipient = ?)
			GROUP BY peer_address
		) grouped
		JOIN messages last ON last.rowid = grouped.last_rowid
		ORDER BY (grouped.unread_count > 0) DESC, grouped.last_rowid DESC`,
		selfAddr, selfAddr, selfAddr, selfAddr, selfAddr,
	)
	if err != nil {
		return nil, fmt.Errorf("chatlog: list conversations: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var result []ConversationSummary
	for rows.Next() {
		var cs ConversationSummary
		var lastMsg string
		if err := rows.Scan(&cs.PeerAddress, &lastMsg, &cs.Count, &cs.UnreadCount); err != nil {
			continue
		}
		if t, ok := parseStoredTimestamp(lastMsg); ok {
			cs.LastMessage = t
		}
		result = append(result, cs)
	}

	return result, rows.Err()
}

// UnseenIncomingIDs returns, per conversation peer, the ids of the incoming
// messages that have not been marked seen.
//
// IDs rather than a count, because the consumer keeps a SET. A count has to be
// reconciled against a stream of events that arrive after it was taken — the
// database is ahead of that stream, so the same message can be in both and be
// counted twice — while adding an id to a set the message is already in
// changes nothing. Sets make the badge independent of ordering.
func (s *Store) UnseenIncomingIDs(ctx context.Context) (map[domain.PeerIdentity][]domain.MessageID, error) {
	selfAddr := s.identityAddr
	rows, err := s.db.QueryContext(ctx, `
		SELECT sender, id
		FROM messages
		WHERE topic = 'dm' AND recipient = ? AND sender != ? AND delivery_status != ?`,
		selfAddr, selfAddr, StatusSeen,
	)
	if err != nil {
		return nil, fmt.Errorf("chatlog: unseen incoming ids: %w", err)
	}
	defer func() { _ = rows.Close() }()

	result := make(map[domain.PeerIdentity][]domain.MessageID)
	for rows.Next() {
		var sender, id string
		if err := rows.Scan(&sender, &id); err != nil {
			continue
		}
		peer := domain.PeerIdentityFromWire(sender)
		if peer.IsZero() {
			continue
		}
		result[peer] = append(result[peer], domain.MessageID(id))
	}

	return result, rows.Err()
}

// storedStatusChunk keeps each IN (...) list clear of SQLite's bound
// parameter limit, which is 999 on the default build.
const storedStatusChunk = 500

// StoredMessageStatuses returns the delivery status of every one of these ids
// the database holds. An id absent from the result is one the database does
// not have at all.
//
// One query answers both questions the callers have, and answers them about
// the same moment. The header path needs "did the user already read this" —
// DMHeaders carry no delivery_status, and the node's in-memory topic outlives
// a desktop session, so on the first sync it is offered back every message of
// the previous session. The delete path needs "is this id merely not written
// yet", because a badge can be raised from a header before the row lands and
// re-deriving the badge from the database alone would read that as "read".
// Two separate queries would let one of them succeed while the other fails,
// and the caller would have to invent an answer for the half it did not get.
func (s *Store) StoredMessageStatuses(ctx context.Context, ids []domain.MessageID) (map[domain.MessageID]domain.DeliveryStatus, error) {
	statuses := make(map[domain.MessageID]domain.DeliveryStatus, len(ids))
	for start := 0; start < len(ids); start += storedStatusChunk {
		end := start + storedStatusChunk
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[start:end]

		args := make([]any, 0, len(chunk))
		for _, id := range chunk {
			args = append(args, string(id))
		}
		query := `SELECT id, delivery_status FROM messages WHERE id IN (?` + strings.Repeat(",?", len(chunk)-1) + `)`

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("chatlog: stored message statuses: %w", err)
		}
		seenRows := map[domain.MessageID]struct{}{}
		for rows.Next() {
			var id string
			var status domain.DeliveryStatus
			if err := rows.Scan(&id, &status); err != nil {
				continue
			}
			if _, duplicate := seenRows[domain.MessageID(id)]; duplicate {
				_ = rows.Close()
				return nil, fmt.Errorf("%w: %s", ErrAmbiguousMessage, id)
			}
			seenRows[domain.MessageID(id)] = struct{}{}
			statuses[domain.MessageID(id)] = status
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return nil, fmt.Errorf("chatlog: stored message statuses: %w", err)
		}
	}
	return statuses, nil
}

// UnseenIncomingIDsFor is the single-conversation form of UnseenIncomingIDs.
// The delete path uses it to re-derive one peer's badge from the database,
// which is the only place the set is reconciled against delivery_status:
// headers carry no status, so the event stream can only ever ADD ids.
func (s *Store) UnseenIncomingIDsFor(ctx context.Context, peerAddress domain.PeerIdentity) ([]domain.MessageID, error) {
	if peerAddress.IsZero() {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id
		FROM messages
		WHERE topic = 'dm' AND sender = ? AND recipient = ? AND delivery_status != ?`,
		peerAddress.String(), s.identityAddr, StatusSeen,
	)
	if err != nil {
		return nil, fmt.Errorf("chatlog: unseen incoming ids for %s: %w", peerAddress, err)
	}
	defer func() { _ = rows.Close() }()

	var ids []domain.MessageID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			continue
		}
		ids = append(ids, domain.MessageID(id))
	}
	return ids, rows.Err()
}

// LastIncomingAtPerPeer returns, for every DM conversation, the creation time
// of the newest message the PEER wrote — never one of ours. The last row of a
// thread answers "when did anything happen here"; presence needs "when did this
// contact last do something", and in an ordinary conversation those differ:
// the peer writes, we reply, and the newest row is ours.
//
// Peers whose entire history is outgoing are absent from the map rather than
// present with a zero time — no incoming message is no evidence.
//
// Rows dated after `now` are skipped, and skipping one does NOT skip the
// conversation: the newest message a peer wrote is the one they chose the
// timestamp for, so a forged future date would otherwise hide the honest
// message behind it and leave the contact reading as never seen.
//
// The comparison happens in Go, over every candidate row, and deliberately
// not in SQL. created_at is RFC3339 text, and neither available SQL ordering
// is trustworthy here: text order is not time order ("…00Z" sorts ABOVE the
// later "…00.5Z" because 'Z' > '.', and a zone offset shifts the instant by
// hours while the digits keep their printed order), while julianday is a
// float that collapses timestamps inside the same microsecond, leaving the
// winner to a tie-break on rowid — insertion order, which for out-of-order
// arrivals is not time order either. RFC3339Nano stores nanoseconds, so
// nanoseconds decide. The scan stays inside idx_messages_peer, which covers
// every column this reads.
func (s *Store) LastIncomingAtPerPeer(ctx context.Context, now time.Time) (map[domain.PeerIdentity]time.Time, error) {
	selfAddr := s.identityAddr
	rows, err := s.db.QueryContext(ctx, `
		SELECT sender, created_at
		FROM messages
		WHERE topic = 'dm' AND recipient = ? AND sender != ?`,
		selfAddr, selfAddr,
	)
	if err != nil {
		return nil, fmt.Errorf("chatlog: last incoming per peer: %w", err)
	}
	defer func() { _ = rows.Close() }()

	result := make(map[domain.PeerIdentity]time.Time)
	for rows.Next() {
		var (
			sender string
			raw    string
		)
		if err := rows.Scan(&sender, &raw); err != nil {
			continue
		}
		at, ok := usableIncomingTimestamp(raw, now)
		if !ok {
			continue
		}
		peer := domain.PeerIdentityFromWire(sender)
		if peer.IsZero() {
			continue
		}
		if current, seen := result[peer]; seen && !at.After(current) {
			continue
		}
		result[peer] = at
	}

	return result, rows.Err()
}

// LastIncomingAtFor is the single-conversation form of
// LastIncomingAtPerPeer, used by the delete path to recompute presence
// evidence after rows leave the conversation. Returns the zero time when the
// peer has written nothing usable that is still stored. Same rules: future
// rows are skipped without hiding the ones behind them, and the winner is
// decided in Go at full precision.
func (s *Store) LastIncomingAtFor(ctx context.Context, peerAddress domain.PeerIdentity, now time.Time) (time.Time, error) {
	if peerAddress.IsZero() {
		return time.Time{}, nil
	}

	// One pass over the conversation, unordered, decided in Go. SQL cannot
	// help here: the stored text does not sort as time, and asking SQLite to
	// order by julianday(created_at) is ordering by a function of a column,
	// which costs a temp b-tree over the whole conversation — strictly more
	// than the scan it was meant to replace. Unordered, this is a covering
	// index scan of one peer's rows and the comparison is exact.
	rows, err := s.db.QueryContext(ctx, `
		SELECT created_at
		FROM messages
		WHERE topic = 'dm' AND sender = ? AND recipient = ?`,
		peerAddress.String(), s.identityAddr,
	)
	if err != nil {
		return time.Time{}, fmt.Errorf("chatlog: last incoming for %s: %w", peerAddress, err)
	}
	defer func() { _ = rows.Close() }()

	var newest time.Time
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			continue
		}
		at, ok := usableIncomingTimestamp(raw, now)
		if !ok || !at.After(newest) {
			continue
		}
		newest = at
	}
	if err := rows.Err(); err != nil {
		return time.Time{}, fmt.Errorf("chatlog: last incoming for %s: %w", peerAddress, err)
	}
	return newest, nil
}

// usableIncomingTimestamp decodes a created_at that may serve as presence
// evidence. Unparsable values and values after now are refused: the column
// holds what the SENDER's node printed, and the sender is the one party who
// gains from appearing recently online.
func usableIncomingTimestamp(raw string, now time.Time) (time.Time, bool) {
	at, ok := parseStoredTimestamp(raw)
	if !ok {
		return time.Time{}, false
	}
	if !now.IsZero() && at.After(now) {
		return time.Time{}, false
	}
	return at, true
}

// parseStoredTimestamp decodes a created_at column. Rows written by older
// builds carry second-resolution RFC3339, so both layouts are accepted; an
// unparsable value reports failure instead of the zero time, which a caller
// would otherwise store as a real "January 1, year 1" observation.
func parseStoredTimestamp(raw string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	return time.Time{}, false
}

// ReadLastEntry returns the LAST ARRIVED entry of a conversation, nil when
// empty. This is the sidebar's preview, and "last" here means insertion
// order — see lastArrivedOrder.
func (s *Store) ReadLastEntry(ctx context.Context, topic string, peerAddress domain.PeerIdentity) (*Entry, error) {
	query, args := s.peerQuery(topic, peerAddress,
		`SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, rowid
		 FROM messages WHERE `, ` ORDER BY rowid DESC LIMIT 1`)

	row := s.db.QueryRowContext(ctx, query, args...)
	var e Entry
	err := row.Scan(&e.ID, &e.Sender, &e.Recipient, &e.Body, &e.CreatedAt, &e.Flag, &e.DeliveryStatus, &e.TTLSeconds, &e.Metadata, &e.RowID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("chatlog: read last entry: %w", err)
	}
	return &e, nil
}

// lastArrivedOrder is why every reader that puts messages in an order —
// the three "which row is last" readers below, and Read/ReadLast above —
// orders by rowid rather than by created_at.
//
// created_at is the timestamp the SENDER printed, and it decides what the user
// sees on two surfaces: which conversation the sidebar calls newest, and where
// a message sits in the thread. Two things go wrong when the largest stamp is
// taken to be the last message:
//
//   - a peer whose clock lags writes a message that reads as OLDER than the
//     reply we sent a moment earlier. The node accepts it — drift is tolerated
//     by design, up to ten minutes into the future and without bound into the
//     past — the badge counts it, the row jumps to the top of the sidebar, and
//     the preview keeps showing our own older reply until real time catches up
//     with our stamp;
//   - the column is TEXT and text order is not time order. "…00Z" sorts ABOVE
//     "…00.5Z" ('Z' > '.'), and a zone offset moves the instant by hours while
//     the printed digits keep their order. The same hazard is documented at
//     LastIncomingAtPerPeer, which solved it by comparing in Go; here the
//     ordering is what has to change, so it moves off the column entirely.
//
// rowid is the local insertion counter: the order in which THIS node learned
// of the messages, which no remote clock can reach. Reuse after a delete
// cannot invert it — SQLite hands out max(rowid)+1, so a reused value is only
// ever given to a row inserted after every row still present.
//
// The thread was once left on created_at on the argument that a conversation
// should be read as the chronology its authors dated. That argument does not
// survive contact with a peer whose clock lags: the user sends a message,
// their answer arrives a second later, and it is drawn ABOVE the message it
// answers — a reply that precedes its question is not a chronology, it is a
// misordering that happens to be dated. Worse, the two orders disagreed with
// each other, because a message arriving into an OPEN conversation is appended
// live, by arrival, while any reload re-read it by stamp: the same exchange
// rendered one way until something re-read it and another way afterwards.
//
// So both surfaces now answer with arrival order, and the cost is stated
// rather than hidden: a message delivered long after it was written lands at
// the END of the thread carrying its older timestamp, instead of being spliced
// into the middle where the user would never notice it had arrived. The
// timestamp still shown is the author's — what changed is the position, not
// the claim.
//
// What arrival order does NOT give is agreement between the two ends: each
// node orders by what it saw, so crossing messages can sit differently on the
// two screens. Making both sides agree needs a causal reference carried by the
// message itself, which is a protocol change and a separate piece of work.

// MessageSeq returns a message's arrival sequence — the same number
// ReadLastEntry hands up as Entry.RowID — and whether the store holds the id
// at all. The sidebar asks it about a message it learned of from the live
// event stream, which carries no such number: the event says WHAT arrived, the
// store says WHERE it landed, and only the second one can be compared with the
// row already on screen.
//
// A missing id is reported as absence, not as an error: the row can be
// deleted between the event and this question, and a caller that cannot order
// its message simply applies it as before.
func (s *Store) MessageSeq(ctx context.Context, messageID domain.MessageID) (int64, bool, error) {
	ref, found, err := uniqueMessageRef(ctx, s.db, string(messageID))
	if err != nil || !found {
		return 0, false, err
	}
	return s.MessageSeqByRef(ctx, ref)
}

// ReadLastEntryPerPeer returns the last arrived entry of every DM
// conversation, keyed by peer address. See lastArrivedOrder.
func (s *Store) ReadLastEntryPerPeer(ctx context.Context) (map[string]Entry, error) {
	selfAddr := s.identityAddr
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, sender, recipient, body, created_at, flag, delivery_status, ttl_seconds, metadata, row_id
		FROM (
			SELECT
				m.id, m.sender, m.recipient, m.body, m.created_at,
				m.flag, m.delivery_status, m.ttl_seconds, m.metadata, m.rowid AS row_id,
				ROW_NUMBER() OVER (
					PARTITION BY CASE WHEN m.sender = ? THEN m.recipient ELSE m.sender END
					ORDER BY m.rowid DESC
				) AS rn
			FROM messages m
			WHERE m.topic = 'dm' AND (m.sender = ? OR m.recipient = ?)
		) ranked
		WHERE rn = 1`,
		selfAddr, selfAddr, selfAddr,
	)
	if err != nil {
		return nil, fmt.Errorf("chatlog: read last per peer: %w", err)
	}
	defer func() { _ = rows.Close() }()

	result := make(map[string]Entry)
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.Sender, &e.Recipient, &e.Body, &e.CreatedAt, &e.Flag, &e.DeliveryStatus, &e.TTLSeconds, &e.Metadata, &e.RowID); err != nil {
			continue
		}
		peer := e.Recipient
		if e.Recipient == selfAddr.String() {
			peer = e.Sender
		}
		result[peer] = e
	}

	return result, rows.Err()
}

// Returns the number of deleted rows.
//
// It goes through deleteMessageTx per id rather than deleting the rows in one
// statement, and that is the point rather than an inefficiency: a message is
// never only its row. Its journals, its resend intents and its REACTIONS are the
// same message seen from other tables, there is no cascading foreign key to take
// them, and a bulk DELETE would leave a reaction whose message no longer exists
// — which the UI still draws and the re-offer still sends, forever, since both
// read reactions without joining the messages. The ids are read and deleted in
// ONE transaction so an expiry cannot half-happen.
func (s *Store) DeleteExpired(ctx context.Context) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("chatlog: begin delete expired: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM messages
		WHERE flag = 'auto-delete-ttl'
		  AND ttl_seconds > 0
		  AND datetime(created_at) < datetime('now', '-' || ttl_seconds || ' seconds')`)
	if err != nil {
		return 0, fmt.Errorf("chatlog: find expired: %w", err)
	}
	var expired []domain.MessageID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("chatlog: scan expired id: %w", err)
		}
		expired = append(expired, domain.MessageID(id))
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("chatlog: find expired: %w", err)
	}
	_ = rows.Close()

	var n int64
	for _, id := range expired {
		gone, err := deleteMessageTx(ctx, tx, id, s.identityAddr)
		if err != nil {
			return 0, fmt.Errorf("chatlog: delete expired: %w", err)
		}
		if gone {
			n++
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("chatlog: commit delete expired: %w", err)
	}

	if n > 0 {
		// Same class of deletion as a user-issued one — a message whose
		// lifetime ran out is supposed to stop existing — so the pages
		// that held it leave the write-ahead log here rather than at the
		// next automatic checkpoint. Best-effort; see CheckpointWAL.
		if err := s.CheckpointWAL(ctx); err != nil {
			log.Debug().Err(err).Msg("chatlog: wal checkpoint after the TTL sweep did not complete")
		}
	}
	return n, nil
}

// DeleteByPeer removes all messages for a conversation with the given
// identity, along with every per-message trace those rows left in the other
// tables. Returns the number of deleted message rows.
//
// The delete requests still owed by this peer go with them. They are the last
// thing left naming a conversation the user has erased, and a client that keeps
// phoning a peer about a thread its owner destroyed — or keeps a row with their
// address in it — is carrying exactly the metadata the deletion was for. The
// cost is stated plainly: peer-side deletions that had been scheduled and not
// yet acknowledged are abandoned, so the peer keeps whatever it still holds.
// Asking both sides to forget the thread first is what "Delete chat and ask the
// peer" is for; this is the user erasing their own side of it.
//
// One transaction: a wipe that removed the rows but left their journals (or
// the reverse) is a half-erased conversation, and nothing downstream could
// tell which half it got.
func (s *Store) DeleteByPeer(ctx context.Context, identity domain.PeerIdentity) (int64, error) {
	id := identity.String()
	if strings.TrimSpace(id) == "" {
		return 0, fmt.Errorf("chatlog: empty identity")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("chatlog: begin delete identity: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Each occurrence of the sub-select needs its own copy of the four
	// conversation parameters, so the argument list is built per statement
	// rather than shared.
	conversationArgs := []any{s.identityAddr, id, id, s.identityAddr}

	journalDeletes := []struct {
		statement string
		args      []any
	}{
		{`DELETE FROM seen_ack WHERE topic='dm' AND ((sender=? AND recipient=?) OR (sender=? AND recipient=?))`, conversationArgs},
		{`DELETE FROM delivery_failed WHERE topic='dm' AND ((sender=? AND recipient=?) OR (sender=? AND recipient=?))`, conversationArgs},
		{`DELETE FROM decrypt_resend_intents WHERE peer=?`, []any{id}},
		// Reactions go with the conversation for the reason the per-message
		// delete gives: they are metadata about messages that are being erased.
		//
		// Matched by SCOPE and not through the message rows. The join would
		// miss precisely the facts that are still WAITING for a message this
		// node never received — they have no row to join through — and those
		// are the ones that would outlive the wipe as "peer X reacted to
		// something in this conversation" on a conversation the user erased.
		{`DELETE FROM message_reactions WHERE scope = ?`, []any{id}},
	}
	for _, deletion := range journalDeletes {
		if _, err := tx.ExecContext(ctx, deletion.statement, deletion.args...); err != nil {
			return 0, fmt.Errorf("chatlog: delete identity journals: %w", err)
		}
	}

	// The requests owed by this peer, and any row still keyed to a message of
	// the conversation — found through the message rows, which are still here,
	// this statement running before they are removed.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM message_delete_intents WHERE peer = ?`,
		[]any{id}...); err != nil {
		return 0, fmt.Errorf("chatlog: delete identity deletion rows: %w", err)
	}

	res, err := tx.ExecContext(ctx, `
		DELETE FROM messages
		WHERE topic = 'dm'
		  AND ((sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?))`,
		s.identityAddr, id, id, s.identityAddr)
	if err != nil {
		return 0, fmt.Errorf("chatlog: delete identity: %w", err)
	}
	n, _ := res.RowsAffected()

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("chatlog: commit delete identity: %w", err)
	}

	// Same on-disk treatment as every other deletion: secure_delete
	// overwrites the freed page, but in WAL mode that overwrite is itself
	// a log frame, so the original bytes live in the -wal file until a
	// checkpoint. Erasing a whole conversation and leaving it readable
	// there would be the loudest place to skip this.
	if err := s.CheckpointWAL(ctx); err != nil {
		log.Debug().Err(err).Msg("chatlog: wal checkpoint after deleting an identity did not complete")
	}
	return n, nil
}

// CheckpointWAL folds the write-ahead log back into the database file and
// truncates it.
//
// DELETE with secure_delete on zeroes the freed pages, but in WAL mode the
// page that HELD the message is only overwritten in the log — the original
// bytes stay in the -wal file until a checkpoint retires them. For a routine
// write that is fine; for a deletion whose entire purpose is that the
// content stops existing, it is the difference between the promise and the
// file on disk.
//
// Best-effort by contract: TRUNCATE waits for readers and can report busy,
// which is not a failure of the deletion — the next checkpoint (automatic at
// ~4 MB of log, or at close) still retires the pages. Callers log and move
// on.
func (s *Store) CheckpointWAL(ctx context.Context) error {
	var busy, logFrames, checkpointed int
	if err := s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &checkpointed); err != nil {
		return fmt.Errorf("chatlog: wal checkpoint: %w", err)
	}
	if busy != 0 {
		return fmt.Errorf("chatlog: wal checkpoint busy: %d frames left", logFrames)
	}
	return nil
}

// EntryByID fetches a single chatlog entry by message ID across all
// conversations. Returns (entry, true, nil) when found,
// (zero, false, nil) when the row does not exist (idempotent caller
// path), and (zero, false, err) on database failure.
//
// Used by the message_delete handlers in DMRouter to look up the
// target message's Sender and Flag before authorizing a remote
// delete: the envelope sender of the inbound message_delete must
// match either the original Sender or the Recipient (depending on
// MessageFlag), and an immutable target is rejected outright.
func (s *Store) EntryByID(ctx context.Context, messageID domain.MessageID) (Entry, bool, error) {
	ref, found, err := uniqueMessageRef(ctx, s.db, string(messageID))
	if err != nil || !found {
		return Entry{}, false, err
	}
	return s.EntryByRef(ctx, ref)
}

// Returns true if a row was deleted.
func (s *Store) DeleteByID(ctx context.Context, messageID domain.MessageID) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("chatlog: begin delete: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	removed, err := deleteMessageTx(ctx, tx, messageID, s.identityAddr)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("chatlog: commit delete: %w", err)
	}
	return removed, nil
}

// DeleteMessages removes a batch of messages in ONE transaction and reports
// which of them were actually there. Each row still goes through
// deleteMessageTx, so the journal traces leave with it; what changes is the
// number of commits.
//
// The receiver of a conversation wipe deletes a whole thread this way. One
// transaction per row meant a thread of a few thousand messages cost a few
// thousand commits, each an fsync the caller waits on while holding the
// locks the inbound path also needs — an order of magnitude more expensive
// than the sender's side of the same wipe, for the same work.
//
// All-or-nothing per batch: a failure rolls back the whole chunk and
// reports the error, so the caller can retry those ids (delete is
// idempotent) or fall back to one at a time to isolate the row that fails.
func (s *Store) DeleteMessages(ctx context.Context, ids []domain.MessageID) ([]domain.MessageID, error) {
	if len(ids) == 0 {
		return nil, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("chatlog: begin batch delete of %d messages: %w", len(ids), err)
	}
	defer func() { _ = tx.Rollback() }()

	removed := make([]domain.MessageID, 0, len(ids))
	for _, id := range ids {
		gone, err := deleteMessageTx(ctx, tx, id, s.identityAddr)
		if err != nil {
			return nil, err
		}
		if gone {
			removed = append(removed, id)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("chatlog: commit batch delete of %d messages: %w", len(ids), err)
	}
	return removed, nil
}

// deleteMessageTx removes the message row AND every per-message trace the
// other repositories keep under the same id. It takes an executor rather
// than the store handle so both the standalone delete and the
// delete-and-schedule transaction run it inside a transaction of their own:
// a row removed while its journals survived is exactly the half-erased
// state this function exists to prevent, and its name would be a lie if the
// two halves could commit apart.
//
// The journals are the point: `seen_ack` and `delivery_failed` (migration
// 0003) and the resend intents keyed on the id (migration 0004) outlive the
// row they describe, and each of them is a record that a message with this
// id existed and how it went. Leaving them behind after a user deletes the
// message keeps exactly the metadata the deletion was supposed to remove,
// and re-seeds retry schedulers with ids that no longer resolve.
//
// Per-PEER state (`decrypt_recovery_jobs`, `peer_established`,
// `decrypt_recovery_cycles`) is deliberately untouched: it describes the
// conversation, not this message, and survives it by design. The recovery
// marks of the row itself live in its `metadata` column and go with it.
func deleteMessageTx(ctx context.Context, db readWriteContext, messageID domain.MessageID, self domain.PeerIdentity) (bool, error) {
	ref, found, err := uniqueMessageRef(ctx, db, string(messageID))
	if err != nil || !found {
		return false, err
	}
	return deleteMessageRefTx(ctx, db, ref, self)
}

func deleteMessageRefTx(ctx context.Context, db readWriteContext, ref domain.MessageRef, self domain.PeerIdentity) (bool, error) {
	res, err := db.ExecContext(ctx, `DELETE FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	for _, statement := range []string{
		`DELETE FROM seen_ack WHERE topic=? AND id=? AND sender=? AND recipient=?`,
		`DELETE FROM delivery_failed WHERE topic=? AND id=? AND sender=? AND recipient=?`,
	} {
		if _, err := db.ExecContext(ctx, statement, ref.Topic, ref.ID, ref.Sender, ref.Recipient); err != nil {
			return false, err
		}
	}
	if ref.Topic == "dm" {
		if _, err := db.ExecContext(ctx, `DELETE FROM message_reactions WHERE message_id=? AND message_sender=? AND message_recipient=?`, ref.ID, ref.Sender, ref.Recipient); err != nil {
			return false, err
		}
	}
	if ref.Topic == "dm" && ref.Sender == self.String() {
		if _, err := db.ExecContext(ctx, `DELETE FROM decrypt_resend_intents WHERE peer=? AND (original_id=? OR replacement_id=?)`, ref.Recipient, ref.ID, ref.ID); err != nil {
			return false, err
		}
	}
	return n > 0, nil
}

func (s *Store) HasEntryID(ctx context.Context, topic string, peer domain.PeerIdentity, id domain.MessageID) bool {
	found, err := s.LookupEntryID(ctx, topic, peer, id)
	return err == nil && found
}

func (s *Store) LookupEntryID(ctx context.Context, topic string, peer domain.PeerIdentity, id domain.MessageID) (bool, error) {
	if topic == "dm" {
		return s.LookupEntryInConversation(ctx, peer, id)
	}
	_, found, err := uniqueMessageRefQuery(ctx, s.db, `SELECT topic,id,sender,recipient FROM messages WHERE topic=? AND id=? LIMIT 2`, topic, id)
	return found, err
}

// HasEntryInConversation checks whether a message with the given ID exists
// within a specific DM conversation. Used to validate reply_to references
// before encrypting — prevents dangling or cross-conversation reply links.
// Collapses DB failures into false; callers that must distinguish "the row
// is genuinely absent" from "the lookup itself failed" (the reply-degrade
// path in DMCrypto.SendDirectMessage) use LookupEntryInConversation.
func (s *Store) HasEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) bool {
	found, err := s.LookupEntryInConversation(ctx, peerAddress, id)
	return err == nil && found
}

// LookupEntryInConversation reports whether a message with the given ID
// exists within a specific DM conversation, surfacing DB failures as a
// separate error instead of folding them into "not found". A nil store,
// zero peer or empty ID is a definitive miss (false, nil), matching the
// HasEntryInConversation contract.
func (s *Store) LookupEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) (bool, error) {
	if peerAddress.IsZero() || id == "" {
		return false, nil
	}
	query, params := s.peerQuery("dm", peerAddress, `SELECT COUNT(*) FROM messages WHERE id = ? AND `, ``)
	params = append([]interface{}{id}, params...)
	var count int
	if err := s.db.QueryRowContext(ctx, query, params...).Scan(&count); err != nil {
		return false, err
	}
	if count > 1 {
		return false, fmt.Errorf("%w: %s", ErrAmbiguousMessage, id)
	}
	return count == 1, nil
}

// peerQuery builds a WHERE clause for messages in a specific conversation.
// For DMs it filters by (sender=self AND recipient=peer) OR (sender=peer AND recipient=self).
// For global it filters by topic='global'.
func (s *Store) peerQuery(topic string, peerAddress domain.PeerIdentity, prefix string, suffix string) (string, []interface{}) {
	if topic == "dm" && !peerAddress.IsZero() {
		return prefix +
			`topic = 'dm' AND ((sender = ? AND recipient = ?) OR (sender = ? AND recipient = ?))` +
			suffix, []interface{}{s.identityAddr, peerAddress, peerAddress, s.identityAddr}
	}
	return prefix + `topic = 'global'` + suffix, nil
}

func scanEntries(rows *sql.Rows) ([]Entry, error) {
	var entries []Entry
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.Sender, &e.Recipient, &e.Body, &e.CreatedAt, &e.Flag, &e.DeliveryStatus, &e.TTLSeconds, &e.Metadata); err != nil {
			continue
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// scanEntriesWithRowID is scanEntries for the one query that also selects
// the rowid. Separate rather than a flag: the two differ by the column
// list of the SELECT above them, and a scanner that guesses which shape it
// was handed is a runtime error waiting for the next caller.
func scanEntriesWithRowID(rows *sql.Rows) ([]Entry, error) {
	var entries []Entry
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.Sender, &e.Recipient, &e.Body, &e.CreatedAt, &e.Flag, &e.DeliveryStatus, &e.TTLSeconds, &e.Metadata, &e.RowID); err != nil {
			continue
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}
