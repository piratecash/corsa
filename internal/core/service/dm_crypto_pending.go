package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// dm_crypto_pending.go is DMCrypto's half of a message held for its
// recipient's layer key (docs/protocol/layered-encryption.md, "The pending
// message"): the message is sealed locally into a row of its own
// (awaiting_key) instead of being refused, and when its queue is drained it
// is sealed under the layer and replaces that row in place. What the queue
// is and when it drains is the router's (dm_outbox.go).

// metadataPendingDecision is the metadata key of a pending row's decision
// snapshot. It is bound into the seal, so a row whose snapshot was changed
// does not open.
const metadataPendingDecision = "pending_decision"

// The storage marker selects the key domain. The underlying seal format
// is unchanged, including the pd1 test vectors for private networks.
const mainnetPendingPrefix = "pd2."

// errPendingRowStoreMissing marks a DMCrypto that has no chatlog to keep a
// pending message in: the message cannot wait, so it is refused.
var errPendingRowStoreMissing = errors.New("service: no chatlog to keep a pending message in")

// pendingDMText is what a pending row seals: the parts of the message its
// author wrote, and what a file announce or a recovery re-send carries
// besides. Everything else is the row's own, bound into the seal.
type pendingDMText struct {
	Body        string           `json:"body"`
	ReplyTo     domain.MessageID `json:"reply_to,omitempty"`
	Command     domain.DMCommand `json:"command,omitempty"`
	CommandData string           `json:"command_data,omitempty"`
	RetryOf     domain.MessageID `json:"retry_of,omitempty"`
	// RequireLayer survives the wait: a re-send of a layered message is
	// never sealed classic, whichever way it leaves the queue.
	RequireLayer bool `json:"require_layer,omitempty"`
	// WithoutLayer survives the wait too: a resend the author chose to send
	// without the layer that still queues behind earlier messages is sealed
	// classic once it reaches the head.
	WithoutLayer bool `json:"without_layer,omitempty"`
}

// pendingTextOf is the part of msg a pending row seals.
func pendingTextOf(msg domain.OutgoingDM) pendingDMText {
	return pendingDMText{
		Body: msg.Body, ReplyTo: msg.ReplyTo, Command: msg.Command, CommandData: msg.CommandData,
		RetryOf: msg.RetryOf, RequireLayer: msg.RequireLayer, WithoutLayer: msg.WithoutLayer,
	}
}

// heldCommands are the commands a message may carry and still wait in the
// queue for the recipient's key: a plain text (no command) and a file
// announce, whose sender mapping waits with it. Control commands never
// reach the send path.
var heldCommands = map[domain.DMCommand]bool{
	"":                           true,
	domain.DMCommandFileAnnounce: true,
}

// waitsForLayerKey reports whether msg is held as a pending row when the
// gate cannot seal it yet, instead of being refused.
func waitsForLayerKey(msg domain.OutgoingDM) bool {
	return heldCommands[msg.Command]
}

// refuseOvertakingPending refuses a send to a recipient that has messages
// waiting for its key: a message must not overtake one composed before it.
// A message that can wait is held behind them; any other keeps the
// refusal.
func (d *DMCrypto) refuseOvertakingPending(ctx context.Context, to domain.PeerIdentity) error {
	queue, err := d.pendingQueueOf(ctx, to)
	if err != nil {
		return err
	}
	if len(queue) > 0 {
		return fmt.Errorf("%w: %d earlier messages to the recipient wait for its key", ErrLayerKeyPending, len(queue))
	}
	return nil
}

// pendingQueueOf is the recipient's queue, head first; empty without a
// chatlog.
func (d *DMCrypto) pendingQueueOf(ctx context.Context, to domain.PeerIdentity) ([]chatlog.Entry, error) {
	store := d.chatlog.Store()
	if store == nil {
		return nil, nil
	}
	queue, err := store.AwaitingKeyOutgoingTo(ctx, to)
	if err != nil {
		return nil, fmt.Errorf("pending messages to the recipient: %w", err)
	}
	return queue, nil
}

// queuedAt is the time a message joins the recipient's queue at, which is
// its place in it (AwaitingKeyOutgoingTo orders by it). A recovery re-send
// joins at its original's time, which it carries. Any other message joins
// at the end: its time is not earlier than the queue's last one, so a clock
// set back while messages wait cannot put a later message ahead of them.
// The caller holds the recipient's send turn (DMCrypto.sendTurns), so the
// queue read here is still the queue when the row is written: without it a
// row written meanwhile would end up ahead of this one in the conversation and
// behind it in the queue.
func (d *DMCrypto) queuedAt(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (time.Time, error) {
	createdAt := msg.CreatedAt.Time().UTC()
	if msg.RetryOf != "" {
		return createdAt, nil
	}
	queue, err := d.pendingQueueOf(ctx, to)
	if err != nil || len(queue) == 0 {
		return createdAt, err
	}
	last, err := time.Parse(time.RFC3339, queue[len(queue)-1].CreatedAt)
	if err != nil || !last.After(createdAt) {
		return createdAt, nil
	}
	return last.UTC(), nil
}

// holdPendingDM stores msg as a pending row: sealed with the identity's
// pending-message key, never handed to the node, never emitted. The echo is
// the message as the author wrote it, awaiting the key.
//
// It is checked against the size the strictest layer profile can carry: the
// profile is not known yet, and a message too large for it would fail only
// when the key arrives, long after the author could shorten it.
func (d *DMCrypto) holdPendingDM(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (*DirectMessage, error) {
	store := d.chatlog.Store()
	if store == nil {
		return nil, errPendingRowStoreMissing
	}
	if d.protection == nil {
		return nil, ErrDMProtectionUnavailable
	}
	to = normalizedRecipient(to)
	msg.Body = strings.TrimSpace(msg.Body)
	ref := domain.MessageRef{Topic: "dm", ID: string(msg.PresetID), Sender: d.id.Address, Recipient: to.String()}
	if err := directmsg.CheckLayeredInnerSize(ref, msg); err != nil {
		return nil, err
	}
	decision, err := d.protection.pendingDecisionFor(ctx, to, msg.RequireLayer)
	if err != nil {
		return nil, err
	}
	createdAt, err := d.queuedAt(ctx, to, msg)
	if err != nil {
		return nil, err
	}
	text, err := json.Marshal(pendingTextOf(msg))
	if err != nil {
		return nil, fmt.Errorf("encode pending message: %w", err)
	}
	network := d.protection.network
	if network == domain.LegacyMainnetID {
		network = domain.MainnetID
	}
	sealed, err := d.id.SealPending(identity.PendingMessage{
		Network: network, Recipient: to, ID: msg.PresetID, CreatedAt: createdAt, Decision: decision,
	}, text)
	if err != nil {
		return nil, err
	}
	body := string(sealed)
	if network == domain.MainnetID {
		body = mainnetPendingPrefix + strings.TrimPrefix(body, identity.PendingSealPrefix)
	}
	metadata, err := pendingRowMetadata(decision)
	if err != nil {
		return nil, err
	}
	if err := d.appendPendingRow(ctx, store, chatlog.Entry{
		ID: ref.ID, Sender: ref.Sender, Recipient: ref.Recipient, Body: body,
		Flag: string(defaultOutgoingMessageFlag), CreatedAt: createdAt.Format(time.RFC3339), Metadata: metadata,
	}); err != nil {
		return nil, err
	}
	log.Info().Str("message_id", logID(ref.ID)).Str("recipient", logID(ref.Recipient)).
		Str("policy", decision.Policy().String()).Msg("dm_held_for_layer_key")
	d.pendingQueues.ring(to)
	return &DirectMessage{
		ID:            ref.ID,
		Sender:        domain.PeerIdentityFromWire(d.id.Address),
		Recipient:     to,
		Body:          msg.Body,
		ReplyTo:       msg.ReplyTo,
		RetryOf:       msg.RetryOf,
		Command:       msg.Command,
		CommandData:   msg.CommandData,
		Timestamp:     createdAt,
		ReceiptStatus: string(domain.DeliveryStatusAwaitingKey),
		Seq:           d.messageSeq(ctx, ref),
		SendOutcome:   domain.Some(domain.SendProtectionAwaitingKey),
	}, nil
}

// appendPendingRow writes the row under the conversation's write lease, so a
// removal of the conversation running now either sees the row or refuses
// it, never misses it.
func (d *DMCrypto) appendPendingRow(ctx context.Context, store *chatlog.Store, entry chatlog.Entry) error {
	release, admitted := d.removals.admitWrite(domain.PeerIdentityFromWire(entry.Recipient))
	if !admitted {
		return ErrConversationDeleteInflight
	}
	defer release()
	inserted, err := store.AppendAwaitingKey(ctx, entry)
	if err != nil {
		return err
	}
	if !inserted {
		return fmt.Errorf("pending message %s: a message with this reference is already stored", logID(entry.ID))
	}
	return nil
}

// pendingReplacementStep is what the replacement of one pending row did.
type pendingReplacementStep uint8

const (
	// pendingReplacementSent — sealed under the layer, the row replaced in
	// place and the message handed to delivery.
	pendingReplacementSent pendingReplacementStep = iota + 1
	// pendingReplacementDiscarded — the row was gone when the replacement
	// was written: deleted while it waited. Nothing was sent.
	pendingReplacementDiscarded
	// pendingReplacementUnopenable — the row did not open: it is not what
	// this identity sealed for it. Nothing was sealed or sent.
	pendingReplacementUnopenable
	// pendingReplacementRefused — the row opened, and the admission refused
	// it with a verdict (pendingReplacement.verdict). Nothing was sealed or
	// sent.
	pendingReplacementRefused
)

var pendingReplacementStepNames = map[pendingReplacementStep]string{
	pendingReplacementSent:       "sent",
	pendingReplacementDiscarded:  "discarded",
	pendingReplacementUnopenable: "unopenable",
	pendingReplacementRefused:    "refused",
}

func (s pendingReplacementStep) String() string {
	if name, ok := pendingReplacementStepNames[s]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(s))
}

// pendingReplacement is the outcome of one replacement; echo is set when
// the message was sent, verdict when the admission refused it.
type pendingReplacement struct {
	step    pendingReplacementStep
	echo    *DirectMessage
	verdict domain.UndeliverableReason
}

// pendingAdmission is asked about a pending row once it opened and before
// it is sealed: a reason settles the row with it instead of sending it.
type pendingAdmission func(row pendingRow) domain.Optional[domain.UndeliverableReason]

// pendingRow is a pending row opened: the message and everything its seal
// is bound to.
type pendingRow struct {
	ref       domain.MessageRef
	to        domain.PeerIdentity
	createdAt time.Time
	decision  domain.PendingDMDecision
	text      pendingDMText
	// withoutLayerByUser is the author's choice, made while the message
	// waited, to send it without the layer (chatlog.MarkSendWithoutLayer).
	withoutLayerByUser bool
}

// replacePendingDM seals one pending row as the contact's stored state
// allows now and replaces the row in place through the node, which sends
// it. ErrLayerKeyPending and ErrRecipientKeysUnknown mean the message
// keeps waiting; any other error is a fault, and the row is left as it is.
//
// A quoted message deleted while this one waited does not stop it: the
// quote is dropped, as for a reply sent at once.
func (d *DMCrypto) replacePendingDM(ctx context.Context, entry chatlog.Entry, admit pendingAdmission) (pendingReplacement, error) {
	if d.protection == nil {
		return pendingReplacement{}, ErrDMProtectionUnavailable
	}
	row, err := d.openPendingRow(entry)
	if errors.Is(err, identity.ErrPendingOpenFailed) {
		log.Warn().Err(err).Str("message_id", logID(entry.ID)).Msg("dm_pending_open_failed")
		return pendingReplacement{step: pendingReplacementUnopenable}, nil
	}
	if err != nil {
		return pendingReplacement{}, err
	}
	if verdict, refused := admit(row).Get(); refused {
		return pendingReplacement{step: pendingReplacementRefused, verdict: verdict}, nil
	}
	contact, err := d.ensureRecipientContact(ctx, row.to.String())
	if err != nil {
		return pendingReplacement{}, err
	}
	replyTo, err := d.replyTargetStillThere(ctx, row.to, row.text.ReplyTo)
	if err != nil {
		return pendingReplacement{}, err
	}
	msg := domain.OutgoingDM{
		Body: row.text.Body, ReplyTo: replyTo, RetryOf: row.text.RetryOf, Command: row.text.Command, CommandData: row.text.CommandData,
		RequireLayer: row.text.RequireLayer, // A queue-wide choice cannot override the encrypted resend requirement.
		WithoutLayer: !row.text.RequireLayer && (row.text.WithoutLayer || row.withoutLayerByUser),
		PresetID:     domain.MessageID(row.ref.ID), CreatedAt: domain.TimeOf(row.createdAt),
	}
	sealed, err := d.protection.sealPendingDM(ctx, domain.DMRecipient{Address: row.to, BoxKeyBase64: contact.BoxKey}, msg, msg.PresetID, row.decision)
	if err != nil {
		return pendingReplacement{}, err
	}
	localNode := d.rpc.LocalNode()
	if localNode == nil {
		return pendingReplacement{}, fmt.Errorf("pending message %s: no local node to hand it to", logID(row.ref.ID))
	}
	reply := localNode.SubmitOwnReplacement(ctx, ownDMFrame(row.ref, row.createdAt, outgoingSeal{sealedDM: sealed}))
	if reply.Type == "error" {
		refusal := protocol.ErrorFromCode(reply.Code)
		if errors.Is(refusal, protocol.ErrStoreDiscarded) {
			return pendingReplacement{step: pendingReplacementDiscarded}, nil
		}
		return pendingReplacement{}, fmt.Errorf("pending message %s: %w", logID(row.ref.ID), refusal)
	}
	if reply.Type != "message_stored" && reply.Type != "message_known" {
		return pendingReplacement{}, sendRejection(reply)
	}
	if d.onSendSuccess != nil {
		d.onSendSuccess(row.to.String())
	}
	d.noteOwnSend(ctx, row.ref, sealed.note)
	log.Info().Str("message_id", logID(row.ref.ID)).Str("recipient", logID(row.ref.Recipient)).
		Str("protection", sealed.protection.String()).Msg("dm_pending_sent")
	return pendingReplacement{step: pendingReplacementSent, echo: &DirectMessage{
		ID:            row.ref.ID,
		Sender:        domain.PeerIdentityFromWire(d.id.Address),
		Recipient:     row.to,
		Body:          msg.Body,
		ReplyTo:       msg.ReplyTo,
		RetryOf:       msg.RetryOf,
		Command:       msg.Command,
		CommandData:   msg.CommandData,
		Timestamp:     row.createdAt,
		ReceiptStatus: storedMessageStatus(reply),
		Seq:           entry.RowID,
		Protection:    sealed.protection,
		SendOutcome:   domain.Some(domain.SendProtectionQueued),
		OwnNote:       domain.OwnMessageNote{Send: sealed.note},
	}}, nil
}

// replyTargetStillThere returns replyTo when the quoted message is still in
// the conversation, and nothing when it was deleted meanwhile. A failure to
// look is an error, not an absence.
func (d *DMCrypto) replyTargetStillThere(ctx context.Context, to domain.PeerIdentity, replyTo domain.MessageID) (domain.MessageID, error) {
	if replyTo == "" {
		return "", nil
	}
	found, err := d.chatlog.Store().LookupEntryInConversation(ctx, to, replyTo)
	if err != nil {
		return "", fmt.Errorf("reply_to validation for %q: %w", replyTo, err)
	}
	if !found {
		log.Warn().Str("reply_to", logID(string(replyTo))).Str("peer", logID(to.String())).
			Msg("dm_pending_reply_target_gone_sending_without_quote")
		return "", nil
	}
	return replyTo, nil
}

// Only the authenticated plaintext distinguishes a layered resend from
// a normal message queued for a contact with a required key.
func (d *DMCrypto) pendingAllowsClassic(entry chatlog.Entry) bool {
	row, err := d.openPendingRow(entry)
	return err == nil && !row.text.RequireLayer
}

// openPendingRow opens a pending row this identity wrote. A row that is not
// one — another sender, a snapshot or a time that does not parse, a body
// that does not open for exactly this row — is identity.ErrPendingOpenFailed.
func (d *DMCrypto) openPendingRow(entry chatlog.Entry) (pendingRow, error) {
	if d.protection == nil {
		return pendingRow{}, ErrDMProtectionUnavailable
	}
	if entry.Sender != d.id.Address {
		return pendingRow{}, fmt.Errorf("%w: the row is not this identity's", identity.ErrPendingOpenFailed)
	}
	decision, err := pendingDecisionOfRow(entry.Metadata)
	if err != nil {
		return pendingRow{}, fmt.Errorf("%w: %w", identity.ErrPendingOpenFailed, err)
	}
	withoutLayerByUser, err := chatlog.SendWithoutLayerFromMetadata(entry.Metadata)
	if err != nil {
		return pendingRow{}, fmt.Errorf("%w: %w", identity.ErrPendingOpenFailed, err)
	}
	createdAt, err := time.Parse(time.RFC3339, entry.CreatedAt)
	if err != nil {
		return pendingRow{}, fmt.Errorf("%w: created_at: %w", identity.ErrPendingOpenFailed, err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	text, err := openPendingText(d.id, d.protection.network, ref, createdAt, decision, entry.Body)
	if err != nil {
		return pendingRow{}, err
	}
	return pendingRow{
		ref:       ref,
		to:        domain.PeerIdentityFromWire(entry.Recipient),
		createdAt: createdAt.UTC(),
		decision:  decision,
		text:      text,

		withoutLayerByUser: withoutLayerByUser,
	}, nil
}

// openPendingText opens the body of the pending row ref names. It is the
// one place a pending body is read, for the queue and for the history alike.
func openPendingText(id *identity.Identity, network domain.NetworkID, ref domain.MessageRef, createdAt time.Time, decision domain.PendingDMDecision, body string) (pendingDMText, error) {
	// Choose once before authentication. The row network is bound into
	// both the key and AAD, so relabelling cannot open a different row.
	if payload, ok := strings.CutPrefix(body, mainnetPendingPrefix); ok && (network == domain.LegacyMainnetID || network == domain.MainnetID) {
		network = domain.MainnetID
		body = identity.PendingSealPrefix + payload
	} else if network == domain.MainnetID {
		network = domain.LegacyMainnetID
	}
	plaintext, err := id.OpenPending(identity.PendingMessage{
		Network: network, Recipient: domain.PeerIdentityFromWire(ref.Recipient), ID: domain.MessageID(ref.ID),
		CreatedAt: createdAt, Decision: decision,
	}, identity.SealedPending(body))
	if err != nil {
		return pendingDMText{}, err
	}
	var text pendingDMText
	if err := json.Unmarshal(plaintext, &text); err != nil || strings.TrimSpace(text.Body) == "" {
		return pendingDMText{}, fmt.Errorf("%w: the sealed message is malformed", identity.ErrPendingOpenFailed)
	}
	return text, nil
}

// pendingRowMetadata is the metadata a pending row is created with: the
// decision snapshot. AppendAwaitingKey adds never_emitted to it.
func pendingRowMetadata(decision domain.PendingDMDecision) (string, error) {
	encoded, err := json.Marshal(map[string]domain.PendingDMDecision{metadataPendingDecision: decision})
	if err != nil {
		return "", fmt.Errorf("encode pending decision: %w", err)
	}
	return string(encoded), nil
}

// pendingDecisionOfRow reads the decision snapshot out of a pending row's
// metadata.
func pendingDecisionOfRow(metadata string) (domain.PendingDMDecision, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(metadata), &fields); err != nil {
		return domain.PendingDMDecision{}, fmt.Errorf("pending row metadata: %w", err)
	}
	raw, present := fields[metadataPendingDecision]
	if !present {
		return domain.PendingDMDecision{}, errors.New("pending row metadata carries no decision")
	}
	var decision domain.PendingDMDecision
	if err := json.Unmarshal(raw, &decision); err != nil {
		return domain.PendingDMDecision{}, fmt.Errorf("pending row decision: %w", err)
	}
	return decision, nil
}

// ownDMFrame is the send_message frame of one of this identity's own direct
// messages: the frame of an ordinary send and of a pending message's
// replacement are the same frame.
//
// defaultOutgoingMessageFlag: either participant may have the message
// removed from both sides — the per-message form of the bulk wipe's
// authority, read on receipt (authorizedToDelete).
func ownDMFrame(ref domain.MessageRef, createdAt time.Time, sealed outgoingSeal) protocol.Frame {
	return protocol.Frame{
		Type:       "send_message",
		Topic:      "dm",
		ID:         ref.ID,
		Address:    ref.Sender,
		Recipient:  ref.Recipient,
		Flag:       string(defaultOutgoingMessageFlag),
		CreatedAt:  createdAt.UTC().Format(time.RFC3339),
		TTLSeconds: sealed.ttlSeconds,
		Body:       sealed.ciphertext,
	}
}

// liftLayerLookupPause ends the pause after a fruitless resolution of the
// contact; without the gate there is none.
func (d *DMCrypto) liftLayerLookupPause(peer domain.PeerIdentity) {
	if d == nil || d.protection == nil {
		return
	}
	d.protection.liftLookupPause(peer)
}
