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

// errPendingRowStoreMissing marks a DMCrypto that has no chatlog to keep a
// pending message in: the message cannot wait, so it is refused.
var errPendingRowStoreMissing = errors.New("service: no chatlog to keep a pending message in")

// pendingDMText is what a pending row seals: the parts of the message its
// author wrote. Everything else is the row's own, bound into the seal.
type pendingDMText struct {
	Body    string           `json:"body"`
	ReplyTo domain.MessageID `json:"reply_to,omitempty"`
}

// waitsForLayerKey reports whether msg is held as a pending row when the
// gate cannot seal it yet. Only a plain text message is: a file announce
// and a recovery re-send have state of their own that a pending row does
// not carry, and they keep the refusal (ErrLayerKeyPending) that their
// callers already retry on.
func waitsForLayerKey(msg domain.OutgoingDM) bool {
	return msg.Command == "" && msg.RetryOf == ""
}

// composedNow fixes the message's identity and composition time before the
// send is attempted, so a message the gate holds keeps both: the pending
// row is stored under the ID and the time the author composed it at.
func composedNow(msg domain.OutgoingDM) (domain.OutgoingDM, error) {
	if msg.PresetID == "" {
		id, err := protocol.NewMessageID()
		if err != nil {
			return msg, err
		}
		msg.PresetID = domain.MessageID(id)
	}
	if !msg.CreatedAt.Valid() {
		msg.CreatedAt = domain.TimeOf(time.Now().UTC().Truncate(time.Second))
	}
	return msg, nil
}

// refuseOvertakingPending refuses a send to a recipient that has messages
// waiting for its key: a message must not overtake one composed before it.
// SendDirectMessage holds the refused message behind them; every other
// path keeps the refusal.
func (d *DMCrypto) refuseOvertakingPending(ctx context.Context, to domain.PeerIdentity) error {
	store := d.chatlog.Store()
	if store == nil {
		return nil
	}
	queue, err := store.AwaitingKeyOutgoingTo(ctx, to)
	if err != nil {
		return fmt.Errorf("pending messages to the recipient: %w", err)
	}
	if len(queue) > 0 {
		return fmt.Errorf("%w: %d earlier messages to the recipient wait for its key", ErrLayerKeyPending, len(queue))
	}
	return nil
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
	to = domain.PeerIdentityFromWire(strings.TrimSpace(to.String()))
	msg.Body = strings.TrimSpace(msg.Body)
	ref := domain.MessageRef{Topic: "dm", ID: string(msg.PresetID), Sender: d.id.Address, Recipient: to.String()}
	if err := directmsg.CheckLayeredInnerSize(ref, msg); err != nil {
		return nil, err
	}
	decision, err := d.protection.pendingDecisionFor(ctx, to)
	if err != nil {
		return nil, err
	}
	createdAt := msg.CreatedAt.Time().UTC()
	text, err := json.Marshal(pendingDMText{Body: msg.Body, ReplyTo: msg.ReplyTo})
	if err != nil {
		return nil, fmt.Errorf("encode pending message: %w", err)
	}
	sealed, err := d.id.SealPending(identity.PendingMessage{
		Network: d.protection.network, Recipient: to, ID: msg.PresetID, CreatedAt: createdAt, Decision: decision,
	}, text)
	if err != nil {
		return nil, err
	}
	metadata, err := pendingRowMetadata(decision)
	if err != nil {
		return nil, err
	}
	if err := d.appendPendingRow(ctx, store, chatlog.Entry{
		ID: ref.ID, Sender: ref.Sender, Recipient: ref.Recipient, Body: string(sealed),
		Flag: string(defaultOutgoingMessageFlag), CreatedAt: createdAt.Format(time.RFC3339), Metadata: metadata,
	}); err != nil {
		return nil, err
	}
	log.Info().Str("message_id", logID(ref.ID)).Str("recipient", logID(ref.Recipient)).
		Str("policy", decision.Policy().String()).Msg("dm_held_for_layer_key")
	return &DirectMessage{
		ID:            ref.ID,
		Sender:        domain.PeerIdentityFromWire(d.id.Address),
		Recipient:     to,
		Body:          msg.Body,
		ReplyTo:       msg.ReplyTo,
		Timestamp:     createdAt,
		ReceiptStatus: string(domain.DeliveryStatusAwaitingKey),
		Seq:           d.messageSeq(ctx, ref),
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
)

var pendingReplacementStepNames = map[pendingReplacementStep]string{
	pendingReplacementSent:       "sent",
	pendingReplacementDiscarded:  "discarded",
	pendingReplacementUnopenable: "unopenable",
}

func (s pendingReplacementStep) String() string {
	if name, ok := pendingReplacementStepNames[s]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(s))
}

// pendingReplacement is the outcome of one replacement; echo is set when
// the message was sent.
type pendingReplacement struct {
	step pendingReplacementStep
	echo *DirectMessage
}

// pendingRow is a pending row opened: the message and everything its seal
// is bound to.
type pendingRow struct {
	ref       domain.MessageRef
	to        domain.PeerIdentity
	createdAt time.Time
	decision  domain.PendingDMDecision
	text      pendingDMText
}

// replacePendingDM seals one pending row as the contact's stored state
// allows now and replaces the row in place through the node, which sends
// it. ErrLayerKeyPending and ErrRecipientKeysUnknown mean the message
// keeps waiting; any other error is a fault, and the row is left as it is.
//
// A quoted message deleted while this one waited does not stop it: the
// quote is dropped, as for a reply sent at once.
func (d *DMCrypto) replacePendingDM(ctx context.Context, entry chatlog.Entry) (pendingReplacement, error) {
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
	contact, err := d.ensureRecipientContact(ctx, row.to.String())
	if err != nil {
		return pendingReplacement{}, err
	}
	replyTo, err := d.replyTargetStillThere(ctx, row.to, row.text.ReplyTo)
	if err != nil {
		return pendingReplacement{}, err
	}
	msg := domain.OutgoingDM{Body: row.text.Body, ReplyTo: replyTo, PresetID: domain.MessageID(row.ref.ID), CreatedAt: domain.TimeOf(row.createdAt)}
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
	log.Info().Str("message_id", logID(row.ref.ID)).Str("recipient", logID(row.ref.Recipient)).
		Str("protection", sealed.protection.String()).Msg("dm_pending_sent")
	return pendingReplacement{step: pendingReplacementSent, echo: &DirectMessage{
		ID:            row.ref.ID,
		Sender:        domain.PeerIdentityFromWire(d.id.Address),
		Recipient:     row.to,
		Body:          msg.Body,
		ReplyTo:       msg.ReplyTo,
		Timestamp:     row.createdAt,
		ReceiptStatus: storedMessageStatus(reply),
		Seq:           entry.RowID,
		Protection:    sealed.protection,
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
	}, nil
}

// openPendingText opens the body of the pending row ref names. It is the
// one place a pending body is read, for the queue and for the history alike.
func openPendingText(id *identity.Identity, network domain.NetworkID, ref domain.MessageRef, createdAt time.Time, decision domain.PendingDMDecision, body string) (pendingDMText, error) {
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
