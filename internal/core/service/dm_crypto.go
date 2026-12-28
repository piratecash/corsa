package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/logid"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// ErrReplyToNotFound marks a send rejected by reply-reference validation:
// msg.ReplyTo names a message that is absent from the chatlog for that
// conversation at send time. The sentinel asserts ABSENCE, nothing more —
// it cannot distinguish "deleted after the user quoted it" from an ID
// that never existed or belongs to another conversation; the chatlog
// keeps no tombstones to tell those apart. Callers attach the meaning:
// DMRouter.SendMessageAsync (the composer path, where ReplyTo provenance is a
// bubble the user clicked in THIS conversation) reads it as
// deleted-mid-compose and degrades to a plain send; direct
// DesktopClient/SDK callers get the error as-is and decide themselves.
// A chatlog lookup FAILURE is a different error, never this sentinel —
// see the validation block in SendDirectMessage.
var ErrReplyToNotFound = errors.New("reply_to message not found in conversation")

// DMCrypto owns all direct-message cryptographic operations split out of
// the former DesktopClient:
//
//   - encryption and send (SendDirectMessage)
//   - inbound decryption (DecryptIncomingMessage)
//   - contact bootstrap during decryption (fetchContactsForDecrypt)
//   - header-only contact import (importIncomingDMHeaderContacts)
//
// Dependencies are narrow and explicit: it uses the LocalRPCClient for node
// RPCs, the ChatlogGateway for reply-reference validation, and the local
// identity for key material. No direct reach into config, filetransfer,
// or chat persistence writes.
type DMCrypto struct {
	dmV2SendTTL     time.Duration              // fixture-selected lifetime
	dmV2ReadNetwork string                     // test-only opt-in in the overlay
	ownDMPort       node.OwnDMProvenancePort   // private candidate constructor only
	ownDMObserver   func(node.OwnDMSubmission) // synchronous, outside node locks; no default observer
	rpc             *LocalRPCClient
	chatlog         *ChatlogGateway
	id              *identity.Identity
	envelopes       directmsg.EnvelopeReader // the node's reader; zero reads classic only
	// protection decides and seals every outgoing dm-topic message. nil
	// seals nothing: a send without it fails with ErrDMProtectionUnavailable.
	protection *DMProtection
	// removals is the client's removal gate: a pending row is written under
	// its lease, as every other row is. nil admits every write.
	removals *removalGate
	// pendingQueues tells the queue of a message held for its recipient's
	// key. nil tells nobody: the queue's pass over the store finds the
	// message.
	pendingQueues *peerDoorbell
	// sendTurns runs the sends to one recipient one at a time, from the
	// moment the message is fixed to the moment it is held or handed to the
	// node, so the queue a send reads is still the queue when it writes.
	sendTurns recipientTurns
	// onDecryptFailure is the §4.10 single entry point: every decrypt path
	// (live, previews, batch) reports through it. Optional — nil means no
	// recovery subsystem is wired (SDK consumers). Set once at wiring time
	// by the DMRouter, before any decrypt path can run.
	onDecryptFailure func(DecryptFailure)

	// onDecryptSuccess is the §4.10 receiver-side qualifying chokepoint:
	// EVERY successfully decrypted incoming DM flows through it — the live
	// event path, the history load and the previews alike — because both
	// the established fact and the retry_of acceptance must not depend on
	// which chat the UI happens to have open when the message arrives.
	onDecryptSuccess func(*DirectMessage)

	// onSendSuccess is the sender-side qualifying chokepoint: EVERY
	// accepted user-authored outgoing DM flows through it — the composer,
	// the RPC send, the file-transfer bridge — because the established
	// fact must not depend on WHICH surface the user sent from.
	onSendSuccess func(peer string)
}

// defaultOutgoingMessageFlag is the deletion policy this build stamps on
// the direct messages it sends. It is the author's own answer to "may my
// counterpart erase this from their side too", and it decides, on the
// receiving end, whether deleting a message someone wrote to you also
// asks them to drop their copy (authorizedToDelete).
const defaultOutgoingMessageFlag = protocol.MessageFlagAnyDelete

// DecryptFailureClass separates the §4.10 outcome classes: only the
// CONFIRMED crypto-fail (authenticated envelope, unreadable sealed parts)
// leads to a notice; a missing sender key leads to a key lookup and a
// local retry; everything else is not a recovery matter at all.
type DecryptFailureClass uint8

const (
	// DecryptFailureMissingSenderKey — the sender's public key is unknown,
	// verification could not even start.
	DecryptFailureMissingSenderKey DecryptFailureClass = iota + 1
	// DecryptFailureSealedUnreadable — the envelope authenticated but no
	// sealed part opened with the current keys.
	DecryptFailureSealedUnreadable
)

// DecryptFailure describes one failed decrypt of a stored DM row.
type DecryptFailure struct {
	MessageID string
	Sender    string
	Recipient string
	Class     DecryptFailureClass
	// LayerOutcome is what the reader learned about the outer layer. It
	// belongs to DecryptFailureSealedUnreadable, where the reader always
	// states it; a missing sender key never reached the layers and has none.
	LayerOutcome domain.LayerOpenOutcome
}

// missingSenderKeyFailure is the report of a row whose author's key is
// unknown: verification could not start, so no layer was touched.
func missingSenderKeyFailure(messageID, sender, recipient string) DecryptFailure {
	return DecryptFailure{MessageID: messageID, Sender: sender, Recipient: recipient, Class: DecryptFailureMissingSenderKey}
}

// sealedUnreadableFailure turns a read error into the confirmed crypto-fail
// report, carrying the reader's layer outcome; ok is false for an error of
// any other class.
func sealedUnreadableFailure(err error, messageID, sender, recipient string) (DecryptFailure, bool) {
	outcome, unreadable := directmsg.SealedUnreadableOutcome(err)
	if !unreadable {
		return DecryptFailure{}, false
	}
	return DecryptFailure{MessageID: messageID, Sender: sender, Recipient: recipient,
		Class: DecryptFailureSealedUnreadable, LayerOutcome: outcome}, true
}

// noteDecryptFailure funnels a failed decrypt into the recovery hook,
// applying the §4.10 entry condition: only rows addressed TO this node
// FROM somebody else qualify — a failed decrypt of one's own outgoing row
// is a manual-fallback case, never a network recovery.
func (d *DMCrypto) noteDecryptFailure(failure DecryptFailure) {
	if d.onDecryptFailure == nil || failure.MessageID == "" {
		return
	}
	if failure.Recipient != d.id.Address || failure.Sender == d.id.Address {
		return
	}
	d.onDecryptFailure(failure)
}

// noteReadFailure reports a read error of the confirmed crypto-fail class
// and ignores every other one.
func (d *DMCrypto) noteReadFailure(err error, messageID, sender, recipient string) {
	if failure, unreadable := sealedUnreadableFailure(err, messageID, sender, recipient); unreadable {
		d.noteDecryptFailure(failure)
	}
}

// noteDecryptSuccess funnels a decrypted message into the success hook
// under the same entry condition as the failure side: incoming only.
func (d *DMCrypto) noteDecryptSuccess(msg *DirectMessage) {
	if d.onDecryptSuccess == nil || msg == nil {
		return
	}
	if msg.Recipient.String() != d.id.Address || msg.Sender.String() == d.id.Address {
		return
	}
	d.onDecryptSuccess(msg)
}

// notePreviewDecryptSuccess adapts a preview-path decrypt for the success
// hook: previews are a first-read surface like any other — a replacement
// first seen in the sidebar after a restart must close recovery, and a
// decrypted incoming DM must establish the peer, whether or not the chat
// ever opens.
func (d *DMCrypto) notePreviewDecryptSuccess(entry *chatlog.Entry, opened openedDM) {
	d.noteDecryptSuccess(&DirectMessage{
		ID:         entry.ID,
		Sender:     domain.PeerIdentityFromWire(entry.Sender),
		Recipient:  domain.PeerIdentityFromWire(entry.Recipient),
		Body:       opened.plain.Body,
		RetryOf:    sanitizedRetryOf(opened.plain.RetryOf),
		Protection: opened.protection,
	})
}

// messageSeq asks the store where a message landed in the local arrival
// order. Zero on every failure, and deliberately so: the number exists only to
// order two previews against each other, so "unknown" has to mean "cannot be
// ordered" — never "oldest", which would let a lookup failure drop a live
// message from the sidebar. Bounded so a slow database delays a message rather
// than holding the decrypt path open.
func (d *DMCrypto) messageSeq(ctx context.Context, ref domain.MessageRef) int64 {
	if d.chatlog == nil || d.chatlog.Store() == nil || ref.ID == "" {
		return 0
	}
	// The caller's context is deliberately stripped of its cancellation. On
	// the send path it has already been spent on the RPC, so a deadline
	// reached just as the node accepted the message would leave the sequence
	// unknown on a send that SUCCEEDED — and an echo without a sequence is
	// refused by the sidebar, putting back the symptom this ordering exists to
	// remove. The question here is a single indexed read of a row that is
	// already committed; it gets its own short bound instead.
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	seq, ok, err := d.chatlog.Store().MessageSeqByRef(readCtx, ref)
	if err != nil {
		log.Warn().Err(err).
			Str("message_id", logid.Of(ref.ID)).
			Msg("dm_crypto: could not read the message's arrival sequence; the sidebar cannot order it")
		return 0
	}
	if !ok {
		// Normal: the row can be deleted between the event and this question,
		// and a headless node may store nothing at all.
		return 0
	}
	return seq
}

// previewTimestamp reads a stored row's created_at for the sidebar.
//
// A row whose stamp cannot be parsed still has a body, and the body is what
// the sidebar shows, so the preview is built either way with the zero time —
// which costs nothing now that the sidebar orders conversations by when
// things happened here rather than by this column. What the zero time must
// not do is pass silently: an unparsable created_at means some writer put a
// format in there that this build does not understand, and that is worth a
// line in the log rather than a preview that quietly claims January 1, year 1.
func previewTimestamp(entry *chatlog.Entry) time.Time {
	ts, err := parseTimestamp(entry.CreatedAt)
	if err != nil {
		log.Warn().
			Str("message_id", logid.Of(entry.ID)).
			Str("created_at", entry.CreatedAt).
			Msg("dm_crypto: unreadable created_at on a stored row; the sidebar shows it without a time")
		return time.Time{}
	}
	return ts.UTC()
}

// DMCryptoOpts are the optional dependencies of the DM crypto path.
type DMCryptoOpts struct {
	// Envelopes reads dm-v1 envelopes of every protection. It must be the
	// reader of the node that admits them: a layered envelope is bound to
	// the node's network, and a reader bound to another one refuses it. A
	// client without a node passes directmsg.ClassicEnvelopeReader(), which
	// states that no network is known instead of leaving it to a default.
	Envelopes directmsg.EnvelopeReader
	// Protection is the gate every outgoing dm-topic message is sealed
	// through. Without it nothing is sealed: the send fails closed instead
	// of falling back to a classic copy the contact's requirement may
	// forbid.
	Protection *DMProtection
	// Removals is the client's removal gate, shared with the message
	// store: a message held for its recipient's key is written under the
	// same lease as any row of the conversation.
	Removals *removalGate
	// PendingQueues is the doorbell of the queue that sends held messages:
	// a hold rings it, so the queue learns of the recipient at once. A
	// client without the queue passes none.
	PendingQueues *peerDoorbell
}

// NewDMCrypto wires the dependencies that the DM crypto path needs: the
// local node's RPC, the chat log and the local identity always, the rest
// through opts.
func NewDMCrypto(rpc *LocalRPCClient, chatlog *ChatlogGateway, id *identity.Identity, opts DMCryptoOpts) *DMCrypto {
	return &DMCrypto{rpc: rpc, chatlog: chatlog, id: id, envelopes: opts.Envelopes, protection: opts.Protection, removals: opts.Removals, pendingQueues: opts.PendingQueues}
}

// SendDirectMessage encrypts msg for recipient to and submits it through
// the local node. Returns the decrypted echo so callers can render the
// message in the active conversation without a round-trip through the
// decrypt path.
//
// A message the protection gate cannot seal yet — the recipient's layer
// key is not known, or earlier messages to it still wait for it — is not
// refused but kept as a pending row (holdPendingDM), and the echo says it
// awaits the key. The send never waits for the recipient's resolution: the
// gate starts it in the background and the queue sends the message once it
// has answered.
func (d *DMCrypto) SendDirectMessage(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (*DirectMessage, error) {
	return d.sendDirectMessageWithResidence(ctx, ctx, to, msg)
}

// ownOutgoingDM is one of this identity's messages ready to be sealed: its
// recipient's box key, its reference and the moment it was composed at,
// fixed before the seal so a message the gate holds keeps both.
type ownOutgoingDM struct {
	recipient domain.DMRecipient
	ref       domain.MessageRef
	msg       domain.OutgoingDM
}

// sendDirectMessageWithResidence sends msg in the recipient's turn: the
// queue it reads to decide whether to hold the message, the time the
// message joins the queue at and the row it is held or stored in are one
// step no other send to the recipient interleaves with. Without the turn a
// send could read an empty queue, then be overtaken by a message held
// meanwhile, and the conversation (rowid) and the queue (created_at) would
// disagree about which of the two came first.
func (d *DMCrypto) sendDirectMessageWithResidence(ctx, residence context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (*DirectMessage, error) {
	turn := d.sendTurns.take(normalizedRecipient(to))
	defer turn.leave()
	if err := turn.await(ctx); err != nil {
		return nil, fmt.Errorf("wait for the earlier send to the recipient: %w", err)
	}
	outgoing, err := d.prepareOwnDM(ctx, to, msg)
	if err != nil {
		return nil, err
	}
	sealed, err := d.sealUnlessHeld(ctx, outgoing)
	if errors.Is(err, ErrLayerKeyPending) && waitsForLayerKey(outgoing.msg) {
		return d.holdPendingDM(ctx, outgoing.recipient.Address, outgoing.msg)
	}
	if err != nil {
		return nil, err
	}
	createdAt := outgoing.msg.CreatedAt.Time()
	reply, err := d.submitOwnDM(ctx, residence, ownDMFrame(outgoing.ref, createdAt, sealed), createdAt)
	if err != nil {
		return nil, err
	}
	if reply.Type != "message_stored" && reply.Type != "message_known" {
		return nil, sendRejection(reply)
	}
	if d.onSendSuccess != nil {
		d.onSendSuccess(outgoing.ref.Recipient)
	}
	d.noteOwnSend(ctx, outgoing.ref, sealed.note)
	echo := d.ownSentEcho(ctx, outgoing, sealed.protection, reply)
	echo.OwnNote.Send = sealed.note
	return echo, nil
}

// normalizedRecipient is the recipient as the send path keys it.
func normalizedRecipient(to domain.PeerIdentity) domain.PeerIdentity {
	return domain.PeerIdentityFromWire(strings.TrimSpace(to.String()))
}

// ownNoteOfRow is the note of entry when it is one of this identity's own
// rows; a contact's row carries none.
func (d *DMCrypto) ownNoteOfRow(entry chatlog.Entry) domain.OwnMessageNote {
	if entry.Sender != d.id.Address {
		return domain.OwnMessageNote{}
	}
	return ownMessageNoteOf(entry)
}

// prepareOwnDM checks msg and fixes everything the seal is bound to: the
// recipient's box key, the message's ID and the moment it was composed at.
func (d *DMCrypto) prepareOwnDM(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM) (ownOutgoingDM, error) {
	if d.rpc != nil && d.rpc.LocalNode().UserBlocks().Contains(to) {
		return ownOutgoingDM{}, blocklist.ErrBlocked
	}
	to = normalizedRecipient(to)
	msg.Body = strings.TrimSpace(msg.Body)
	msg.ReplyTo = domain.MessageID(strings.TrimSpace(string(msg.ReplyTo)))
	if err := validateOwnOutgoingDM(to, msg); err != nil {
		return ownOutgoingDM{}, err
	}

	contact, err := d.ensureRecipientContact(ctx, to.String())
	if err != nil {
		return ownOutgoingDM{}, err
	}

	// Reply-reference validation runs after the contact fetch, immediately
	// before the reference is baked into the
	// ciphertext. Checking at the top of the function left the discovery
	// window for a
	// concurrent message_delete / conversation wipe to remove the quoted
	// row after it had already passed validation — the send would then
	// carry a dead reply_to that the deleted-mid-compose degrade path
	// (DMRouter.SendMessageAsync) never got to see. The residual window is
	// encrypt+dispatch; a deletion landing inside it yields a dangling
	// reference, which every renderer must tolerate anyway (the peer can
	// delete the quoted message seconds after a fully valid send).
	//
	// A store lookup failure is deliberately NOT ErrReplyToNotFound: the
	// sentinel asserts "the row is absent", and callers degrade to a
	// plain send on it — masking a broken chatlog behind that would
	// silently strip quotes from every reply while the DB is unhealthy.
	if msg.ReplyTo != "" && d.chatlog != nil && d.chatlog.Store() != nil {
		found, lookupErr := d.chatlog.Store().LookupEntryInConversation(ctx, to, msg.ReplyTo)
		if lookupErr != nil {
			return ownOutgoingDM{}, fmt.Errorf("reply_to validation for %q: %w", msg.ReplyTo, lookupErr)
		}
		if !found {
			return ownOutgoingDM{}, fmt.Errorf("reply_to message %q not found in conversation with %s: %w", msg.ReplyTo, to, ErrReplyToNotFound)
		}
	}

	if msg.PresetID == "" {
		id, err := protocol.NewMessageID()
		if err != nil {
			return ownOutgoingDM{}, err
		}
		msg.PresetID = domain.MessageID(id)
	}

	// One message, one timestamp. The wire carries RFC3339, whose resolution
	// is a second, and the same instant is handed back to the caller for the
	// sidebar. Keeping the nanoseconds on the returned copy made the UI's
	// moment up to a second AHEAD of the row every other reader sees, and the
	// sidebar takes the newer of two stamps as the newer message: everything
	// written inside the rest of that second — our own next message, and the
	// peer's reply — then read as OLDER than what was already on screen, and
	// the preview kept showing the message before it. Truncating here rather
	// than formatting twice is what makes the two provably the same value.
	//
	// The same moment is the message's CreatedAt, sealed into both copies. A
	// caller that fixed it at compose time keeps it: a recovery re-send is
	// stored under its original's moment.
	createdAt := time.Now().UTC()
	if msg.CreatedAt.Valid() {
		createdAt = msg.CreatedAt.Time().UTC()
	}
	msg.CreatedAt = domain.TimeOf(createdAt.Truncate(time.Second))

	return ownOutgoingDM{
		recipient: domain.DMRecipient{Address: to, BoxKeyBase64: contact.BoxKey},
		ref:       domain.MessageRef{Topic: "dm", ID: string(msg.PresetID), Sender: d.id.Address, Recipient: to.String()},
		msg:       msg,
	}, nil
}

// validateOwnOutgoingDM is the structural check of an own message before
// anything is read for it.
func validateOwnOutgoingDM(to domain.PeerIdentity, msg domain.OutgoingDM) error {
	// Control DMs (message_delete, message_delete_ack) must travel on the
	// dedicated control wire path that bypasses chatlog persistence and
	// the LocalChangeNewMessage event — the regular send_message path
	// would surface them as visible "[delete]" rows in the sender's chat
	// (the exact failure mode docs/dm-commands.md is designed to avoid).
	// This guard is the canonical chokepoint: every higher-level entry
	// point (DesktopClient.SendDirectMessage, DMRouter.SendMessage)
	// funnels through here, so a single check covers all of them.
	switch {
	case msg.Command.IsControl():
		return fmt.Errorf("control DM (command=%s) must be sent through SendControlMessage, not SendDirectMessage", msg.Command)
	case to.IsZero() || msg.Body == "":
		return fmt.Errorf("recipient and message are required")
	case !msg.ReplyTo.IsValidOrEmpty():
		return fmt.Errorf("reply_to must be a valid message ID (UUID v4)")
	case !msg.PresetID.IsValidOrEmpty():
		return fmt.Errorf("preset id must be a valid message ID (UUID v4)")
	}
	return nil
}

// sealUnlessHeld seals the message, unless earlier messages to the same
// recipient still wait for its key: nothing overtakes a message composed
// before it, so it is checked before the gate, which would otherwise seal
// this one the moment the key is known. ErrLayerKeyPending means nothing
// was sealed.
func (d *DMCrypto) sealUnlessHeld(ctx context.Context, outgoing ownOutgoingDM) (outgoingSeal, error) {
	if err := d.refuseOvertakingPending(ctx, outgoing.recipient.Address); err != nil {
		return outgoingSeal{}, err
	}
	// The echo states what this send sealed, decided by the branch that
	// seals it, so the mark under an own message never claims more than
	// what actually went out.
	return d.sealOutgoing(ctx, outgoing.recipient, outgoing.msg, outgoing.msg.PresetID)
}

// ownSentEcho is the message as it was handed to the node.
func (d *DMCrypto) ownSentEcho(ctx context.Context, outgoing ownOutgoingDM, protection domain.MessageProtection, reply protocol.Frame) *DirectMessage {
	return &DirectMessage{
		ID:          outgoing.ref.ID,
		Sender:      domain.PeerIdentityFromWire(d.id.Address),
		Recipient:   outgoing.recipient.Address,
		Body:        outgoing.msg.Body, // plaintext — already known to us
		ReplyTo:     outgoing.msg.ReplyTo,
		RetryOf:     outgoing.msg.RetryOf,
		Command:     outgoing.msg.Command,
		CommandData: outgoing.msg.CommandData,
		Timestamp:   outgoing.msg.CreatedAt.Time(),
		// The node answers "queued" when it stored the row but held the
		// message back because the recipient is unreachable. Reporting
		// "sent" for those was the lie the sender had no way to see
		// through: nothing later corrects an optimistic echo until the
		// conversation is reloaded.
		ReceiptStatus: storedMessageStatus(reply),
		// The node has accepted and stored the row by now, so this echo can
		// carry its place in the local order. Without it the caller's
		// optimistic sidebar update would be unorderable against a message
		// that arrived while this send was in flight, and a slow send would
		// put its own text back over a newer one.
		Seq:         d.messageSeq(ctx, outgoing.ref),
		Protection:  protection,
		SendOutcome: domain.Some(domain.SendProtectionQueued),
	}
}

// outgoingSeal is a sealed outgoing message and the lifetime the frame
// carries for it; zero is the node's default.
type outgoingSeal struct {
	sealedDM
	ttlSeconds int
}

// sealOutgoing seals msg through the protection gate. The dm-v2 QA branch
// has no outer layer, so the gate is asked first whether the contact may
// be sent the classic layer alone.
func (d *DMCrypto) sealOutgoing(ctx context.Context, recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID) (outgoingSeal, error) {
	if d.protection == nil {
		return outgoingSeal{}, ErrDMProtectionUnavailable
	}
	// A message that requires the layer never takes the branch without it.
	if d.dmV2SendTTL <= 0 || msg.RequireLayer {
		sealed, err := d.protection.sealDirectMessage(ctx, recipient, msg, id)
		return outgoingSeal{sealedDM: sealed}, err
	}
	if err := d.protection.refuseClassicOnly(ctx, recipient.Address); err != nil {
		return outgoingSeal{}, err
	}
	now := msg.CreatedAt.Time()
	ciphertext, err := directmsg.SealV2(d.id, recipient, directmsg.V2Metadata{
		V2Binding: directmsg.V2Binding{
			Network: d.dmV2ReadNetwork, Topic: "dm", ID: string(id),
			Sender: d.id.Address, Recipient: recipient.Address.String(), Flag: string(defaultOutgoingMessageFlag),
		},
		CreatedAt: now.Unix(), ExpiresAt: now.Add(d.dmV2SendTTL).Unix(),
	}, directmsg.PlainMessage{
		Body: msg.Body, CreatedAt: now, ReplyTo: string(msg.ReplyTo),
		Command: string(msg.Command), CommandData: msg.CommandData, RetryOf: string(msg.RetryOf),
	})
	if err != nil {
		return outgoingSeal{}, err
	}
	return outgoingSeal{
		sealedDM:   sealedDM{ciphertext: ciphertext, protection: domain.ClassicMessageProtection()},
		ttlSeconds: int(d.dmV2SendTTL / time.Second),
	}, nil
}

// layerLookupDue reports whether a send to the contact would first wait for
// the contact's layer to be resolved; false without the gate.
func (d *DMCrypto) layerLookupDue(ctx context.Context, to domain.PeerIdentity) bool {
	if d == nil || d.protection == nil {
		return false
	}
	return d.protection.lookupDue(ctx, to)
}

// awaitLayerLookup waits within ctx for the contact's layer to be
// resolved, so the send that follows reads what the resolution stored, and
// says how the resolution ended.
func (d *DMCrypto) awaitLayerLookup(ctx context.Context, to domain.PeerIdentity) layerLookupAnswer {
	if d == nil || d.protection == nil {
		return layerLookupNotRun
	}
	return d.protection.awaitLookupAnswer(ctx, to)
}

// storedMessageStatus reads the node's answer to "did this go anywhere?"
// out of a message_stored reply. An older node — or one that put the
// message straight on the wire — says nothing, and that means sent.
func storedMessageStatus(reply protocol.Frame) string {
	if reply.Status == protocol.MessageStatusQueued {
		return MessageStatusQueued
	}
	return MessageStatusSent
}

// DeliveryCancellation is what the node could establish while stopping a
// delivery. HooksRemoved is for the log; NeverEmitted is the one the
// caller acts on.
type DeliveryCancellation struct {
	// NeverEmitted reports that the envelope provably never reached the
	// wire, so the recipient cannot hold a copy. False means "not
	// knowable", never "it was delivered".
	NeverEmitted bool
	// HooksRemoved counts the delivery hooks the node actually dropped.
	HooksRemoved int
}

// CancelMessageDelivery asks the node to stop delivering a DM we sent
// earlier: the envelope leaves the store-and-forward backlog and every
// queue that could still emit it (node.Service.CancelOutgoingDelivery).
//
// It is the undo of SendDirectMessage above, and lives beside it for that
// reason.
func (d *DMCrypto) CancelMessageDelivery(ctx context.Context, to domain.PeerIdentity, messageID domain.MessageID) (DeliveryCancellation, error) {
	if to.IsZero() {
		return DeliveryCancellation{}, fmt.Errorf("cancel delivery: recipient is required")
	}
	if !messageID.IsValid() {
		return DeliveryCancellation{}, fmt.Errorf("cancel delivery: message id %q is not a valid UUID v4", messageID)
	}

	reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type:      "cancel_message_delivery",
		Topic:     "dm",
		ID:        string(messageID),
		Recipient: to.String(),
	})
	if err != nil {
		return DeliveryCancellation{}, fmt.Errorf("cancel delivery of %s: %w", messageID, err)
	}
	if reply.Type == "error" {
		return DeliveryCancellation{}, fmt.Errorf("cancel delivery of %s: node refused: %s (%s)", messageID, reply.Error, reply.Code)
	}

	cancellation := DeliveryCancellation{
		NeverEmitted: reply.Status == node.CancelStatusNeverEmitted,
		HooksRemoved: reply.Count,
	}
	log.Debug().
		Str("message_id", logid.Of(string(messageID))).
		Str("recipient", logid.Of(to.String())).
		Int("hooks_removed", cancellation.HooksRemoved).
		Bool("never_emitted", cancellation.NeverEmitted).
		Msg("dm_crypto: outgoing delivery cancelled")
	return cancellation, nil
}

// FreezeMessageDelivery stops the node from sending one message without
// withdrawing it, and reports whether it provably never reached the wire.
//
// A single delete classifies from the ROW — its durable never-emitted mark
// — and that mark only means something while nothing can emit the message
// behind the reader's back. The freeze is ended by CancelMessageDelivery,
// which every route that takes it runs immediately afterwards.
func (d *DMCrypto) FreezeMessageDelivery(ctx context.Context, messageID domain.MessageID) (bool, error) {
	return d.freezeMessageDelivery(ctx, domain.PeerIdentity{}, messageID)
}

func (d *DMCrypto) FreezeMessageDeliveryTo(ctx context.Context, peer domain.PeerIdentity, messageID domain.MessageID) (bool, error) {
	if peer.IsZero() {
		return false, fmt.Errorf("freeze delivery requires a recipient")
	}
	return d.freezeMessageDelivery(ctx, peer, messageID)
}

func (d *DMCrypto) freezeMessageDelivery(ctx context.Context, peer domain.PeerIdentity, messageID domain.MessageID) (bool, error) {
	reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type:      "freeze_message_delivery",
		Topic:     "dm",
		ID:        string(messageID),
		Recipient: peer.String(),
	})
	if err != nil {
		return false, fmt.Errorf("freeze delivery of %s: %w", messageID, err)
	}
	if reply.Type == "error" {
		return false, fmt.Errorf("freeze delivery of %s: node refused: %s (%s)", messageID, reply.Error, reply.Code)
	}
	return reply.Status == node.CancelStatusNeverEmitted, nil
}

// CancelConversationDelivery asks the node to stop delivering everything
// we still owe the peer: the bulk form of CancelMessageDelivery, used
// when the user wipes the whole thread.
//
// Returns how many messages were withdrawn. The count is for the log —
// the wipe proceeds either way, for the reason given at its call site.
func (d *DMCrypto) CancelConversationDelivery(ctx context.Context, peer domain.PeerIdentity, scope []domain.MessageID) (ConversationCancellation, error) {
	var result ConversationCancellation
	if peer.IsZero() {
		return result, fmt.Errorf("cancel conversation delivery: peer is required")
	}

	ids := make([]string, 0, len(scope))
	for _, id := range scope {
		ids = append(ids, string(id))
	}
	reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type:      "cancel_conversation_delivery",
		Topic:     "dm",
		Recipient: peer.String(),
		IDs:       ids,
	})
	if err != nil {
		return result, fmt.Errorf("cancel conversation delivery to %s: %w", peer, err)
	}
	if reply.Type == "error" {
		return result, fmt.Errorf("cancel conversation delivery to %s: node refused: %s (%s)", peer, reply.Error, reply.Code)
	}

	result.Cancelled = reply.Count
	result.NeverEmitted = make(map[domain.MessageID]struct{}, len(reply.IDs))
	for _, id := range reply.IDs {
		result.NeverEmitted[domain.MessageID(id)] = struct{}{}
	}

	log.Debug().
		Str("peer", logid.Of(peer.String())).
		Int("messages", result.Cancelled).
		Int("never_emitted", len(result.NeverEmitted)).
		Msg("dm_crypto: outgoing deliveries to the peer cancelled")
	return result, nil
}

// FreezeConversationDelivery asks the node to stop sending everything we
// still owe the peer WITHOUT withdrawing it, and reports which of the ids
// provably never reached the wire.
//
// The wipe classifies against this answer and against the rows' own marks,
// then either commits — CancelConversationDelivery withdraws for real — or
// aborts, and ThawConversationDelivery puts everything back. Freezing
// rather than cancelling up front is what makes the abort possible: a
// cancellation cannot be undone, so a transaction that then failed would
// leave the user with messages on screen that will never be sent.
func (d *DMCrypto) FreezeConversationDelivery(ctx context.Context, peer domain.PeerIdentity, scope []domain.MessageID) (ConversationFreeze, error) {
	var result ConversationFreeze
	if peer.IsZero() {
		return result, fmt.Errorf("freeze conversation delivery: peer is required")
	}

	ids := make([]string, 0, len(scope))
	for _, id := range scope {
		ids = append(ids, string(id))
	}
	reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type:      "freeze_conversation_delivery",
		Topic:     "dm",
		Recipient: peer.String(),
		IDs:       ids,
	})
	if err != nil {
		return result, fmt.Errorf("freeze conversation delivery to %s: %w", peer, err)
	}
	if reply.Type == "error" {
		return result, fmt.Errorf("freeze conversation delivery to %s: node refused: %s (%s)", peer, reply.Error, reply.Code)
	}

	result.Frozen = reply.Count
	result.NeverEmitted = make(map[domain.MessageID]struct{}, len(reply.IDs))
	for _, id := range reply.IDs {
		result.NeverEmitted[domain.MessageID(id)] = struct{}{}
	}
	log.Debug().
		Str("peer", logid.Of(peer.String())).
		Int("frozen", result.Frozen).
		Int("never_emitted", len(result.NeverEmitted)).
		Msg("dm_crypto: deliveries to the peer frozen for a wipe")
	return result, nil
}

// ThawConversationDelivery ends a freeze the wipe did not commit.
func (d *DMCrypto) ThawConversationDelivery(ctx context.Context, peer domain.PeerIdentity, scope []domain.MessageID) error {
	if len(scope) == 0 {
		return nil
	}
	ids := make([]string, 0, len(scope))
	for _, id := range scope {
		ids = append(ids, string(id))
	}
	reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type:      "thaw_conversation_delivery",
		Topic:     "dm",
		Recipient: peer.String(),
		IDs:       ids,
	})
	if err != nil {
		return fmt.Errorf("thaw conversation delivery to %s: %w", peer, err)
	}
	if reply.Type == "error" {
		return fmt.Errorf("thaw conversation delivery to %s: node refused: %s (%s)", peer, reply.Error, reply.Code)
	}
	return nil
}

// ConversationFreeze is what the node knew when it stopped sending. The
// answer is authoritative for as long as the freeze holds: nothing can
// emit a frozen message, so it cannot go stale while the wipe decides.
type ConversationFreeze struct {
	Frozen       int
	NeverEmitted map[domain.MessageID]struct{}
}

// sendRejection turns a refused send into an error that keeps the node's
// REASON. Collapsing every refusal into "unexpected send reply: error"
// threw away the one bit that decides what to tell the user: whether the
// refusal is transient. The store-deferred case makes that visible —
// while the refusals of deleted ids cannot be read, the node declines to
// store anything in the conversation, sending included, and "try again in
// a moment" is a very different message from "this failed".
//
// The sentinel is wrapped, not returned bare, so errors.Is keeps working
// while the text still names what happened.
func sendRejection(reply protocol.Frame) error {
	if reply.Type != "error" {
		return fmt.Errorf("unexpected send reply: %s", reply.Type)
	}
	sentinel := protocol.ErrorFromCode(reply.Code)
	if detail := strings.TrimSpace(reply.Error); detail != "" {
		return fmt.Errorf("send refused: %s: %w", detail, sentinel)
	}
	return fmt.Errorf("send refused: %w", sentinel)
}

// ConversationCancellation is what a whole-conversation withdrawal took
// back. NeverEmitted names the ids the node can prove never reached the
// wire — the same claim a single withdrawal makes, and used for the same
// reason: a message nobody has ever seen is not requested from the peer,
// because the request would be how they learn it existed.
type ConversationCancellation struct {
	Cancelled    int
	NeverEmitted map[domain.MessageID]struct{}
}

// DecryptIncomingMessage turns a local-change event into a typed
// DirectMessage. Returns nil for events that are not DM-related or cannot
// be decrypted (missing sender key). Malformed reply_to references are
// silently cleared — a remote peer cannot inject dangling cross-thread
// reply links this way.
func (d *DMCrypto) DecryptIncomingMessage(ctx context.Context, event protocol.LocalChangeEvent) *DirectMessage {
	if event.Type != protocol.LocalChangeNewMessage || event.Topic != "dm" {
		return nil
	}

	senderPubKey, ok := d.resolveSenderPubKey(event.Sender)
	if !ok {
		// The §4.10 missing_sender_key class: the row stays undecrypted
		// until a key lookup lands, then re-decrypts locally on the next
		// read — no notice.
		d.noteDecryptFailure(missingSenderKeyFailure(event.MessageID, event.Sender, event.Recipient))
		return nil
	}

	ts, parseErr := parseTimestamp(event.CreatedAt)
	opened, err := d.applicationOpener().open(d.id, localMessageRef(event), senderPubKey, event.Body, ts, &event.Flag)
	if err != nil {
		// The CONFIRMED crypto-fail class (envelope authenticated, keys
		// rotated underneath it) is the one case the notice exists for.
		d.noteReadFailure(err, event.MessageID, event.Sender, event.Recipient)
		return nil
	}

	if parseErr != nil {
		// The row's own time is unreadable, so this one is invented — and an
		// invented moment must still be a moment the chatlog could hold.
		// Second resolution is what every stored created_at has; a value with
		// nanoseconds would outrank every honest row of the same second and
		// freeze the sidebar on this message. Logged rather than swallowed:
		// an unparsable created_at is a row somebody wrote in a format we do
		// not understand, and that is worth knowing about.
		ts = time.Now().UTC().Truncate(time.Second)
		log.Warn().
			Str("message_id", logid.Of(event.MessageID)).
			Str("created_at", event.CreatedAt).
			Msg("dm_crypto: unreadable created_at on an incoming message; showing the time it was decrypted")
	}

	msg := opened.plain
	status := MessageStatusDelivered
	if event.Sender == d.id.Address {
		// Our own message, so the node is the only witness of whether it
		// went anywhere — and it says so in the event. Deriving "sent"
		// here regardless is what let this path win the race against the
		// synchronous send reply and show a held message as sent.
		status = MessageStatusSent
		if event.Status == protocol.MessageStatusQueued {
			status = MessageStatusQueued
		}
	}

	replyTo := domain.MessageID(msg.ReplyTo)
	if replyTo != "" {
		if !replyTo.IsValid() {
			replyTo = ""
		} else if store := d.chatlog.Store(); store != nil {
			peerAddress := event.Sender
			if event.Sender == d.id.Address {
				peerAddress = event.Recipient
			}
			// Inline decryption has no error path to take — this builds one
			// message for the UI — so a lookup that FAILED keeps the
			// reference instead of dropping it. Dropping was the worse of the
			// two: a cancelled context or an unhealthy database silently
			// stripped a valid quote, while a kept reference is what every
			// renderer already tolerates (the peer can delete the quoted
			// message at any time).
			found, err := store.LookupEntryInConversation(ctx, domain.PeerIdentityFromWire(peerAddress), domain.MessageID(replyTo))
			if err != nil {
				log.Warn().Err(err).
					Str("message_id", string(event.MessageID)).
					Msg("reply reference lookup failed; keeping the reference")
			} else if !found {
				replyTo = ""
			}
		}
	}

	decrypted := &DirectMessage{
		ID:            event.MessageID,
		Sender:        domain.PeerIdentityFromWire(event.Sender),
		Recipient:     domain.PeerIdentityFromWire(event.Recipient),
		Body:          msg.Body,
		ReplyTo:       replyTo,
		RetryOf:       sanitizedRetryOf(msg.RetryOf),
		Command:       domain.DMCommand(msg.Command),
		CommandData:   msg.CommandData,
		Timestamp:     ts,
		ReceiptStatus: status,
		// The event says WHAT arrived; only the store can say where it landed
		// in the local order, and the sidebar needs that to compare this
		// message with whatever is already on the row.
		Seq:        d.messageSeq(ctx, localMessageRef(event)),
		Protection: opened.protection,
	}
	d.noteDecryptSuccess(decrypted)
	return decrypted
}

// sanitizedRetryOf mirrors the ReplyTo treatment: a malformed id degrades
// to "no link" rather than poisoning downstream consumers.
func sanitizedRetryOf(raw string) domain.MessageID {
	retryOf := domain.MessageID(raw)
	if retryOf != "" && !retryOf.IsValid() {
		return ""
	}
	return retryOf
}

// FetchConversation loads the full chat history for a single peer from the
// local chatlog, decrypts it, and returns the messages. Called on demand
// when the user switches conversation rather than keeping every thread in
// memory.
func (d *DMCrypto) FetchConversation(ctx context.Context, peerAddress domain.PeerIdentity) ([]DirectMessage, error) {
	peerAddress = domain.PeerIdentityFromWire(strings.TrimSpace(peerAddress.String()))
	if peerAddress.IsZero() {
		return nil, fmt.Errorf("peer address is required")
	}
	store := d.chatlog.Store()
	if store == nil {
		return nil, fmt.Errorf("chatlog not available")
	}

	entries, err := d.chatlog.Read(ctx, "dm", peerAddress)
	if err != nil {
		return nil, fmt.Errorf("chatlog read: %w", err)
	}

	senderSet := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		senderSet[entry.Sender] = struct{}{}
	}
	senders := make([]string, 0, len(senderSet))
	for s := range senderSet {
		senders = append(senders, s)
	}
	decryptContacts, err := d.fetchContactsForDecrypt(ctx, senders)
	if err != nil {
		return nil, err
	}

	receiptsReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_delivery_receipts", Recipient: d.id.Address})
	if err != nil {
		return nil, err
	}
	deliveryReceipts := receiptRecordsFromFrames(receiptsReply.Receipts)
	pendingReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_pending_messages", Topic: "dm"})
	if err != nil {
		return nil, err
	}
	pendingMessages := pendingMessagesFromFrame(pendingReply)

	records := make([]MessageRecord, 0, len(entries))
	for _, entry := range entries {
		ts, parseErr := parseTimestamp(entry.CreatedAt)
		if parseErr != nil {
			continue
		}
		records = append(records, MessageRecord{
			ID:              entry.ID,
			Seq:             entry.RowID,
			Flag:            entry.Flag,
			Timestamp:       ts.UTC(),
			Sender:          entry.Sender,
			Recipient:       entry.Recipient,
			Body:            entry.Body,
			PersistedStatus: string(entry.DeliveryStatus),
			AwaitingWire:    awaitingWire(entry.Metadata),
			Pending:         pendingRecordDecision(&entry),
			OwnNote:         d.ownNoteOfRow(entry),
		})
	}

	messages := decryptDirectMessagesWithOpener(d.id, d.applicationOpener(), decryptContacts, records, deliveryReceipts, pendingMessages, d.onDecryptFailure, d.onDecryptSuccess)
	// A failed reply lookup fails the READ. Returning the messages anyway
	// handed the caller history with quotes silently removed and called it a
	// success.
	if err := sanitizeReplyReferences(ctx, messages, store, d.id.Address); err != nil {
		return nil, err
	}
	return messages, nil
}

// FetchConversationPreviews loads the last message for each DM thread and
// returns preview data for the sidebar. Combines chatlog summaries with
// receipt / pending state from the node so unread badges survive restart.
func (d *DMCrypto) FetchConversationPreviews(ctx context.Context) ([]ConversationPreview, error) {
	if d.chatlog.Store() == nil {
		return nil, fmt.Errorf("chatlog not available")
	}

	lastEntries, err := d.chatlog.ReadLastEntryPerPeer(ctx)
	if err != nil {
		return nil, fmt.Errorf("chatlog previews: %w", err)
	}

	unreadByPeer := make(map[string]int)
	summaries, err := d.chatlog.ListConversations(ctx)
	if err != nil {
		return nil, fmt.Errorf("chatlog summaries: %w", err)
	}
	// The summaries also carry the ORDER: the store returns them newest
	// arrival first, and that is the order the sidebar seeds itself in. The
	// entries above are a map, so walking them directly gave the startup a
	// different order every launch, and the sort that hid it ranked
	// conversations by the timestamps their senders printed.
	order := make([]string, 0, len(summaries))
	ranked := make(map[string]struct{}, len(summaries))
	for _, conv := range summaries {
		if _, seen := ranked[conv.PeerAddress]; !seen {
			ranked[conv.PeerAddress] = struct{}{}
			order = append(order, conv.PeerAddress)
		}
		if conv.UnreadCount > 0 {
			unreadByPeer[conv.PeerAddress] = conv.UnreadCount
		}
	}
	// Defensive: a conversation with a last row but no summary cannot happen —
	// both read the same table — and dropping it would be a worse answer than
	// an unordered tail.
	for peerAddr := range lastEntries {
		if _, seen := ranked[peerAddr]; !seen {
			ranked[peerAddr] = struct{}{}
			order = append(order, peerAddr)
		}
	}

	senders := make([]string, 0, len(lastEntries))
	for _, entry := range lastEntries {
		senders = append(senders, entry.Sender)
	}
	decryptContacts, err := d.fetchContactsForDecrypt(ctx, senders)
	if err != nil {
		return nil, err
	}

	out := make([]ConversationPreview, 0, len(lastEntries))
	for _, peerAddr := range order {
		entry, ok := lastEntries[peerAddr]
		if !ok {
			// A summary without a last row: the conversation was emptied
			// between the two reads. There is no preview to build.
			continue
		}
		peer := domain.PeerIdentityFromWire(peerAddr)
		senderRaw := entry.Sender
		sender := domain.PeerIdentityFromWire(senderRaw)

		var senderPubKey string
		if senderRaw == d.id.Address {
			senderPubKey = identity.PublicKeyBase64(d.id.PublicKey)
		} else {
			contact, ok := decryptContacts[senderRaw]
			if (!ok || contact.PubKey == "") && !directmsg.IsLocalHistory(entry.Body) {
				// The sidebar render is one of the §4.10 entry points:
				// without this report, recovery for a never-opened chat
				// would not start at all.
				d.noteDecryptFailure(missingSenderKeyFailure(entry.ID, entry.Sender, entry.Recipient))
				ts := previewTimestamp(&entry)
				out = append(out, ConversationPreview{
					PeerAddress: peer,
					Sender:      sender,
					Body:        "",
					Timestamp:   ts,
					UnreadCount: unreadByPeer[peerAddr],
					Seq:         entry.RowID,
				})
				continue
			}
			senderPubKey = contact.PubKey
		}

		opened, decryptErr := d.openPreviewDM(&entry, senderPubKey)
		if decryptErr != nil {
			d.noteReadFailure(decryptErr, entry.ID, entry.Sender, entry.Recipient)
			ts := previewTimestamp(&entry)
			out = append(out, ConversationPreview{
				PeerAddress: peer,
				Sender:      sender,
				Body:        "",
				Timestamp:   ts,
				UnreadCount: unreadByPeer[peerAddr],
				Seq:         entry.RowID,
			})
			continue
		}

		d.notePreviewDecryptSuccess(&entry, opened)
		ts := previewTimestamp(&entry)
		out = append(out, ConversationPreview{
			PeerAddress: peer,
			Sender:      sender,
			Body:        opened.plain.Body,
			Timestamp:   ts,
			UnreadCount: unreadByPeer[peerAddr],
			Seq:         entry.RowID,
		})
	}

	return out, nil
}

// FetchSinglePreview loads and decrypts the last message for a single
// conversation. Returns (nil, nil) when the conversation is empty.
func (d *DMCrypto) FetchSinglePreview(ctx context.Context, peerAddress domain.PeerIdentity) (*ConversationPreview, error) {
	peerAddress = domain.PeerIdentityFromWire(strings.TrimSpace(peerAddress.String()))
	if peerAddress.IsZero() {
		return nil, fmt.Errorf("peer address is required")
	}
	if d.chatlog.Store() == nil {
		return nil, fmt.Errorf("chatlog not available")
	}

	entry, err := d.chatlog.ReadLastEntry(ctx, "dm", peerAddress)
	if err != nil {
		return nil, fmt.Errorf("chatlog read last: %w", err)
	}
	if entry == nil {
		return nil, nil
	}

	senderRaw := entry.Sender
	sender := domain.PeerIdentityFromWire(senderRaw)
	contacts, err := d.fetchContactsForDecrypt(ctx, []string{senderRaw})
	if err != nil {
		return nil, err
	}

	var senderPubKey string
	if senderRaw == d.id.Address {
		senderPubKey = identity.PublicKeyBase64(d.id.PublicKey)
	} else {
		contact, ok := contacts[senderRaw]
		if (!ok || contact.PubKey == "") && !directmsg.IsLocalHistory(entry.Body) {
			d.noteDecryptFailure(missingSenderKeyFailure(entry.ID, entry.Sender, entry.Recipient))
			ts := previewTimestamp(entry)
			return &ConversationPreview{
				PeerAddress: peerAddress,
				Sender:      sender,
				Body:        "",
				Timestamp:   ts,
				Seq:         entry.RowID,
			}, nil
		}
		senderPubKey = contact.PubKey
	}

	ts := previewTimestamp(entry)

	opened, decryptErr := d.openPreviewDM(entry, senderPubKey)
	if decryptErr != nil {
		d.noteReadFailure(decryptErr, entry.ID, entry.Sender, entry.Recipient)
		return &ConversationPreview{
			PeerAddress: peerAddress,
			Sender:      sender,
			Body:        "",
			Timestamp:   ts,
			Seq:         entry.RowID,
		}, nil
	}

	d.notePreviewDecryptSuccess(entry, opened)
	return &ConversationPreview{
		PeerAddress: peerAddress,
		Sender:      sender,
		Body:        opened.plain.Body,
		Timestamp:   ts,
		Seq:         entry.RowID,
	}, nil
}

// MarkConversationSeen fires delivery-seen receipts for each unseen message
// sent by counterparty. Silently skips messages that are already at seen
// status or originated from the local identity.
func (d *DMCrypto) MarkConversationSeen(ctx context.Context, counterparty domain.PeerIdentity, messages []DirectMessage) error {
	if d.rpc != nil && d.rpc.LocalNode().UserBlocks().Contains(counterparty) {
		return nil
	}
	counterparty = domain.PeerIdentityFromWire(strings.TrimSpace(counterparty.String()))
	if counterparty.IsZero() {
		return nil
	}

	var firstErr error
	seenAt := time.Now().UTC().Format(time.RFC3339)

	for _, message := range messages {
		if message.Sender != counterparty || message.Recipient != domain.PeerIdentityFromWire(d.id.Address) {
			continue
		}
		if message.ReceiptStatus == protocol.ReceiptStatusSeen {
			continue
		}

		reply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
			Type:        "send_delivery_receipt",
			ID:          message.ID,
			Address:     d.id.Address,
			Recipient:   counterparty.String(),
			Status:      protocol.ReceiptStatusSeen,
			DeliveredAt: seenAt,
		})
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if reply.Type != "receipt_stored" && reply.Type != "receipt_known" {
			if firstErr == nil {
				firstErr = fmt.Errorf("unexpected receipt reply: %s", reply.Type)
			}
		}
	}

	return firstErr
}

// ErrRecipientKeysUnknown is the typed "cannot encrypt yet" failure: the
// recipient's box key has not reached this node through any channel. A
// distinguishable sentinel rather than error text, so the UI can show a
// human explanation ("keys not received yet — key lookup is running") and
// the send path can gate on it instead of string-matching.
var ErrRecipientKeysUnknown = errors.New("recipient's encryption keys are not known yet — waiting for key discovery")

// ensureRecipientContact makes sure the local trust store has an entry for
// recipient before encryption. Falls back to the wider fetch_contacts set
// and triggers a one-shot import when only network contacts know the key
// material.
func (d *DMCrypto) ensureRecipientContact(ctx context.Context, recipient string) (Contact, error) {
	trustedReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_trusted_contacts"})
	if err != nil {
		return Contact{}, err
	}
	trustedContacts := contactsFromFrame(trustedReply)
	if contact, ok := trustedContacts[recipient]; ok && contact.BoxKey != "" {
		return contact, nil
	}

	networkReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_contacts"})
	if err != nil {
		return Contact{}, err
	}
	networkContacts := contactsFromFrame(networkReply)
	contact, ok := networkContacts[recipient]
	if !ok || contact.BoxKey == "" {
		return Contact{}, ErrRecipientKeysUnknown
	}
	if contact.PubKey == "" || contact.BoxSignature == "" {
		return Contact{}, fmt.Errorf("recipient trust data is incomplete")
	}

	importReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{
		Type: "import_contacts",
		Contacts: []protocol.ContactFrame{{
			Address: recipient,
			PubKey:  contact.PubKey,
			BoxKey:  contact.BoxKey,
			BoxSig:  contact.BoxSignature,
		}},
	})
	if err != nil {
		return Contact{}, err
	}
	if importReply.Type != "contacts_imported" {
		return Contact{}, fmt.Errorf("unexpected contacts import reply: %s", importReply.Type)
	}

	trustedReply, err = d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_trusted_contacts"})
	if err != nil {
		return Contact{}, err
	}
	trustedContacts = contactsFromFrame(trustedReply)
	contact, ok = trustedContacts[recipient]
	if !ok || contact.BoxKey == "" {
		return Contact{}, ErrRecipientKeysUnknown
	}
	return contact, nil
}

// fetchContactsForDecrypt loads trusted contacts and, if any sender in the
// supplied list is missing, supplements with network contacts. Trusted
// contacts always take precedence over network ones. This helper
// deduplicates the contact-fetching pattern used by FetchConversation,
// FetchConversationPreviews, and FetchSinglePreview.
//
// The local identity address is excluded from the missing-sender check
// because all callers already handle sender==self via the identity key,
// without needing contacts. This avoids a spurious fetch_contacts roundtrip
// on every conversation that contains outgoing messages.
func (d *DMCrypto) fetchContactsForDecrypt(ctx context.Context, senders []string) (map[string]Contact, error) {
	contactsReply, err := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_trusted_contacts"})
	if err != nil {
		return nil, err
	}
	contacts := contactsFromFrame(contactsReply)

	myAddr := d.id.Address
	needNetwork := false
	for _, sender := range senders {
		if sender == myAddr {
			continue
		}
		if _, ok := contacts[sender]; !ok {
			needNetwork = true
			break
		}
	}
	if !needNetwork {
		return contacts, nil
	}

	networkReply, networkErr := d.rpc.LocalRequestFrameCtx(ctx, protocol.Frame{Type: "fetch_contacts"})
	if networkErr != nil {
		return nil, fmt.Errorf("fetch network contacts: %w", networkErr)
	}
	networkContacts := contactsFromFrame(networkReply)
	merged := make(map[string]Contact, len(contacts)+len(networkContacts))
	for addr, nc := range networkContacts {
		merged[addr] = nc
	}
	for addr, tc := range contacts {
		merged[addr] = tc // trusted wins
	}
	return merged, nil
}

// importIncomingDMHeaderContacts imports contacts for DM senders that are
// not yet in the trusted store. Header-only variant — does not require
// decrypted message bodies. Used by NodeProber.ProbeNode when a fresh DM
// header arrives for an unknown counterparty.
func (d *DMCrypto) importIncomingDMHeaderContacts(trustedContacts, networkContacts map[string]Contact, headers []DMHeader) int {
	toImport := make(map[string]protocol.ContactFrame)

	for _, h := range headers {
		if h.Recipient != domain.PeerIdentityFromWire(d.id.Address) || h.Sender == domain.PeerIdentityFromWire(d.id.Address) {
			continue
		}
		if _, ok := trustedContacts[h.Sender.String()]; ok {
			continue
		}
		contact, ok := networkContacts[h.Sender.String()]
		if !ok || contact.BoxKey == "" || contact.PubKey == "" || contact.BoxSignature == "" {
			continue
		}
		toImport[h.Sender.String()] = protocol.ContactFrame{
			Address: h.Sender.String(),
			PubKey:  contact.PubKey,
			BoxKey:  contact.BoxKey,
			BoxSig:  contact.BoxSignature,
		}
	}

	if len(toImport) == 0 {
		return 0
	}

	contacts := make([]protocol.ContactFrame, 0, len(toImport))
	addresses := make([]string, 0, len(toImport))
	for address := range toImport {
		addresses = append(addresses, address)
	}
	sort.Strings(addresses)
	for _, address := range addresses {
		contacts = append(contacts, toImport[address])
	}

	reply, err := d.rpc.LocalRequestFrame(protocol.Frame{
		Type:     "import_contacts",
		Contacts: contacts,
	})
	if err != nil {
		return 0
	}
	return reply.Count
}

// awaitingWire reports the one case that downgrades a badge: nothing has
// confirmed this row on the wire.
//
// Three shapes of row reach here, and the middle one is why this is not a
// plain negation:
//
//   - on_wire present — the row is governed by the bit, so believe it.
//   - on_wire absent, never_emitted present — written by the version that
//     had only one flag, which set that flag for exactly the messages this
//     node was HOLDING. Those are still unsent, and reporting them as sent
//     after an upgrade would show the user a message nothing ever carried
//     — the reported bug, reintroduced by the migration itself.
//   - neither — a row from before any of this. It says nothing about the
//     wire, so its persisted status stands; reading the silence as "not
//     sent" would re-badge a user's whole unreceipted history as queued.
func awaitingWire(metadata string) bool {
	if onWire, known := chatlog.OnWire(metadata); known {
		return !onWire
	}
	return chatlog.NeverEmitted(metadata)
}
