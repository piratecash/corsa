package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// MessageStoreAdapter satisfies node.MessageStore by forwarding writes to
// ChatlogGateway. It was split out of DesktopClient so the node→desktop
// persistence contract has a dedicated, single-purpose type.
//
// The adapter owns no state of its own; it composes an existing gateway
// with the local identity (needed for sender/recipient disambiguation in
// delivery-receipt updates).
type MessageStoreAdapter struct {
	history *DMCrypto
	chatlog *ChatlogGateway
	id      *identity.Identity

	// refusals reports whether an id has been deleted recently enough
	// that a re-delivery of it must not be stored again. Taken in the
	// constructor rather than set afterwards: the node holds this
	// adapter from the moment it is registered, so a guard installed
	// later is a contract the type cannot check and a window nothing
	// closes. nil means no deletion subsystem is wired (SDK consumers).
	//
	// The check belongs HERE, at the only door into the chatlog, and not
	// in the router that reads the events afterwards: the node stores
	// first and only then decides whether the message is news. A replay
	// of an envelope still sitting in some relay's buffer is not news —
	// its id is already in the backlog — so the node returns early and
	// the router never sees an event, while the row it just wrote is
	// back in the database. Refusing at the door is the only place that
	// covers every path that stores.
	refusals *wipeTombstoneSet

	// removals names the conversations being removed right now. Checked
	// here for the same reason refusals are: this is the only door into the
	// chatlog, and the node writes through it before the router learns
	// anything. A message stored during a removal survives it — the
	// deletion cannot see a row that is not there yet — and rebuilds the
	// conversation on the next start.
	removals *removalGate

	// events is where the UI is told that a message landing made reactions
	// visible.
	//
	// An atomic pointer and not a plain field: the composition root sets it
	// (DesktopClient.RegisterConversationControl) while the node's ingress
	// goroutines read it, and the ordering that puts the write first is a
	// comment in the root rather than something this type can check. Nil until
	// it is set, and a nil one costs only a redraw that waits for the next
	// conversation change.
	events atomic.Pointer[ebus.Bus]
}

// NewMessageStoreAdapter binds a ChatlogGateway to a MessageStore surface.
// The returned adapter is ready to be handed to node.Service.RegisterMessageStore.
func NewMessageStoreAdapter(chatlog *ChatlogGateway, id *identity.Identity, refusals *wipeTombstoneSet, removals *removalGate) *MessageStoreAdapter {
	return &MessageStoreAdapter{chatlog: chatlog, id: id, refusals: refusals, removals: removals}
}

// attachEventBus gives the adapter somewhere to announce that a stored message
// made reactions visible.
//
// Unexported and called from exactly one place — DesktopClient's single
// conversation-control wiring step — so this is not a Set* initialiser callers
// can forget or reorder: the bus is built by the composition root alongside the
// client, while the adapter is built inside it, and one wiring call is the
// smallest thing that can bridge that.
func (a *MessageStoreAdapter) attachEventBus(events *ebus.Bus) {
	if a == nil {
		return
	}
	a.events.Store(events)
}

// opContext is the context of the repository calls made for the
// DeliveryOutbox / DeliveryEmissionJournal / DeliveryFailureJournal /
// SeenAckJournal callbacks, which carry no context of their own: the node
// invokes them from registration and retry loops whose signatures have not
// been widened yet. node.MessageStore and its dm-v2 extensions are NOT among
// them — those take the caller's context through beginStoreCall.
//
// Background is safe for the shutdown contract regardless, because the
// composition root joins the node — Service.Run and then WaitBackground —
// BEFORE it closes the database, so these writes are finished rather than
// cancelled. The ordering is what protects them; cancellation would only make
// the same guarantee arrive sooner.
func (a *MessageStoreAdapter) opContext() context.Context {
	return context.Background()
}

// beginStoreCall is the door of every node.MessageStore call: a context that
// has already ended stops the call here, before anything is read or written,
// and a call that got past the door runs to completion under the returned
// context, which ignores the cancellation of the original.
//
// A cancellation in the middle of a call prevents nothing and can only lie
// about what happened. Every write behind this door is one autocommit
// statement or one transaction, and the SQLite driver replaces the result of a
// statement that has already committed with ctx.Err() when the cancellation
// lands while it runs — so "cancelled" would mean "deferred" to the node while
// the row is on disk: a send the client is told failed and retries as a
// duplicate, a receipt the node keeps retrying. Finishing is safe for the
// database's lifetime: the composition root joins the node before it closes
// the database.
func beginStoreCall(ctx context.Context) (context.Context, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return context.WithoutCancel(ctx), nil
}

// refusesDeletedID asks the refusal gate about the envelope, but only for
// the traffic the gate can possibly have an answer about.
//
// Every refusal names a CHAT ROW: they are written by a message delete, by
// a conversation wipe (both of which select `topic = 'dm'`) and by
// applyInboundDelete for an id we do not have — all DM. For any other
// topic the gate can only answer "not refused" or "cannot tell", and the
// second one is harmful: while the refusals are unreadable it would defer
// everything this node stores rather than the conversations the mechanism
// exists for.
//
// The deferral contract is the other half of the argument. "The sender
// keeps it and tries again" is a property of the DM delivery engine —
// sender-owned retry, awaitingDelivered, an attempt budget. A broadcast
// topic has none of it, so an unacknowledged frame there is not a retry,
// it is a loss: exactly the outcome the deferral exists to prevent.
//
// The topic arrives from the wire, so this is also what keeps a peer from
// making our reception depend on a table that has nothing to do with
// their messages.
//
// Bare "dm", not IsDMTopic: control DMs are never persisted (the node
// skips the store for them entirely), so they own no row a refusal could
// name.
func (a *MessageStoreAdapter) refusesDeletedID(envelope protocol.Envelope) (refused, known, exact bool) {
	if a == nil || a.refusals == nil || envelope.Topic != "dm" {
		return false, true, false
	}
	return a.refusals.RefusesRef(domain.MessageRef{Topic: envelope.Topic, ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient}, time.Now().UTC())
}

// admitWrite takes a lease on writing this envelope's conversation, held
// until the row is committed. It reports false when a removal of that
// conversation is running.
//
// A check would not do: between checking and appending, a whole removal can
// start and finish, and the row would land behind both of its history
// deletes — exactly the row the next startup rebuilds the deleted
// conversation from. The lease closes that gap from the other side: the
// removal waits for it.
func (a *MessageStoreAdapter) admitWrite(envelope protocol.Envelope) (func(), bool) {
	if a.removals == nil || envelope.Topic != "dm" || a.id == nil {
		return func() {}, true
	}
	self := a.id.Address
	peer := envelope.Sender
	if peer == self {
		peer = envelope.Recipient
	}
	return a.removals.admitWrite(domain.PeerIdentityFromWire(peer))
}

// sharedDeletePolicy is the deletion policy a direct message is STORED under,
// whatever the sender stamped on it.
//
// The flag decides who may have a message removed from this side, and the
// answer the product gives is "either participant" (any-delete). It has never
// been reachable from the interface, so `sender-delete` and the empty value are
// not choices anybody made — they are what an older build stamped. Migration
// 0007 rewrote the history that carried them; this is the same rule at the
// door, for the messages an un-updated peer is still sending today. Without it
// the old answer keeps arriving, and with it the refusal the user reads as
// "the peer refused to delete the message".
//
// `immutable` is a real decision and survives. `auto-delete-ttl` is an expiry
// contract rather than a deletion policy and is left alone. Anything outside a
// direct conversation has no second participant to grant this to.
func sharedDeletePolicy(topic string, flag protocol.MessageFlag) protocol.MessageFlag {
	if topic != "dm" {
		return flag
	}
	switch flag {
	case protocol.MessageFlagSenderDelete, "":
		return protocol.MessageFlagAnyDelete
	default:
		return flag
	}
}

// StoreMessage persists an inbound or outbound envelope and classifies the
// outcome so the node can decide whether it saw a new message or a
// duplicate. Matches the node.MessageStore contract.
//
// node.StoreModeOwnReplacement never inserts: it puts the sealed envelope
// into the pending row it was sealed for (replaceAwaitingKey).
func (a *MessageStoreAdapter) StoreMessage(ctx context.Context, envelope protocol.Envelope, mode node.StoreMode) node.StoreResult {
	if a == nil || a.chatlog == nil {
		return node.StoreFailed
	}
	ctx, err := beginStoreCall(ctx)
	if err != nil {
		// DEFERRED, not failed: nothing was written, and a failure would be
		// acknowledged to the sender while the message lives only in this
		// node's memory, which a shutdown is about to lose.
		log.Debug().Str("topic", envelope.Topic).Str("id", logID(string(envelope.ID))).Err(err).
			Msg("chatlog store deferred a message: its caller had already stopped")
		return node.StoreDeferred
	}
	// The lease is taken before anything else this function does and held
	// until the row is committed, so a removal either sees this write and
	// waits for it, or starts after it and sweeps the row it left.
	releaseWrite, admitted := a.admitWrite(envelope)
	if !admitted {
		// DEFERRED, not stored and not dropped: the sender keeps the
		// message and re-delivers it once the removal is over, at which
		// point it is simply a new message to a conversation that no
		// longer exists — and opens it again, as a message from any
		// stranger would. Storing it now would leave a row the deletion
		// has already looked past.
		// Gated: the line says a conversation of this user's is being erased
		// right now, and it is written on the arrival path of every message
		// that meets a wipe in progress.
		deletionLog().Debug().
			Str("id", logID(string(envelope.ID))).
			Msg("chatlog store deferred a message: its conversation is being removed")
		return node.StoreDeferred
	}
	defer releaseWrite()

	if a.history != nil && envelope.Topic == "dm" {
		if !a.prepareHistory(&envelope, mode) {
			return node.StoreDeferred
		}
	}
	switch mode {
	case node.StoreModeIncoming, node.StoreModeOwnOutgoing:
		return a.appendMessage(ctx, envelope, mode == node.StoreModeOwnOutgoing)
	case node.StoreModeOwnReplacement:
		return a.replaceAwaitingKey(ctx, envelope)
	default:
		log.Error().Str("id", logID(string(envelope.ID))).Str("mode", mode.String()).
			Msg("chatlog store deferred a message: the store mode is not one")
		return node.StoreDeferred
	}
}

// appendMessage inserts a new row. The caller holds the conversation's
// write lease.
func (a *MessageStoreAdapter) appendMessage(ctx context.Context, envelope protocol.Envelope, isOutgoing bool) node.StoreResult {
	refused, known, exact := a.refusesDeletedID(envelope)
	switch {
	case refused:
		// Legacy refusals are ID-only. Preserve anti-resurrection while the
		// finite refusal is active, but do not invent an exact identity or
		// authorize a delivered receipt for an unrelated colliding author.
		if exact {
			return node.StoreDuplicate
		}
		return node.StoreDeferred
	case !known:
		// The refusals could not be read, so whether this message was
		// deleted here is unknown — and storing it on a guess is how a
		// row the user destroyed comes back for good, since a later
		// reload of the refusals does not re-delete it.
		//
		// DEFERRED, not failed: the two differ in who keeps the message.
		// A failure leaves it in the node's runtime backlog and still
		// acknowledges it to the sender, so the sender stops retrying a
		// message that is on no disk anywhere — and a restart loses it.
		// Deferred keeps the message with the SENDER and answers when
		// the database can give an answer.
		log.Warn().
			Str("id", logID(string(envelope.ID))).
			Str("topic", envelope.Topic).
			Msg("chatlog store deferred a message: the refusals of deleted ids are unreadable")
		return node.StoreDeferred
	}

	status := chatlog.StatusDelivered
	if isOutgoing {
		status = chatlog.StatusSent
	}
	entry := chatlog.Entry{
		ID:             string(envelope.ID),
		Sender:         envelope.Sender,
		Recipient:      envelope.Recipient,
		Body:           string(envelope.Payload),
		CreatedAt:      envelope.CreatedAt.Format(time.RFC3339Nano),
		Flag:           string(sharedDeletePolicy(envelope.Topic, envelope.Flag)),
		DeliveryStatus: status,
		TTLSeconds:     envelope.TTLSeconds,
	}
	if isOutgoing {
		// An outgoing row is born NEVER EMITTED, in the same write that
		// creates it. Nothing has been handed to a writer at this point —
		// the node registers the delivery and only then starts the sends —
		// and the claim is withdrawn (ClearNeverEmitted) before any frame
		// goes out. It is never put back: the bit is monotone, and the
		// question the sender's badge asks is answered by the SEPARATE
		// on_wire stamp instead. See chatlog/emission.go.
		//
		// Writing it here rather than afterwards is what makes the durable
		// state true at every instant: a crash between the row and the
		// first attempt used to leave a message that never left the
		// machine claiming otherwise. It costs no extra write, because it
		// rides the insert the row needs anyway.
		entry.Metadata = chatlog.NeverEmittedMetadata
	}
	if envelope.Topic == "dm" {
		metadata, err := chatlog.AppendReceiptSignatureMetadata(entry.Metadata, storedReceiptSignature(envelope))
		if err != nil {
			// A policy the row cannot represent would come back weaker
			// after a restart; keeping the message with the sender is the
			// answer that loses nothing.
			log.Error().Err(err).Str("id", logID(string(envelope.ID))).Msg("chatlog store deferred a message: its receipt policy cannot be stored")
			return node.StoreDeferred
		}
		entry.Metadata = metadata
	}
	inserted, err := a.chatlog.AppendReportNew(ctx, envelope.Topic, domain.PeerIdentityFromWire(a.id.Address), entry)
	if err != nil {
		log.Error().Str("topic", envelope.Topic).Str("id", string(envelope.ID)).Err(err).Msg("chatlog append failed")
		if errors.Is(err, chatlog.ErrInvalidEntry) {
			// A rejected new row is neither a durable duplicate nor a
			// transient outage eligible for the runtime fallback. Do not
			// confirm delivery of an entry the store refuses to represent.
			return node.StoreDeferred
		}
		return node.StoreFailed
	}
	if !inserted && !isOutgoing && a.history != nil && envelope.Topic == "dm" && !a.sameIncomingHistory(ctx, entry, envelope.LocalAuthorKey) {
		return node.StoreDeferred
	}
	// Released on a duplicate too, and that is not belt-and-braces. The message
	// EXISTS in both cases, which is the only thing a held reaction is waiting
	// for; a re-delivery is in fact the common way to reach this line, because
	// the reaction and the message travel by different paths and a peer that
	// resends the message has usually resent the reaction with it. Releasing
	// only on the first insert left those facts pending until the sweep.
	a.releaseReactionsWaitingFor(ctx, domain.MessageID(envelope.ID), conversationPeer(a.id.Address, envelope))
	if !inserted {
		return node.StoreDuplicate
	}
	return node.StoreInserted
}

// replaceAwaitingKey puts the sealed envelope of this identity's pending
// message into the row that waited for it (chatlog.ReplaceAwaitingKey). The
// caller holds the conversation's write lease.
//
// The deleted-id refusals are not consulted: the pending row itself is the
// proof the message was not deleted, and without it nothing is written.
// Only this identity's own dm-v1 envelope handed in locally qualifies; any
// other envelope in this mode is a caller's mistake, deferred untouched
// rather than guessed into an insert.
func (a *MessageStoreAdapter) replaceAwaitingKey(ctx context.Context, envelope protocol.Envelope) node.StoreResult {
	store := a.chatlog.Store()
	if store == nil || a.id == nil {
		return node.StoreFailed
	}
	if !a.isOwnReplacementEnvelope(envelope) {
		log.Error().Str("id", logID(string(envelope.ID))).Str("topic", envelope.Topic).
			Msg("chatlog store deferred a replacement: it is not this identity's own pending message")
		return node.StoreDeferred
	}
	ref := domain.MessageRef{Topic: envelope.Topic, ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient}
	outcome, err := store.ReplaceAwaitingKey(ctx, ref, string(envelope.Payload), storedReceiptSignature(envelope))
	if err != nil {
		log.Error().Str("id", logID(ref.ID)).Err(err).Msg("chatlog replacement of a pending message failed")
		return node.StoreFailed
	}
	if outcome == chatlog.AwaitingKeyRowGone {
		log.Info().Str("id", logID(ref.ID)).Msg("chatlog replacement discarded: the pending message is gone")
		return node.StoreDiscarded
	}
	return node.StoreInserted
}

// isOwnReplacementEnvelope reports whether envelope can replace a pending
// row: a data DM this identity authored to a contact, handed in locally (no
// ingress peer), in the dm-v1 form a pending message is sealed into.
func (a *MessageStoreAdapter) isOwnReplacementEnvelope(envelope protocol.Envelope) bool {
	self := a.id.Address
	refusals := []bool{
		envelope.Topic != "dm",
		envelope.Sender != self,
		envelope.Recipient == "" || envelope.Recipient == self,
		envelope.Via != "",
		directmsg.HasV2EnvelopePrefix(envelope.Payload),
	}
	for _, refused := range refusals {
		if refused {
			return false
		}
	}
	return true
}

// releaseReactionsWaitingFor makes visible any reaction that arrived before the
// message it is about.
//
// It runs HERE because this is the moment the wait was for, and only on a row
// that was really inserted: a duplicate changes nothing, and a message that was
// refused or deferred is one whose reactions must keep waiting.
//
// A failure is logged and not propagated. The message itself is stored, which
// is the answer this function's caller returns; refusing the message because
// its reactions could not be un-hidden would trade a row the user can read for
// a chip they cannot see.
func (a *MessageStoreAdapter) releaseReactionsWaitingFor(ctx context.Context, id domain.MessageID, peer domain.PeerIdentity) {
	store := a.chatlog.Store()
	if store == nil || peer.IsZero() {
		// No conversation to release WITHIN. Message ids are chosen by their
		// sender, so releasing by id alone would make a stranger's held facts
		// visible the moment an unrelated message with the same id landed.
		return
	}
	// time.Now directly, and it stays that way: this stamp lands in
	// `updated_at`, which nothing compares — the sweep measures `first_seen_at`,
	// which this statement does not touch. It is a record of when the release
	// happened, not an input to any decision, so it is the infrastructural use
	// CLAUDE.md's rule on time permits. An injected clock here was tried and
	// removed: nothing ever set it.
	released, err := store.ReleaseHeldReactions(
		ctx, domain.ReactionScopeForPeer(peer), id, time.Now().UTC())
	if err != nil {
		log.Warn().Err(err).Str("id", string(id)).Msg("held reactions could not be released")
		return
	}
	if released == 0 {
		return
	}
	log.Debug().Str("id", string(id)).Int("reactions", released).
		Msg("reactions that arrived before their message are now visible")
	// Told, not merely written: the chips are drawn from a per-conversation
	// cache the UI loads once, so a release nobody announces is a reaction the
	// user does not see until they leave the chat and come back — which is the
	// exact scenario holding the fact existed for.
	if events := a.events.Load(); events != nil {
		events.Publish(ebus.TopicReactionsChanged, peer)
	}
}

// conversationPeer is the other party to an envelope, relative to this node.
// Zero when the envelope names neither side as us, which is what a broadcast
// topic looks like — and a conversation nobody can name is one no reader is
// waiting on.
func conversationPeer(self string, envelope protocol.Envelope) domain.PeerIdentity {
	switch self {
	case envelope.Sender:
		return domain.PeerIdentityFromWire(envelope.Recipient)
	case envelope.Recipient:
		return domain.PeerIdentityFromWire(envelope.Sender)
	default:
		return domain.PeerIdentity{}
	}
}

// storedReceiptSignature is the policy a new dm row records. A dm-v2 body
// is strict by its format; a dm-v1 envelope carries the policy its
// admission decided. A dm-v1 envelope without one, or with a value that is
// not a policy, is returned as it is and refused by the metadata writer:
// recording it as unsigned would let a lost answer weaken the message.
func storedReceiptSignature(envelope protocol.Envelope) domain.ReceiptSignaturePolicy {
	if directmsg.HasV2EnvelopePrefix(envelope.Payload) {
		return domain.ReceiptSignatureStrict
	}
	return envelope.ReceiptSignature
}

func (a *MessageStoreAdapter) LayeredReceiptBody(ctx context.Context, ref domain.MessageRef) (string, error) {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return "", errors.New("receipt body store unavailable")
	}
	ctx, err := beginStoreCall(ctx)
	if err != nil {
		return "", err
	}
	return a.chatlog.Store().LayeredReceiptBody(ctx, ref)
}

// ReceiptSignaturePolicy exposes the exact persisted message policy to Node.
func (a *MessageStoreAdapter) ReceiptSignaturePolicy(ctx context.Context, ref domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return 0, errors.New("receipt policy store unavailable")
	}
	ctx, err := beginStoreCall(ctx)
	if err != nil {
		return 0, err
	}
	if a.history != nil {
		body, err := a.chatlog.Store().LayeredReceiptBody(ctx, ref)
		if err == nil && directmsg.IsLocalHistory(body) {
			h, err := directmsg.OpenLocalHistory(a.id, ref, body)
			if err != nil {
				return 0, err
			}
			return h.ReceiptPolicy, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
	}
	return a.chatlog.Store().ReceiptSignaturePolicy(ctx, ref)
}

// UpdateDeliveryStatus applies a delivery receipt to the persisted record.
// The receipt sender is the message recipient (confirming delivery/seen),
// and the receipt recipient is the message sender (being notified). The
// chatlog peer is the other party relative to the local identity.
func (a *MessageStoreAdapter) UpdateDeliveryStatus(ctx context.Context, receipt protocol.DeliveryReceipt) bool {
	if a == nil || a.chatlog == nil || a.id == nil || a.chatlog.Store() == nil {
		return false
	}
	var chatlogPeer domain.PeerIdentity
	if receipt.Sender == a.id.Address {
		chatlogPeer = domain.PeerIdentityFromWire(receipt.Recipient)
	} else if receipt.Recipient == a.id.Address {
		chatlogPeer = domain.PeerIdentityFromWire(receipt.Sender)
	}
	if chatlogPeer.IsZero() {
		return true // not our message, nothing to update
	}
	ctx, err := beginStoreCall(ctx)
	if err != nil {
		// Not recorded, so the node keeps the receipt's retry; nothing was
		// written. Debug: this is a node stopping, not a store failing.
		log.Debug().Str("message_id", string(receipt.MessageID)).Err(err).Msg("receipt status not recorded: its caller had already stopped")
		return false
	}
	// The result is the answer, not just the error. No row matched means
	// this receipt is not about a message in that conversation — an id
	// from another thread, or a peer confirming someone else's message —
	// and reporting it as recorded would let the caller stop the retry for
	// a message its real recipient has said nothing about.
	// A receipt confirms delivery or reading and nothing else. The other
	// statuses are this node's own verdicts about its message; one written
	// into a receipt by a peer is refused here, before the "already past it"
	// answer below could report it as recorded and end the retry.
	if !protocol.ReceiptStatusConfirmsDelivery(receipt.Status) {
		log.Warn().Str("message_id", string(receipt.MessageID)).Str("from", receipt.Sender).Str("status", receipt.Status).
			Msg("receipt ignored: it confirms neither delivery nor reading")
		return false
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(receipt.MessageID), Sender: receipt.Recipient, Recipient: receipt.Sender}
	updated, err := a.chatlog.Store().UpdateStatusRef(ctx, ref, domain.DeliveryStatus(receipt.Status))
	if err != nil {
		log.Error().Str("message_id", string(receipt.MessageID)).Str("status", receipt.Status).Err(err).Msg("chatlog update status failed")
		return false
	}
	if !updated && receipt.Signature != "" && receipt.Recipient == a.id.Address {
		// A signed receipt is the one way out of no_signed_receipt, a status
		// the ordinary update cannot leave. The node verified the signature
		// before handing the receipt over.
		updated, err = a.applyLateSignedReceipt(ctx, ref, domain.DeliveryStatus(receipt.Status))
		if err != nil {
			log.Error().Str("message_id", string(receipt.MessageID)).Str("status", receipt.Status).Err(err).
				Msg("late signed receipt not recorded")
			return false
		}
	}
	if !updated {
		// Either the row is already at or past this status — an ordinary
		// duplicate, and nothing is owed — or there is no such row in that
		// conversation at all. The two are told apart by the id: ours or
		// not.
		if !a.knowsOutgoingMessage(ctx, receipt) {
			log.Warn().Str("message_id", string(receipt.MessageID)).Str("from", receipt.Sender).
				Msg("receipt ignored: no message with that id in that conversation")
			return false
		}
	}
	if updated {
		a.archiveSettled(ctx, ref)
	}
	return true
}

// applyLateSignedReceipt moves an own message settled no_signed_receipt to
// delivered and, for a seen receipt, on to seen. Reports false when the row
// is not settled so.
//
// The two writes are separate. If the second fails, the row stays delivered
// and the error makes the node keep the receipt; the recipient's next copy
// then finds a delivered row and the ordinary update takes it to seen.
func (a *MessageStoreAdapter) applyLateSignedReceipt(ctx context.Context, ref domain.MessageRef, status domain.DeliveryStatus) (bool, error) {
	store := a.chatlog.Store()
	restored, err := store.RestoreDeliveredFromNoSignedReceipt(ctx, ref)
	if err != nil || !restored {
		return false, err
	}
	if status != domain.DeliveryStatusSeen {
		return true, nil
	}
	if _, err := store.UpdateStatusRef(ctx, ref, status); err != nil {
		return false, err
	}
	return true, nil
}

// RecordUnsignedDelivered implements node.MessageStore: it counts one
// refused unsigned delivered receipt in the row (chatlog.
// RecordUnsignedDelivered) and, at the limit, settles the row
// undeliverable(no_signed_receipt) — the status change belongs to the
// store, the stop of the delivery to the node.
//
// The count and the settlement are two writes. If the second fails the
// count stands, the error goes back to the node, and the next unsigned
// receipt finds the limit reached again and settles the row then.
func (a *MessageStoreAdapter) RecordUnsignedDelivered(ctx context.Context, ref domain.MessageRef, at time.Time) (node.UnsignedDeliveredVerdict, error) {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return 0, errors.New("unsigned receipt store unavailable")
	}
	ctx, err := beginStoreCall(ctx)
	if err != nil {
		return 0, err
	}
	store := a.chatlog.Store()
	outcome, err := store.RecordUnsignedDelivered(ctx, ref, at)
	if err != nil {
		return 0, err
	}
	verdicts := map[chatlog.UnsignedDeliveredOutcome]node.UnsignedDeliveredVerdict{
		chatlog.UnsignedDeliveredNotApplicable: node.UnsignedDeliveredNotApplicable,
		chatlog.UnsignedDeliveredNotCounted:    node.UnsignedDeliveredNotCounted,
		chatlog.UnsignedDeliveredCounted:       node.UnsignedDeliveredCounted,
	}
	if verdict, ok := verdicts[outcome]; ok {
		return verdict, nil
	}
	if outcome != chatlog.UnsignedDeliveredLimitReached {
		return 0, fmt.Errorf("unsigned receipt count of %s: unknown outcome %s", logID(ref.ID), outcome)
	}
	settled, err := store.MarkUndeliverable(ctx, ref, domain.DeliveryStatusSent, domain.UndeliverableNoSignedReceipt)
	if err != nil {
		return 0, err
	}
	if !settled {
		// Another writer moved the row on between the two statements: a
		// signed receipt confirmed it, or it was deleted. Nothing to stop.
		return node.UnsignedDeliveredNotApplicable, nil
	}
	a.archiveSettled(ctx, ref)
	return node.UnsignedDeliveredSettled, nil
}

// knowsOutgoingMessage reports whether the chatlog holds the message this
// receipt names in the conversation it claims to be about.
func (a *MessageStoreAdapter) knowsOutgoingMessage(ctx context.Context, receipt protocol.DeliveryReceipt) bool {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil || a.id == nil || (receipt.Recipient != a.id.Address && receipt.Sender != a.id.Address) {
		return false
	}
	_, found, err := a.chatlog.Store().EntryByRef(ctx, domain.MessageRef{Topic: "dm", ID: string(receipt.MessageID), Sender: receipt.Recipient, Recipient: receipt.Sender})
	return err == nil && found
}

// SentMessageIDs implements node.DeliveryOutbox: the newest ids of DMs
// this node authored, so the solicited-receipt gate survives a restart.
//
// Bounded by COUNT, not by age. A receipt does not expire — the recipient
// may open a months-old conversation for the first time — so an age cutoff
// here would be a correctness limit dressed up as a read bound, rejecting
// a genuine `seen` as unsolicited. The count is the caller's LRU capacity,
// which is the real limit on what can be remembered anyway.
func (a *MessageStoreAdapter) SentMessageIDs(limit int) ([]protocol.MessageID, error) {
	if a == nil || a.chatlog == nil {
		return nil, nil
	}
	ids, err := a.chatlog.SentMessageIDs(a.opContext(), limit)
	if err != nil {
		return nil, err
	}
	sent := make([]protocol.MessageID, 0, len(ids))
	for _, id := range ids {
		sent = append(sent, protocol.MessageID(id))
	}
	return sent, nil
}

// reseededReceiptSignature is the stored policy of an outbox row. Metadata
// that does not parse has lost the policy, and a lost policy is returned as
// no policy at all — never as unsigned, which would be an answer nobody
// gave. The node then takes the envelope's own answer when it reseeds the
// row, and refuses unsigned receipts when the envelope gives none.
func reseededReceiptSignature(entry chatlog.Entry) domain.ReceiptSignaturePolicy {
	policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(entry.Metadata)
	if err != nil {
		log.Warn().Err(err).Str("id", logID(entry.ID)).Msg("undelivered outgoing entry has unreadable receipt policy metadata; reseeded without a policy")
		return domain.ReceiptSignatureUnset
	}
	return policy
}

// UndeliveredOutgoing implements node.DeliveryOutbox: it returns the sealed
// envelopes of locally-sent DMs whose delivery status is still "sent", so
// the node can reseed its end-to-end retry scheduler after a restart.
func (a *MessageStoreAdapter) UndeliveredOutgoing() ([]node.OutboxEntry, error) {
	if a == nil || a.chatlog == nil {
		return nil, nil
	}
	entries, err := a.chatlog.UndeliveredOutgoing(a.opContext(), time.Time{}, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	rows := make([]node.OutboxEntry, 0, len(entries))
	for _, entry := range entries {
		if directmsg.IsLocalHistory(entry.Body) || (a.history != nil && !a.currentOutbox(entry)) {
			continue
		}
		createdAt, err := time.Parse(time.RFC3339Nano, entry.CreatedAt)
		if err != nil {
			if createdAt, err = time.Parse(time.RFC3339, entry.CreatedAt); err != nil {
				log.Warn().Str("id", entry.ID).Str("created_at", entry.CreatedAt).Msg("undelivered outgoing entry has unparseable created_at — skipped")
				continue
			}
		}
		rows = append(rows, node.OutboxEntry{
			Envelope: protocol.Envelope{
				ID:               protocol.MessageID(entry.ID),
				Topic:            "dm",
				Sender:           entry.Sender,
				Recipient:        entry.Recipient,
				Flag:             protocol.MessageFlag(entry.Flag),
				TTLSeconds:       entry.TTLSeconds,
				Payload:          []byte(entry.Body),
				CreatedAt:        createdAt.UTC(),
				ReceiptSignature: reseededReceiptSignature(entry),
			},
			// The row carries the claim only while nothing has been
			// handed to a writer; everything else — including every row
			// written before the bit existed — reads as emitted, which
			// is the safe answer for its reader (the deletion).
			Emitted: !chatlog.NeverEmitted(entry.Metadata),
			// The OTHER bit, read separately because its reader is the
			// sender's badge and its safe answer points the other way.
			//
			// awaitingWire, not a plain negation: the answer is a
			// TRI-STATE. A row with the stamp is believed. A row from the
			// PREVIOUS release — never_emitted, no on_wire — was one this
			// node was holding, so it reopens as queued and is re-sent
			// once, which the recipient dedupes silently. A row from
			// before either bit says nothing about the wire and keeps its
			// persisted status, so an upgrade does not re-badge a whole
			// unreceipted history. See chatlog/emission.go.
			OnWire: !awaitingWire(entry.Metadata),
		})
	}
	return rows, nil
}

// MarkOnWire implements node.DeliveryEmissionJournal.
func (a *MessageStoreAdapter) MarkOnWire(ids []protocol.MessageID) error {
	return a.writeEmissionMarks(ids, a.chatlog.MarkOnWire)
}

// ClearNeverEmitted implements node.DeliveryEmissionJournal.
func (a *MessageStoreAdapter) ClearNeverEmitted(ids []protocol.MessageID) error {
	return a.writeEmissionMarks(ids, a.chatlog.ClearNeverEmitted)
}

func (a *MessageStoreAdapter) writeEmissionMarks(ids []protocol.MessageID, write func(context.Context, []domain.MessageID) error) error {
	if a == nil || a.chatlog == nil || len(ids) == 0 {
		return nil
	}
	converted := make([]domain.MessageID, 0, len(ids))
	for _, id := range ids {
		converted = append(converted, domain.MessageID(id))
	}
	return write(a.opContext(), converted)
}

// Undelivered outgoing DMs are reseeded with NO horizon: the scan reaches
// as far back as the chatlog holds. A message ends when the recipient
// confirms it, when its author withdraws it, or when its own TTL expires,
// and a restart is none of those — so a horizon here would be the node
// giving up on a message silently, just for having been closed and
// reopened. See the age comment in node/delivery_retry.go.
//
// The reason a horizon once existed was the months-long zombie-DM storm:
// a restart used to re-inject ancient undelivered DMs into the mesh by
// blind-gossiping them at a recipient nobody could reach. The reachability
// gate is what actually fixed that — a reseeded message now emits nothing
// at all until its recipient is genuinely reachable, at which point
// sending it is the correct thing to do rather than the storm.
//
// The remaining cost is a bounded one: the scan reads the rows still in
// "sent", which is the set the user themselves can see as undelivered.

// seenReseedHorizon still bounds the OTHER half of the reseed — the
// unconfirmed seen receipts. Those keep their attempt cap (a receipt is
// re-triggered by the far side, so an abandoned one repairs itself on the
// next arrival), and a week comfortably outlives it.
const seenReseedHorizon = 7 * 24 * time.Hour

// UnconfirmedSeen implements node.SeenAckJournal: the seen receipts this
// identity sent that the original senders have not confirmed with seen_ack.
func (a *MessageStoreAdapter) UnconfirmedSeen() ([]protocol.DeliveryReceipt, error) {
	if a == nil || a.chatlog == nil {
		return nil, nil
	}
	entries, err := a.chatlog.UnconfirmedSeen(a.opContext(), time.Now().UTC().Add(-seenReseedHorizon))
	if err != nil {
		return nil, err
	}
	receipts := make([]protocol.DeliveryReceipt, 0, len(entries))
	for _, entry := range entries {
		receipts = append(receipts, protocol.DeliveryReceipt{
			MessageID:   protocol.MessageID(entry.ID),
			Sender:      a.id.Address,
			Recipient:   entry.Sender,
			Status:      protocol.ReceiptStatusSeen,
			DeliveredAt: time.Now().UTC(),
		})
	}
	return receipts, nil
}

// MarkDeliveryFailed implements node.DeliveryFailureJournal.
func (a *MessageStoreAdapter) MarkDeliveryFailed(id protocol.MessageID) error {
	if a == nil || a.chatlog == nil {
		return nil
	}
	return a.chatlog.MarkDeliveryFailed(a.opContext(), string(id))
}

// MarkSeenConfirmed implements node.SeenAckJournal.
func (a *MessageStoreAdapter) MarkSeenConfirmed(id protocol.MessageID) error {
	if a == nil || a.chatlog == nil {
		return nil
	}
	return a.chatlog.MarkSeenConfirmed(a.opContext(), string(id))
}

// Exact journal methods preserve the original message's two endpoints.
func (a *MessageStoreAdapter) MarkDeliveryFailedRef(ref domain.MessageRef) error {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return nil
	}
	return a.chatlog.Store().MarkDeliveryFailedRef(a.opContext(), ref)
}
func (a *MessageStoreAdapter) MarkSeenConfirmedRef(ref domain.MessageRef) error {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return errors.New("seen confirmation store unavailable")
	}
	return a.chatlog.Store().MarkSeenConfirmedRef(a.opContext(), ref)
}

func (a *MessageStoreAdapter) MarkOnWireRefs(refs []domain.MessageRef) error {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return nil
	}
	return a.chatlog.Store().MarkOnWireRefs(a.opContext(), refs)
}
func (a *MessageStoreAdapter) ClearNeverEmittedRefs(refs []domain.MessageRef) error {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil {
		return nil
	}
	return a.chatlog.Store().ClearNeverEmittedRefs(a.opContext(), refs)
}

func (a *MessageStoreAdapter) SentMessageRefs(limit int) ([]domain.MessageRef, error) {
	if a == nil || a.chatlog == nil || a.chatlog.Store() == nil || a.id == nil {
		return nil, nil
	}
	return a.chatlog.Store().SentMessageRefs(a.opContext(), domain.PeerIdentityFromWire(a.id.Address), limit)
}
