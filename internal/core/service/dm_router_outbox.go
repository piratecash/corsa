package service

import (
	"context"
	"errors"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_router_outbox.go is the router's half of the queue of messages held
// for their recipients' layer keys: what one drain of a recipient's queue
// does, the conversation barriers it passes, and the events that wake a
// queue. When a queue is drained is the scheduler's (dm_outbox.go).

// pendingHeadStep is what became of the head of a recipient's queue.
type pendingHeadStep uint8

const (
	// pendingHeadLeft — sent, discarded as deleted, or settled: the next
	// message is the head now.
	pendingHeadLeft pendingHeadStep = iota + 1
	// pendingHeadWaits — the head still waits for the key; so does
	// everything behind it.
	pendingHeadWaits
	// pendingHeadFault — a fault of the store or the node; the head is left
	// as it is and the drain stops.
	pendingHeadFault
)

// reconcileHeldAnnounces settles the mappings of file announces held
// before the restart against their messages. It runs with every pass of the
// queue over the store, the first one included, so a file manager that
// comes up after the router is reconciled on the next pass; a mapping kept
// is listed again, and costs one read per pass.
func (r *DMRouter) reconcileHeldAnnounces(ctx context.Context) {
	if r.fileBridge == nil {
		return
	}
	r.fileBridge.ReconcileRestoredAnnounces(ctx, r.client.chatlog.Store())
}

// newRouterOutbox is the scheduler of the router's queues. Its drains run
// on the router's operation context, not the loop's: a drain that has
// started writes and sends through the node like any send, and the loop's
// earlier cancellation at shutdown must not cut one in half.
func (r *DMRouter) newRouterOutbox() (*dmOutbox, error) {
	return newDMOutbox(dmOutboxOpts{
		Clock: r.now,
		Drain: func(_ context.Context, request outboxDrainRequest) outboxDrainResult {
			return r.drainPendingTo(r.opContext(), request)
		},
		PendingRecipients: r.pendingRecipients,
		Bell:              r.client.pendingQueues,
	})
}

// pendingRecipients lists the recipients with messages waiting for a key,
// after the held file announces restored at startup are reconciled with
// their messages.
func (r *DMRouter) pendingRecipients(ctx context.Context) ([]domain.PeerIdentity, error) {
	store := r.client.chatlog.Store()
	if store == nil {
		return nil, nil
	}
	r.reconcileHeldAnnounces(ctx)
	rows, err := store.AwaitingKeyOutgoing(ctx)
	if err != nil {
		return nil, err
	}
	seen := make(map[domain.PeerIdentity]struct{}, len(rows))
	var peers []domain.PeerIdentity
	for _, row := range rows {
		peer := domain.PeerIdentityFromWire(row.Recipient)
		if _, dup := seen[peer]; dup {
			continue
		}
		seen[peer] = struct{}{}
		peers = append(peers, peer)
	}
	return peers, nil
}

// drainPendingTo drains one recipient's queue, head first, as far as it
// goes. It passes the same barriers as a send: it holds the conversation's
// send slot — a removal of the conversation waits for it or refuses it —
// and it compares the conversation's stamp before every message, so a
// conversation wiped meanwhile ends the drain instead of having its rows
// replaced. The resolution it may wait for runs outside that slot, as a
// send's does.
func (r *DMRouter) drainPendingTo(ctx context.Context, request outboxDrainRequest) outboxDrainResult {
	if r.client.UserBlocks().Contains(request.peer) {
		// SetUserBlocked rings the queue again when the block is lifted.
		return outboxDrained
	}
	store := r.client.chatlog.Store()
	if store == nil {
		return outboxInterrupted
	}
	if !r.beginSendOp() {
		return outboxInterrupted
	}
	defer r.endSendOp()
	if !r.convDeleteRetry.acquireSendIfNoPending(request.peer) {
		return outboxInterrupted
	}
	slot := sendSlot{router: r, peer: request.peer, held: true}
	defer slot.release()
	stamp := r.peerStampOf(request.peer)

	queue, err := store.AwaitingKeyOutgoingTo(ctx, request.peer)
	if err != nil {
		log.Warn().Err(err).Str("peer", logID(request.peer.String())).Msg("dm_outbox_queue_unreadable")
		return outboxInterrupted
	}
	// Peer and route notifications also wake empty queues. Do not spend
	// the shared lookup budget unless a message actually needs a key.
	if len(queue) == 0 {
		return outboxDrained
	}
	answer := layerLookupNotRun
	if !request.dmRefused && !r.client.dm.headChosenWithoutLayer(queue[0]) {
		if answer, err = r.awaitLayerKeyOutsideBarrier(&slot, stamp); err != nil {
			return outboxInterrupted
		}
		// Rows can change while the send barrier is released.
		queue, err = store.AwaitingKeyOutgoingTo(ctx, request.peer)
		if err != nil {
			log.Warn().Err(err).Str("peer", logID(request.peer.String())).Msg("dm_outbox_queue_unreadable")
			return outboxInterrupted
		}
	}
	for _, row := range queue {
		r.mu.RLock()
		current := r.stampIsCurrentLocked(request.peer, stamp)
		r.mu.RUnlock()
		if !current {
			return outboxInterrupted
		}
		switch r.moveQueueHead(ctx, store, request, row) {
		case pendingHeadWaits:
			if answer == layerLookupNodeBusy {
				return outboxNodeBusy
			}
			return outboxWaitingForKey
		case pendingHeadFault:
			return outboxInterrupted
		}
	}
	return outboxDrained
}

// headChosenWithoutLayer reports whether the author chose to send the head
// of the queue without the layer, so the drain need not wait for a key.
func (d *DMCrypto) headChosenWithoutLayer(head chatlog.Entry) bool {
	chosen, err := chatlog.SendWithoutLayerFromMetadata(head.Metadata)
	return err == nil && chosen && d.pendingAllowsClassic(head)
}

// moveQueueHead tries to take the head of the queue out of it: settled when
// the recipient refused direct messages, the row does not open or the file
// it announces is gone, sent when the gate can seal it now, discarded when
// it was deleted meanwhile.
func (r *DMRouter) moveQueueHead(ctx context.Context, store *chatlog.Store, request outboxDrainRequest, row chatlog.Entry) pendingHeadStep {
	ref := domain.MessageRef{Topic: "dm", ID: row.ID, Sender: row.Sender, Recipient: row.Recipient}
	if request.dmRefused {
		return r.settlePendingHead(ctx, store, ref, domain.UndeliverableRecipientRefusedDM)
	}
	replacement, err := r.client.dm.replacePendingDM(ctx, row, r.admitPendingHead)
	switch {
	case errors.Is(err, ErrLayerKeyPending), errors.Is(err, ErrRecipientKeysUnknown):
		return pendingHeadWaits
	case err != nil:
		log.Warn().Err(err).Str("message_id", logID(ref.ID)).Msg("dm_outbox_head_not_sent")
		return pendingHeadFault
	}
	switch replacement.step {
	case pendingReplacementUnopenable:
		return r.settlePendingHead(ctx, store, ref, domain.UndeliverablePendingOpenFailed)
	case pendingReplacementRefused:
		return r.settlePendingHead(ctx, store, ref, replacement.verdict)
	case pendingReplacementDiscarded:
		log.Info().Str("message_id", logID(ref.ID)).Msg("dm_outbox_head_deleted_while_waiting")
		return pendingHeadLeft
	}
	if replacement.echo.Command == domain.DMCommandFileAnnounce && r.fileBridge != nil {
		r.fileBridge.HeldAnnounceLeft(ref)
	}
	if r.cache.ReplacePendingRef(ref, *replacement.echo) {
		r.notify(UIEventMessagesUpdated)
	}
	r.notify(UIEventSidebarUpdated)
	return pendingHeadLeft
}

// admitPendingHead refuses a held file announce whose file can no longer be
// served — its mapping or its blob is gone — so the recipient is never
// handed a file card nobody answers. Every other message is admitted.
func (r *DMRouter) admitPendingHead(row pendingRow) domain.Optional[domain.UndeliverableReason] {
	if row.text.Command != domain.DMCommandFileAnnounce {
		return domain.None[domain.UndeliverableReason]()
	}
	if r.fileBridge != nil && r.fileBridge.HeldAnnounceReady(row.ref) {
		return domain.None[domain.UndeliverableReason]()
	}
	log.Warn().Str("message_id", logID(row.ref.ID)).Msg("dm_outbox_held_announce_file_missing")
	return domain.Some(domain.UndeliverableFileMissing)
}

// settlePendingHead settles a pending message undeliverable for reason and
// announces it once the row has changed. A settled file announce takes its
// held mapping with it; a message that announced no file has none.
func (r *DMRouter) settlePendingHead(ctx context.Context, store *chatlog.Store, ref domain.MessageRef, reason domain.UndeliverableReason) pendingHeadStep {
	changed, err := store.MarkUndeliverable(ctx, ref, domain.DeliveryStatusAwaitingKey, reason)
	if err != nil {
		log.Warn().Err(err).Str("message_id", logID(ref.ID)).Str("reason", reason.String()).Msg("dm_outbox_head_not_settled")
		return pendingHeadFault
	}
	if !changed {
		// Deleted, or replaced by a drain that is not this one: either way
		// it is no longer the head of this queue.
		return pendingHeadLeft
	}
	if r.fileBridge != nil {
		r.fileBridge.HeldAnnounceSettled(ref)
	}
	log.Info().Str("message_id", logID(ref.ID)).Str("reason", reason.String()).Msg("dm_outbox_head_settled")
	r.showUndeliverable(ebus.MessageUndeliverable{Ref: ref, Reason: reason})
	ebus.PublishMessageUndeliverable(r.eventBus, ebus.MessageUndeliverable{Ref: ref, Reason: reason})
	return pendingHeadLeft
}

// showUndeliverable puts a terminal verdict on the bubble. It is idempotent:
// the same verdict arrives both from this router and from the node through
// the bus.
func (r *DMRouter) showUndeliverable(event ebus.MessageUndeliverable) {
	if r.cache.SettleUndeliverableRef(event.Ref, event.Reason) {
		r.notify(UIEventMessagesUpdated)
	}
}

// noteRecipientResolution passes the authoritative answer about a
// recipient's direct messages to its queue.
func (r *DMRouter) noteRecipientResolution(state ebus.IdentityResolutionState) {
	if state.Authority != domain.IdentityAuthorityAuthoritative {
		return
	}
	switch state.DMAvailable {
	case domain.DMAvailabilityNo:
		r.outbox.noteDMAvailability(state.Target, true)
	case domain.DMAvailabilityYes:
		r.outbox.noteDMAvailability(state.Target, false)
		// A lookup started by opening the chat can finish after the
		// send's own key request failed. Retry held rows on that proof.
		if state.Usable && state.Lifecycle == domain.IdentityResolutionSucceeded {
			r.noteRecipientNews(state.Target)
		}
	}
}

// routeChangesThatWake are the routing changes after which a recipient may
// be reachable: a route appeared, or the table as a whole was refreshed.
// A route that went away wakes nobody.
var routeChangesThatWake = map[domain.RouteChangeReason]bool{
	domain.RouteChangeDirectPeerAdded: true,
	domain.RouteChangeAnnouncement:    true,
	domain.RouteChangeSnapshot:        true,
}

// noteRouteChange wakes the queue a routing change may have unblocked: the
// one recipient it names, or every queue when it names none.
func (r *DMRouter) noteRouteChange(change ebus.RouteTableChange) {
	if !routeChangesThatWake[change.Reason] {
		return
	}
	if change.PeerID.IsZero() {
		r.outbox.noteEveryRecipient()
		return
	}
	r.noteRecipientNews(change.PeerID)
}

// noteRecipientNews wakes the queue of one recipient something new is known
// about — a route to it, evidence it is up — and lifts the gate's pause on
// it, which was set on what was known before. A change of the table as a
// whole lifts nothing: it arrives with every announcement cycle, and the
// pause is what keeps those from turning into a key request each.
func (r *DMRouter) noteRecipientNews(peer domain.PeerIdentity) {
	r.client.dm.liftLayerLookupPause(peer)
	r.outbox.note(peer)
}

// subscribeOutboxEvents wires the events that move the queues: routes and
// presence wake them, the recipient's record may settle them, and a
// verdict about any message reaches its bubble.
func (r *DMRouter) subscribeOutboxEvents() {
	if r.eventBus == nil {
		return
	}
	r.eventBus.Subscribe(ebus.TopicRouteTableChanged, r.noteRouteChange)
	r.eventBus.Subscribe(ebus.TopicIdentityPresenceObserved, func(change ebus.IdentityPresenceChange) {
		// The bus may be shared by several nodes; only this one's own
		// observations are about the recipients it holds messages for.
		if change.Source != r.client.Address() {
			return
		}
		for _, peer := range change.Identities {
			r.noteRecipientNews(peer)
		}
	})
	r.eventBus.Subscribe(ebus.TopicIdentityResolutionChanged, r.noteRecipientResolution)
	r.eventBus.Subscribe(ebus.TopicMessageUndeliverable, r.showUndeliverable)
}

// sentStatusText is the router's status line after a send that did not
// fail: a message held for the recipient's key was not sent yet.
func sentStatusText(sent *DirectMessage) string {
	if sent != nil && sent.ReceiptStatus == string(domain.DeliveryStatusAwaitingKey) {
		return "message waits for the recipient's key"
	}
	return "message sent"
}
