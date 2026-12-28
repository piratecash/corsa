package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_router_conversation_delete_wire.go is the conversation wipe ON THE WIRE:
// the request going out, the same request arriving, and the answer that
// settles it.
//
// Why the wipe has a command of its own, when a deletion already has one:
// message_delete names an id and is answered per id, under the flag that id
// carries. A thread has no id, and answering it per message is what used to
// leave each side holding the half the other wrote — the requester's own
// messages came back refused, their screen showed an empty conversation, and
// nothing could ask again because the ids had gone with the rows.
//
// So this request names nothing at all. It cannot tell the peer about messages
// they never received, it does not grow with the thread, and it can be re-made
// long after the local conversation is empty — which is exactly what repairing
// an already-split thread needs.

// dispatchConversationDelete encodes the request and submits it through
// DMCrypto.SendControlMessage.
//
// Tests that need to count dispatches or avoid the rpc/identity stack install
// r.dispatchControlConversationDeleteFn; production leaves it nil.
func (r *DMRouter) dispatchConversationDelete(ctx context.Context, peer domain.PeerIdentity, requestID domain.ConversationDeleteRequestID, first bool) error {
	if r.dispatchControlConversationDeleteFn != nil {
		return r.dispatchControlConversationDeleteFn(ctx, peer, requestID)
	}
	payload, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{
		RequestID: requestID,
	})
	if err != nil {
		return fmt.Errorf("marshal conversation_delete payload: %w", err)
	}
	return r.sendDeletion(ctx, peer, domain.DMCommandConversationDelete, payload, first)
}

// handleInboundConversationDelete applies a peer's request to clear the
// conversation the two share.
//
// Authorization is the conversation itself: the envelope is cryptographically
// bound to its sender, and every row in scope is one of the two identities'
// own. Authorship is NOT consulted — that is the whole difference from
// message_delete, and the reason this command exists. A thread wipe is a
// mutual forgetting the user confirms twice before it is sent; refusing the
// requester's own messages inside it is not a stricter rule but a broken one,
// since it leaves the conversation half-alive on each side with no way left to
// finish it.
//
// Immutable rows survive, as they survive every other deletion.
//
// The same request may arrive over either transport, including after a
// restart. A fingerprint committed with the wipe identifies those retries.
func (r *DMRouter) handleInboundConversationDelete(envelopeSender domain.PeerIdentity, payloadJSON string) {
	var payload domain.ConversationDeletePayload
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		log.Debug().Err(err).
			Str("envelope_sender", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete payload malformed; dropping")
		return
	}
	if !payload.Valid() {
		log.Debug().
			Str("envelope_sender", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete payload invalid; dropping")
		return
	}

	status := r.applyInboundConversationDelete(envelopeSender, payload.RequestID)
	r.replyConversationDeleteAck(envelopeSender, payload.RequestID, status, false)
}

// applyInboundConversationDelete erases this side of the thread and reports
// what to answer. How MANY rows went is deliberately not reported anywhere: a
// count of them is a count of the messages the requester never had.
func (r *DMRouter) applyInboundConversationDelete(peer domain.PeerIdentity, requestID domain.ConversationDeleteRequestID) domain.ConversationDeleteStatus {
	store := r.client.chatlog.Store()
	if store == nil {
		// Answering "applied" here would tell the requester their
		// conversation is gone from this side while it sits in a chatlog
		// that is merely unreachable right now. `error` keeps their request
		// alive so the next sweep asks again.
		log.Warn().
			Str("peer", logID(peer.String())).
			Msg("dm_router: applyInboundConversationDelete: chatlog store unavailable")
		return domain.ConversationDeleteStatusError
	}
	key := inboundWipeKey(peer, requestID)
	state, ok := r.inboundWipes.begin(key, r.now())
	if !ok {
		return domain.ConversationDeleteStatusError
	}
	defer func() { r.inboundWipes.finish(key, state) }()
	if state.settled {
		return domain.ConversationDeleteStatusApplied
	}
	ctx := r.opContext()
	if state.until.IsZero() {
		// Check before reading the thread or touching the delivery queue.
		// The transaction checks again to cover another receiver committing
		// between this lookup and our write.
		applied, err := store.HasAppliedConversationDelete(ctx, peer, requestID)
		if err != nil {
			log.Warn().Err(err).Msg("dm_router: failed to check conversation delete")
			return domain.ConversationDeleteStatusError
		}
		if !applied && !r.eraseInboundConversation(ctx, store, peer, requestID) {
			return domain.ConversationDeleteStatusError
		}
		state.until = r.now().Add(inboundWipeTTL)
	}

	// A retry after commit only rechecks cleanup, even if the user has
	// started writing again. A failed checkpoint or an outstanding withdrawal
	// keeps the request on the sender's retry schedule.
	if !r.checkpointAfterDelete(ctx, store) || r.withdrawals.owes(peer) {
		return domain.ConversationDeleteStatusError
	}
	state.settled = true
	deletionLog().Info().Msg("dm_router: conversation cleared at the peer's request")
	return domain.ConversationDeleteStatusApplied
}

func (r *DMRouter) eraseInboundConversation(ctx context.Context, store *chatlog.Store, peer domain.PeerIdentity, requestID domain.ConversationDeleteRequestID) bool {
	// The gates go up BEFORE the thread is read, not after. Between a read and
	// a barrier there is room for an arriving message to land in the database
	// and miss the list — and then the requester is told `applied`, the request
	// is retired, and that message stays for good. The window is small and the
	// consequence is permanent, which is the combination that has to be closed
	// by ordering rather than by hoping.
	releaseRemoval := r.removals.begin(peer)
	resumeReactions := r.client.HoldReactionSends(peer)
	defer func() {
		resumeReactions()
		releaseRemoval()
	}()

	// Snapshot at application time without comparing clocks across peers.
	scope, err := store.ConversationCandidateIDs(ctx, peer)
	if err != nil {
		log.Warn().Err(err).
			Msg("dm_router: applyInboundConversationDelete: chatlog read failed")
		return false
	}

	// Stop OUR OWN deliveries of those messages before the transaction takes
	// them, exactly as the local wipe does. The rows leaving this database is
	// only half of it: a message of this thread still sitting in the delivery
	// queue would be handed over after the wipe and re-open, on the requester's
	// side, the conversation they just cleared.
	//
	// A freeze that FAILS stops the wipe. Erasing the rows anyway and answering
	// `applied` would retire the request while a copy of one of those messages
	// is still queued to go out — the exact outcome the freeze exists to
	// prevent, made permanent by the ack. `error` costs a round-trip and keeps
	// the request with the requester, which is the only durable retry either
	// side has.
	if len(scope.IDs) > 0 {
		if _, err := r.client.FreezeConversationDelivery(ctx, peer, scope.OwnIDs(r.client.Address())); err != nil {
			log.Warn().Err(err).
				Msg("dm_router: applyInboundConversationDelete: could not stop our deliveries; refusing to erase what we might still send")
			return false
		}
	}

	// Refused before the transaction opens: a copy of one of these messages
	// arriving while it runs must be turned away, not stored behind the wipe.
	r.wipeTombstones.NoteRefs(scope.Refs, r.now())
	defer r.beginSeenDeletion()()
	wiped, err := store.DeleteConversationForPeerRequest(ctx, peer, scope, requestID)
	if err != nil {
		// No rows from this attempt were removed. Undo the preparation even
		// when another handler claimed the request first.
		r.wipeTombstones.ForgetRefs(scope.Refs)
		if len(scope.IDs) > 0 {
			thawCtx, cancelThaw := context.WithTimeout(r.detachedCtx(ctx), conversationCompensationBudget)
			thawErr := r.client.ThawConversationDelivery(thawCtx, peer, scope.OwnIDs(r.client.Address()))
			cancelThaw()
			if thawErr != nil {
				log.Error().Err(thawErr).
					Str("peer", logID(peer.String())).
					Msg("dm_router: applyInboundConversationDelete: the wipe failed AND our deliveries stayed frozen; they resume after a restart")
			}
		}
		if errors.Is(err, chatlog.ErrConversationDeleteAlreadyApplied) {
			return true
		}
		log.Warn().Err(err).Str("peer", logID(peer.String())).
			Msg("dm_router: applyInboundConversationDelete: transactional wipe failed")
		return false
	}
	r.client.ForgetConversationState(peer)

	// The rows are gone, so this node is holding the payload of a conversation
	// that no longer exists on either side. Withdrawing does not thaw — that
	// would hand the requester what they asked us to erase.
	//
	// Failed withdrawals are retried by the sweep. The caller withholds
	// applied until the backlog clears.
	if len(scope.IDs) > 0 {
		_ = r.withdrawDeletedDeliveries(ctx, peer, wiped.OwnIDs(r.client.Address()))
	}

	r.withFileOps(peer, len(wiped.Removed) > 0, func() {
		if r.fileBridge == nil {
			return
		}
		for _, ref := range wiped.RemovedRefs {
			r.fileBridge.OnMessageDeletedRef(ref)
		}
	})

	r.evictWipedConversationFromUI(peer, wiped.Removed, wiped.RemovedRefs)
	r.publishReactionsChanged(peer)
	return true
}

// replyConversationDeleteAck encodes the answer and ships it back over the
// control wire. Best-effort — if the ack itself fails the requester will ask
// again, and applying the request twice removes nothing the second time.
func (r *DMRouter) replyConversationDeleteAck(
	peer domain.PeerIdentity,
	requestID domain.ConversationDeleteRequestID,
	status domain.ConversationDeleteStatus,
	viaDatagram bool,
) {
	answer := domain.ConversationDeleteAckPayload{
		RequestID: requestID,
		Status:    status,
	}
	if r.dispatchControlConversationDeleteAckFn != nil {
		if err := r.dispatchControlConversationDeleteAckFn(context.Background(), peer, answer); err != nil {
			log.Warn().Err(err).Msg("dm_router: send conversation_delete_ack failed; requester will retry")
		}
		return
	}
	payload, err := domain.MarshalConversationDeleteAckPayload(answer)
	if err != nil {
		log.Warn().Err(err).
			Str("peer", logID(peer.String())).
			Msg("dm_router: marshal conversation_delete_ack failed")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), conversationAckSendTimeout)
	defer cancel()
	if err := r.sendDeletion(ctx, peer, domain.DMCommandConversationDeleteAck, payload, viaDatagram); err != nil {
		log.Warn().Err(err).
			Str("peer", logID(peer.String())).
			Msg("dm_router: send conversation_delete_ack failed; requester will retry")
	}
}

// conversationAckSendTimeout bounds one ack send. Same order as the
// per-message ack: the answer is small, and a peer that cannot take it in ten
// seconds will be asked again anyway.
const conversationAckSendTimeout = 10 * time.Second

// handleInboundConversationDeleteAck settles the wipe this node asked for.
//
// The local thread is long gone — it was erased at click time — so the ack
// decides only the fate of the request:
//
//   - applied — the peer is consistent with us. Drop the request; the wipe is
//     finished on both sides.
//   - error — the peer could not decide. Keep the request and say nothing to
//     the user; the sweep asks again on the backoff already charged.
func (r *DMRouter) handleInboundConversationDeleteAck(envelopeSender domain.PeerIdentity, payloadJSON string) {
	var ack domain.ConversationDeleteAckPayload
	if err := json.Unmarshal([]byte(payloadJSON), &ack); err != nil {
		log.Debug().Err(err).
			Str("envelope_sender", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete_ack payload malformed; dropping")
		return
	}
	if !ack.Valid() {
		log.Debug().
			Str("envelope_sender", logID(envelopeSender.String())).
			Str("status", string(ack.Status)).
			Msg("dm_router: conversation_delete_ack payload invalid; dropping")
		return
	}

	_, _ = r.settleConversationDeleteAck(envelopeSender, ack)
}

func (r *DMRouter) settleConversationDeleteAck(envelopeSender domain.PeerIdentity, ack domain.ConversationDeleteAckPayload) (bool, error) {
	store := r.client.chatlog.Store()
	if store == nil {
		log.Warn().
			Str("peer", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete_ack: chatlog store unavailable; request left scheduled")
		return false, errDeleteRouterUnavailable
	}
	ctx := r.opContext()

	intent, found, err := store.ConversationDeleteIntentForPeer(ctx, envelopeSender)
	if err != nil {
		log.Warn().Err(err).
			Str("peer", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete_ack: request lookup failed; the sweep will re-issue")
		return false, err
	}
	if !found {
		log.Debug().
			Str("peer", logID(envelopeSender.String())).
			Str("request_id", logID(string(ack.RequestID))).
			Msg("dm_router: conversation_delete_ack for a request nobody is waiting on; dropping")
		return false, nil
	}
	// An ack for a wipe the user has already replaced settles nothing: the
	// current request was made about a conversation as it is NOW, and the
	// answer to the previous one says nothing about it.
	if intent.RequestID != ack.RequestID {
		log.Warn().
			Str("peer", logID(envelopeSender.String())).
			Str("expected_request_id", logID(string(intent.RequestID))).
			Str("actual_request_id", logID(string(ack.RequestID))).
			Msg("dm_router: conversation_delete_ack echoes a superseded request; keeping the current one")
		return false, nil
	}

	if node := r.client.localNode; node != nil {
		if payload, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{RequestID: ack.RequestID}); err == nil {
			node.NoteDeleteDatagramAck(envelopeSender, domain.DMCommandConversationDelete, payload)
		}
	}
	if ack.Status.IsTransient() {
		// The peer could not decide. Keep the request and say nothing to the
		// UI — the wipe is still outstanding. The schedule is left alone: the
		// dispatch that provoked this answer already charged its attempt, and
		// charging again here would burn the give-up budget at double rate.
		log.Info().
			Str("peer", logID(envelopeSender.String())).
			Int("attempts", intent.Attempts).
			Msg("dm_router: conversation_delete_ack: peer reported a transient failure; request kept")
		return true, nil
	}

	// By (peer, request id), in ONE statement. The comparison above is a
	// cheap early exit; it is not the guard. Between reading the row and
	// deleting it the user can reserve a fresh wipe, and a delete keyed on
	// the peer alone would retire THAT request on the strength of the
	// previous one's answer — the UI would report both sides cleared while
	// nothing had been asked of the peer at all.
	settled, err := store.DropConversationDeleteIntent(ctx, envelopeSender, ack.RequestID)
	if err != nil {
		// The request is still on disk, so the sweep will ask again and the
		// "waiting for the peer" indicator is still true. Publishing a settled
		// outcome here would put the UI in two states at once: "the messages
		// are deleted at the peer" and a pending marker that keeps
		// re-dispatching the same wipe.
		log.Warn().Err(err).
			Str("peer", logID(envelopeSender.String())).
			Msg("dm_router: conversation_delete_ack: dropping the request failed; it stays scheduled and the outcome is not published")
		r.refreshPendingDeleteCounts()
		return false, err
	}
	if settled {
		// The refusals of this conversation's ids STAY until they expire on
		// their own; see the same decision on the per-message path. An ack is
		// the peer's database, not the queues that may still hold copies of
		// those envelopes.
		//
		// The request was the last row on this disk that belonged to the wipe,
		// and a deleted row is still readable in the write-ahead log until a
		// checkpoint retires its page. Attempted here; a failure does NOT
		// withhold the outcome, for the reason spelled out on the per-message
		// ack path: the request is already retired, so nothing would ever
		// publish it afterwards and the user would be left with a pending
		// indicator that vanished without an answer. The retrying checkpointer
		// still finishes the truncation. See docs/dm-commands.md §"Why an
		// outcome is reported before the log is truncated".
		r.checkpointAfterDelete(ctx, store)
	}
	if !settled {
		// The row moved under us: a newer wipe replaced it between the read
		// and the delete. Nothing to report — the current request has not
		// been answered.
		log.Warn().
			Str("peer", logID(envelopeSender.String())).
			Str("request_id", logID(string(ack.RequestID))).
			Msg("dm_router: conversation_delete_ack: the request was replaced before the answer landed; the new one stands")
		return true, nil
	}

	r.refreshPendingDeleteCounts()

	deletionLog().Info().
		Str("peer", logID(envelopeSender.String())).
		Str("status", string(ack.Status)).
		Msg("dm_router: conversation wipe settled by the peer")

	r.publishConversationDeleteOutcome(ebus.ConversationDeleteOutcome{
		Peer:     envelopeSender,
		Settled:  true,
		Status:   ack.Status,
		Attempts: intent.Attempts,
	})
	return true, nil
}
