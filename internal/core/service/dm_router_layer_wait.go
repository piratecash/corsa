package service

import (
	"context"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_router_layer_wait.go lets a send wait for its contact's layer to be
// resolved without holding the conversation's send barrier: the first
// message to a contact nothing is known about waits for the node's answer,
// and a wipe of that conversation must not wait for a network lookup.

// sendSlot is a send's place under the barrier of one conversation:
// acquired before the send goroutine starts and released exactly once.
type sendSlot struct {
	router *DMRouter
	peer   domain.PeerIdentity
	held   bool
}

func (s *sendSlot) release() {
	if !s.held {
		return
	}
	s.held = false
	s.router.convDeleteRetry.releaseSend(s.peer)
}

// reacquire takes the slot again; false when a wipe raised the barrier.
func (s *sendSlot) reacquire() bool {
	s.held = s.router.convDeleteRetry.acquireSendIfNoPending(s.peer)
	return s.held
}

// errConversationMovedDuringLayerWait: the conversation was wiped while the
// message waited for the contact's layer; sending it now would put it into
// the history the user cleared after pressing send.
var errConversationMovedDuringLayerWait = fmt.Errorf("%w: the conversation was wiped while the message waited for the recipient's key", ErrConversationDeleteInflight)

// awaitLayerKeyOutsideBarrier runs before a send that holds slot. When the
// send would first wait for the contact's layer to be resolved, the slot is
// given back for the wait and taken again after it, and the barrier and the
// stamp are checked again: a wipe that ran meanwhile is not undone by the
// message. An error means the send must not go on; the slot is not held
// then. The wait is bounded by the resolution's budget and ends with the
// router.
func (r *DMRouter) awaitLayerKeyOutsideBarrier(slot *sendSlot, stamp peerStamp) (layerLookupAnswer, error) {
	ctx := r.opContext()
	if r.client == nil || !r.client.dm.layerLookupDue(ctx, slot.peer) {
		return layerLookupNotRun, nil
	}
	slot.release()
	waitCtx, cancel := context.WithTimeout(ctx, layerLookupBudget)
	answer := r.client.dm.awaitLayerLookup(waitCtx, slot.peer)
	cancel()
	return answer, r.retakeSlotAfterWait(slot, stamp, errConversationMovedDuringLayerWait)
}

// retakeSlotAfterWait takes back the slot a send gave back for a wait, and
// checks the barrier and the stamp again: a wipe that ran meanwhile is not
// undone by the message. moved is the error for a conversation wiped
// during the wait. An error means the send must not go on; the slot is not
// held then.
func (r *DMRouter) retakeSlotAfterWait(slot *sendSlot, stamp peerStamp, moved error) error {
	if !slot.reacquire() {
		return ErrConversationDeleteInflight
	}
	r.mu.RLock()
	current := r.stampIsCurrentLocked(slot.peer, stamp)
	r.mu.RUnlock()
	if !current {
		slot.release()
		return moved
	}
	return nil
}
