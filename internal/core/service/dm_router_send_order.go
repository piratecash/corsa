package service

import (
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_router_send_order.go keeps the composer's order of the messages to one
// recipient. A composer send returns before anything is sealed and runs in
// a goroutine of its own, and the first message to a contact may wait for
// the contact's layer key: without a line, a message sent a moment later —
// one that needs no key, or that found the answer already in — would be
// sealed, stored and handed to the node first. So each send takes its turn
// (DMRouter.composerTurns) when it is called and runs only once every
// earlier send to that recipient has finished, held or handed on.

// errConversationMovedDuringTurnWait: the conversation was wiped while the
// message waited for an earlier one to the same recipient; sending it now
// would put it into the history the user cleared after pressing send.
var errConversationMovedDuringTurnWait = fmt.Errorf("%w: the conversation was wiped while the message waited for an earlier one to the recipient", ErrConversationDeleteInflight)

// awaitComposerTurnOutsideBarrier waits for turn before a send that holds
// slot. A turn that has come costs nothing. Otherwise the slot is given back
// for the wait — the earlier send may itself be waiting for the contact's
// key, and a wipe must not wait for that — and taken again after it, as for
// the key (retakeSlotAfterWait). An error means the send must not go on;
// the slot is not held then. The wait ends with the router.
func (r *DMRouter) awaitComposerTurnOutsideBarrier(slot *sendSlot, stamp peerStamp, turn *recipientTurn) error {
	if turn.ready() {
		return nil
	}
	slot.release()
	if err := turn.await(r.opContext()); err != nil {
		return fmt.Errorf("%w: %w", ErrRouterShuttingDown, err)
	}
	return r.retakeSlotAfterWait(slot, stamp, errConversationMovedDuringTurnWait)
}

// stampedWhenSent is msg carrying the moment the author sent it, read when
// the send is called and its turn taken. The send may then wait for an
// earlier message's turn and for the contact's key; the time the message is
// stored and sealed under is still the one the author pressed send at. A
// caller that fixed the moment already keeps it.
func (r *DMRouter) stampedWhenSent(msg domain.OutgoingDM) domain.OutgoingDM {
	if !msg.CreatedAt.Valid() {
		msg.CreatedAt = domain.TimeOf(r.now())
	}
	return msg
}
