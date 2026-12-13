package service

import (
	"context"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_router_downgrade.go settles the layered messages still sent to a
// contact that downgraded by a live answer (docs/protocol/layered-encryption.md,
// "Terminal status"): the gate rings its doorbell when it stored such an
// answer — a lookup's, or the contact's push read before a send — and the
// node's announcement of a contact's push rings it too, so a push settles
// without waiting for the author to write. The loop asks the gate whether
// the contact stands downgraded, reading the stored state and the node's
// record of the contact, and settles on the path a decrypt_failed takes
// (settleLayeredSentToDowngraded). The state is stored before any ring, and
// the settlement runs with no lock held.

// settleDowngradedContacts runs until ctx ends, settling every contact the
// gate's doorbell names. A client without a gate keeps no requirements,
// and so has nothing to settle.
func (r *DMRouter) settleDowngradedContacts(ctx context.Context) {
	gate, err := r.client.protectionGate()
	if err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-gate.downgrades.rung:
		}
		for _, peer := range gate.downgrades.takeDue() {
			r.settleIfDowngraded(ctx, gate, peer)
		}
	}
}

// settleIfDowngraded settles the layered messages still sent to peer when
// peer stands downgraded; otherwise it does nothing.
func (r *DMRouter) settleIfDowngraded(ctx context.Context, gate *DMProtection, peer domain.PeerIdentity) {
	downgraded, err := gate.standsDowngraded(ctx, peer)
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Msg("downgrade_check_failed")
		return
	}
	if !downgraded {
		return
	}
	r.settleLayeredSentToDowngraded(ctx, peer, downgradeByLiveRecord)
}

// ringDowngradeCheckOnPush makes the node's announcement of a contact's
// pushed record a ring of the gate's doorbell. The handler only rings: the
// check reads the stored state and the node, which the bus goroutine must
// not wait on.
func (r *DMRouter) ringDowngradeCheckOnPush() {
	gate, err := r.client.protectionGate()
	if err != nil || r.eventBus == nil {
		return
	}
	r.eventBus.Subscribe(ebus.TopicIdentityRecordPushed, func(peer domain.PeerIdentity) {
		gate.downgrades.ring(peer)
	})
}
