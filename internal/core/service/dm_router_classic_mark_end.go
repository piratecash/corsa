package service

import (
	"context"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/ebus"
)

// relayClassicMarkEnded tells the bus, for every contact the client's
// doorbell names, that a record listing its key ended the user's mark
// "classic until it has keys". The doorbell is rung only after the change
// is stored, so the event follows the commit.
func (r *DMRouter) relayClassicMarkEnded(ctx context.Context) {
	bell := r.client.classicMarkEnded
	if bell == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-bell.rung:
		}
		for _, peer := range bell.takeDue() {
			log.Info().Str("peer", logID(peer.String())).Msg("dm_contact_classic_mark_ended")
			ebus.PublishContactClassicMarkEnded(r.eventBus, peer)
		}
	}
}
