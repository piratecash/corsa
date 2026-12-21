package service

import (
	"context"
	"errors"

	"github.com/piratecash/corsa/internal/core/domain"
)

var errRecoveryRouterUnavailable = errors.New("recovery notice: router or store unavailable")

// ApplyRecoveryCommand shares the same signed-peer and own-message checks
// as an ordinary control DM. There is no ACK and no new recovery job on
// receipt of a malformed notice. Storage failures release the replay slot.
func (a *ReactionControlAdapter) ApplyRecoveryCommand(ctx context.Context, peer domain.PeerIdentity, cmd domain.DMCommand, data []byte) (bool, error) {
	r := a.deleteRouter.Load()
	if r == nil || !r.beginOp() {
		return false, errRecoveryRouterUnavailable
	}
	defer r.endOp()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if peer.IsZero() || peer == r.client.Address() {
		return false, nil
	}
	if r.client.chatLog == nil {
		return false, errRecoveryRouterUnavailable
	}
	switch cmd {
	case domain.DMCommandDecryptFailed:
		return r.applyDecryptFailed(peer.String(), string(data), true)
	case domain.DMCommandLayerRejected:
		return r.applyLayerRejected(peer, string(data))
	default:
		return false, nil
	}
}
