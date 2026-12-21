package service

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

func TestRecoveryDatagramExactEnvelope(t *testing.T) {
	f := newLayerRejectionFixture(t)
	a := &ReactionControlAdapter{}
	a.deleteRouter.Store(f.router)
	peer := domain.PeerIdentityFromWire(f.recipient.Address)
	data := layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP)
	ref := ownRefForTest(f.author, f.recipient, f.layeredID)
	check := func(from domain.PeerIdentity, cmd domain.DMCommand, body string, want bool) {
		t.Helper()
		ok, err := a.ApplyRecoveryCommand(t.Context(), from, cmd, []byte(body))
		if err != nil || ok != want {
			t.Fatalf("%s applied=%t, want %t, err=%v", cmd, ok, want, err)
		}
	}
	check(domain.PeerIdentityFromWire(f.stranger.Address), domain.DMCommandLayerRejected, data, false)
	check(peer, domain.DMCommandLayerRejected, layerRejectedPayloadForTest(t, f.layeredID, f.classicFP), false)
	check(peer, domain.DMCommandDecryptFailed, oldBuildDecryptFailedForTest(ref), false)
	requireStatus(t, f.client.chatLog, ref, domain.DeliveryStatusSent)
	check(peer, domain.DMCommandLayerRejected, data, true)
	f.router.handleInboundLayerRejected(peer, data)
	requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableLayerRejected)
}
