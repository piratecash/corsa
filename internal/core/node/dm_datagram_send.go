package node

import (
	"context"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
)

// tryDMDatagram runs inside the single D4 outbox worker. True ends this
// dispatch, including cancellation and an uncertain write. False leaves the
// original envelope available for the ordinary D4 lookup and write claim.
func (s *Service) tryDMDatagram(ctx context.Context, due dueDispatch) bool {
	e := due.env
	layer := s.datagramLayer()
	if layer == nil || !s.d4Eligible(e) || e.Via != "" || e.ViaIdentity != "" || !e.ReceiptSignature.AllowsNegotiatedDelivery() {
		return false
	}
	peer := domain.PeerIdentityFromWire(e.Recipient)
	id := messageIdentityOf(e)
	s.deliveryMu.Lock()
	entry := s.awaitingDelivered[id]
	var paths dmPaths
	var firstRetry bool
	if entry != nil {
		paths = entry.paths
		if paths&dmViaDatagram != 0 && !entry.datagramRetryCounted {
			firstRetry = true
			entry.datagramRetryCounted = true
		}
	}
	s.deliveryMu.Unlock()
	if firstRetry {
		s.noteDMFallback(paths)
	}
	if paths&dmViaDatagram != 0 {
		// A receipt never arrived. Force this row down D4 even after a
		// reconnect or fresh proof. Revoke support only on the first retry.
		if s.takeDatagramAttempt(peer, domain.DTypeDM, e.Topic, string(e.ID)) {
			s.InvalidateDatagramSupport(peer, domain.DTypeDM)
		}
		return false
	}
	// A restored emission has no known transport. Retry via D4 without
	// attributing the missing receipt to a datagram.
	if paths&dmViaUncertain != 0 {
		return false
	}
	if !s.preferDatagram(peer, domain.DTypeDM) {
		return false
	}
	payload, err := s.encodeDMDatagram(e)
	if err != nil {
		s.noteDMFallback(0)
		return false
	}
	builder, err := datagram.NewRoutedFrameBuilder(datagram.RoutedFrameBuilderConfig{
		Network: layer.network, LocalID: layer.localID, PrivateKey: s.identity.PrivateKey,
	})
	if err != nil {
		s.noteDMFallback(0)
		return false
	}
	frame, err := builder.Build(datagram.RoutedFrameOpts{
		Dst: peer, DType: domain.DTypeDM, Class: domain.DatagramClassBulk,
		RoutePolicy: domain.RoutePolicyBest, Payload: payload,
	})
	if err != nil {
		s.noteDMFallback(0)
		return false
	}
	dispatched := s.deliveryNow()
	cleared, _, wrote := s.claimEnvelopeForDispatch(e, due.claimedAt, dispatched)
	if !cleared || wrote.IsZero() {
		return true
	}
	// A receipt, deletion or replacement can win during the durable write.
	s.deliveryMu.RLock()
	current := entry != nil && s.awaitingDelivered[id] == entry && entry.ClaimedAt.Equal(wrote) && !s.deliveryFrozenLocked(id)
	s.deliveryMu.RUnlock()
	if !current || ctx.Err() != nil {
		return true
	}
	outcome := layer.pipeline.SendLocal(ctx, datagram.LocalSenderDM, datagram.LocalSendOpts{Frame: frame})
	s.noteDatagramRefusal(peer, domain.DTypeDM, outcome)
	if s.datagramFallback(domain.DTypeDM, outcome.Kind()) {
		// Nothing reached a writer. Give back only our own in-flight
		// stamp so D4 can claim again after its lookup and handshake.
		s.deliveryMu.Lock()
		if s.awaitingDelivered[id] == entry {
			emissionClaimRollback{wrote: wrote, restore: due.claimedAt}.undo(entry)
		}
		s.deliveryMu.Unlock()
		return false
	}
	if outcome.Kind() == datagram.SendQueued {
		s.noteDatagramAttempt(peer, domain.DTypeDM, e.Topic, string(e.ID))
		s.confirmEnvelopeVia(e, dispatched, dmViaDatagram)
	} else {
		// An uncertain write is never announced or charged. It still makes
		// a later receipt ambiguous and requires a conventional retry.
		s.deliveryMu.Lock()
		if s.awaitingDelivered[id] == entry {
			entry.paths |= dmViaDatagram | dmViaUncertain
		}
		s.deliveryMu.Unlock()
	}
	return true
}
