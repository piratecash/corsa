package node

import (
	"slices"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// A proven, live direct declaration takes precedence over a record that
// may describe an older build. Otherwise only use the current verified
// record of the destination itself, never a relay's announcement.
func (s *Service) datagramTypeConfirmed(layer *datagramLayer, peer domain.PeerIdentity, dtype domain.DType, after time.Time) bool {
	if live, supports := s.directDatagramSupport(peer, dtype, after); live || !after.IsZero() || s.trust == nil {
		return supports
	}
	_, body, ok := s.trust.recordFor(layer.network, peer)
	return ok && body.DM && slices.Contains(body.DTypes.Types(), dtype) && (dtype != domain.DTypeDMControl || body.DMDeleteV1)
}

// Check *all* live sessions before consulting records. Filtering by capability
// first would mistake a connected older build for an indirect destination.
func (s *Service) directDatagramSupport(peer domain.PeerIdentity, dtype domain.DType, after time.Time) (live, supports bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	now := time.Now()
	for _, sess := range s.sessions {
		if sess == nil || sess.peerIdentity != peer || !s.peerSessionSendableLocked(sess, now) {
			continue
		}
		live = true
		if _, ok := sess.provenIdentity(); !ok || !hasCapability(sess.capabilities, domain.CapMeshDatagramV1) {
			continue
		}
		if dtype == domain.DTypeDMControl && !hasCapability(sess.capabilities, domain.CapDMDeleteV1) {
			continue
		}
		health := s.health[s.resolveHealthAddress(sess.address)]
		if (after.IsZero() || health != nil && health.LastConnectedAt.After(after)) && datagramDeclaredDTypes(sess.declarations).Supports(dtype) {
			return true, true
		}
	}
	s.forEachInboundConnLocked(func(info connInfo) bool {
		if info.identity != peer || !s.inboundConnSendableLocked(info, now) {
			return true
		}
		live = true
		if !s.connProvenLocked(info.id) || !info.HasCapability(domain.CapMeshDatagramV1) {
			return true
		}
		if dtype == domain.DTypeDMControl && !info.HasCapability(domain.CapDMDeleteV1) {
			return true
		}
		health := s.health[s.resolveHealthAddress(info.address)]
		supports = (after.IsZero() || health != nil && health.LastConnectedAt.After(after)) && s.sendableDeclarationsLocked(peerSendableConnection{inboundID: info.id}).Supports(dtype)
		return !supports
	})
	return live, supports
}
