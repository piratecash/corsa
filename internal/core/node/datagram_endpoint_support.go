package node

import (
	"bytes"
	"slices"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// The proof concerns the exact current signed body. Loading a record,
// importing a cache hit, or reading it again must never renew this clock.
// Only a session push by its owner or a verified answer to a live query
// establishes support. In particular a new sequence inherits no timestamp.
const datagramSupportLifetime = 24 * time.Hour

// A failed family must not be re-enabled by merely toggling selection.
// A new owner proof re-establishes the whole declaration.
var datagramFamilies = [...]domain.DType{domain.DTypeFileTransfer, domain.DTypeDeliveryReceipt, domain.DTypeDMControl, domain.DTypeDMRecovery}

func (s *trustStore) noteDatagramProof(network domain.NetworkID, peer domain.PeerIdentity, record protocol.SignedIdentityRecord, at time.Time) {
	s.updateDatagramProof(network, peer, func(current *trustedIdentityRecord) {
		if bytes.Equal(current.record.Body, record.Body) && at.After(current.datagramProofAt) {
			current.datagramProofAt = at
			current.datagramRefused = 0
		}
	})
}

// An empty type revokes all families upon disconnect.
func (s *Service) revokeDatagramProof(peer domain.PeerIdentity, dtype domain.DType, at time.Time) {
	s.trust.updateDatagramProof(s.LayerNetwork(), peer, func(current *trustedIdentityRecord) {
		if !current.datagramProofAt.After(at) {
			for i, family := range datagramFamilies {
				if dtype == "" || family == dtype {
					current.datagramRefused |= 1 << i
				}
			}
		}
	})
}

func (s *trustStore) updateDatagramProof(network domain.NetworkID, peer domain.PeerIdentity, update func(*trustedIdentityRecord)) {
	if s == nil {
		return
	}
	key := trustRecordKey{network: network.String(), address: peer.String()}
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.records[key]; ok {
		update(&current)
		s.records[key] = current
	} else if s.sessionRecords != nil {
		// Metadata only. Preserve the order and budget of the session cache.
		if e := s.sessionRecords.entries[key]; e != nil {
			update(&e.Value.(*sessionRecordEntry).record)
		}
	}
}

func datagramWireType(dtype domain.DType) domain.DType {
	if dtype == domain.DTypeDMRecovery {
		return domain.DTypeDMControl
	}
	return dtype
}

func (s *trustStore) datagramRecordSupport(network domain.NetworkID, peer domain.PeerIdentity, dtype domain.DType, after, now time.Time) (supported, fresh bool) {
	if s == nil {
		return false, false
	}
	s.mu.RLock()
	current, ok := s.recordLocked(trustRecordKey{network: network.String(), address: peer.String()})
	s.mu.RUnlock()
	at := current.datagramProofAt
	i := slices.Index(datagramFamilies[:], dtype)
	if !ok || i < 0 || current.datagramRefused&(1<<i) != 0 || !at.After(after) || at.After(now) || now.Sub(at) >= datagramSupportLifetime {
		return false, false
	}
	b := current.body
	return b.DM && slices.Contains(b.DTypes.Types(), datagramWireType(dtype)) &&
		(dtype != domain.DTypeDMControl || b.DMDeleteV1) &&
		(dtype != domain.DTypeDMRecovery || b.DMRecoveryV1), true
}

// Every sendable session must agree. The scheduler can pick either
// direction, so a single contrary declaration overrides cached support.
// After a failed attempt require a reconnect or a new answer from the target.
func (s *Service) directDatagramSupport(peer domain.PeerIdentity, dtype domain.DType, after time.Time) (live, supports, reconnected bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	now := time.Now()
	supports = true
	check := func(address domain.PeerAddress, proven, capable, deletion, recovery bool, types datagram.DeclaredDTypes) {
		live = true
		if !proven || !capable || !types.Supports(datagramWireType(dtype)) ||
			(dtype == domain.DTypeDMControl && !deletion) || (dtype == domain.DTypeDMRecovery && !recovery) {
			supports = false
		}
		if h := s.health[s.resolveHealthAddress(address)]; h != nil && h.LastConnectedAt.After(after) {
			reconnected = true
		}
	}
	for _, sess := range s.sessions {
		if sess == nil || sess.peerIdentity != peer || !s.peerSessionSendableLocked(sess, now) {
			continue
		}
		_, proven := sess.provenIdentity()
		check(sess.address, proven, hasCapability(sess.capabilities, domain.CapMeshDatagramV1),
			hasCapability(sess.capabilities, domain.CapDMDeleteV1), hasCapability(sess.capabilities, domain.CapDMRecoveryV1),
			datagramDeclaredDTypes(sess.declarations))
	}
	s.forEachInboundConnLocked(func(info connInfo) bool {
		if info.identity == peer && s.inboundConnSendableLocked(info, now) {
			check(info.address, s.connProvenLocked(info.id), info.HasCapability(domain.CapMeshDatagramV1),
				info.HasCapability(domain.CapDMDeleteV1), info.HasCapability(domain.CapDMRecoveryV1),
				s.sendableDeclarationsLocked(peerSendableConnection{inboundID: info.id}))
		}
		return supports
	})
	return live, supports, reconnected
}

// One best-effort refresh at a time for the whole node. The triggering
// attempt uses its normal transport immediately. D4 shares FIND_NODE's
// limits and supplies a target-authenticated record. No retry intent survives
// deselection or a restart.
func (s *Service) refreshDatagramSupport(peer domain.PeerIdentity, dtype domain.DType) {
	if !s.d4CanOpen() {
		return
	}
	c := &s.datagramChoices
	c.mu.Lock()
	now := time.Now()
	if _, ok := c.peers[dtype][peer]; !ok || c.refreshing || now.Before(c.nextRefresh) {
		c.mu.Unlock()
		return
	}
	c.refreshing = true
	c.nextRefresh = now.Add(identityLookupCooldown)
	c.mu.Unlock()
	done := func() {
		c.mu.Lock()
		c.refreshing = false
		c.mu.Unlock()
	}
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer done()
		s.d4ResolveKeys(s.runCtx, domain.LayerKeyRequest{Network: s.LayerNetwork(), Peer: peer, Kind: domain.LayerKindMLKEM768})
	}) {
		done()
	}
}
