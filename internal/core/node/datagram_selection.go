package node

import (
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
)

// Only local choices live here. A peer can advertise support, never opt in.
// A selected pair retains the time of its last invalidation.
type datagramSelection struct {
	pending     datagramAttempts
	mu          sync.Mutex
	nextRefresh time.Time
	refreshing  bool
	peers       map[domain.DType]map[domain.PeerIdentity]time.Time
	stats       map[domain.DType]transportCounters
	// Failed direct sessions remain fenced across deselection, only
	// while connected. Indirect refusals live on the record itself.
	deselected map[domain.DType]map[domain.PeerIdentity]time.Time
}

type transportCounters struct {
	Selected    int    `json:"selected_peers"`
	Unconfirmed uint64 `json:"unconfirmed"`
	Queued      uint64 `json:"queued"`
	NoRoute     uint64 `json:"fallback_no_route"`
	Rejected    uint64 `json:"fallback_rejected"`
	Failed      uint64 `json:"failed"`
	// DM only. Returning to D4 does not imply a successful D4 write.
	Prepare   uint64 `json:"fallback_prepare,omitempty"`
	NoReceipt uint64 `json:"fallback_no_receipt,omitempty"`
	Uncertain uint64 `json:"fallback_uncertain,omitempty"`
}

// SetDatagramPeers atomically replaces one explicit, process-local list.
// An empty list restores receive-only for that family. DMControl applies
// only to deletions, never to reactions or unsupported-command responses.
func (s *Service) SetDatagramPeers(dtype domain.DType, peers ...domain.PeerIdentity) error {
	if s == nil || s.identity == nil || (len(peers) != 0 && s.datagramLayer() == nil) {
		return errDatagramNotEnabled
	}
	if !slices.Contains(datagramFamilies[:], dtype) {
		return errors.New("expected file_transfer, delivery_receipt, dm_control, dm_recovery or dm")
	}
	next := make(map[domain.PeerIdentity]time.Time, len(peers))
	for _, peer := range peers {
		if peer.IsZero() || s.isSelfIdentity(peer) {
			return errors.New("datagram selection requires a non-local identity")
		}
		if _, ok := next[peer]; ok {
			return errors.New("duplicate datagram peer")
		}
		next[peer] = time.Time{}
	}
	// Snapshot before taking the selection lock. Never retain identifiers
	// from removed lists beyond the bounded set of direct sessions.
	direct := s.datagramSessionPeers()
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peers == nil {
		c.peers = make(map[domain.DType]map[domain.PeerIdentity]time.Time)
		c.deselected = make(map[domain.DType]map[domain.PeerIdentity]time.Time)
	}
	// Replacing a selection must not erase a queued handoff before its retry.
	keep := make(map[domain.PeerIdentity]time.Time)
	for peer := range next {
		if failed, ok := c.peers[dtype][peer]; ok {
			next[peer] = failed
		} else {
			next[peer] = c.deselected[dtype][peer]
		}
	}
	for peer := range direct {
		if _, selected := next[peer]; selected {
			continue
		}
		if failed, ok := c.peers[dtype][peer]; ok && !failed.IsZero() {
			keep[peer] = failed
		} else if failed, ok := c.deselected[dtype][peer]; ok {
			keep[peer] = failed
		}
	}
	c.deselected[dtype] = keep
	if dtype == domain.DTypeFileTransfer {
		s.replaceFileDatagramPeers(next)
	}
	c.peers[dtype] = next
	return nil
}

func (s *Service) datagramSessionPeers() map[domain.PeerIdentity]struct{} {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	out := make(map[domain.PeerIdentity]struct{}, len(s.sessions))
	for _, session := range s.sessions {
		if session != nil {
			out[session.peerIdentity] = struct{}{}
		}
	}
	s.forEachInboundConnLocked(func(info connInfo) bool {
		out[info.identity] = struct{}{}
		return true
	})
	return out
}

func (s *Service) preferDatagram(peer domain.PeerIdentity, dtype domain.DType) bool {
	layer := s.datagramLayer()
	if layer == nil {
		return false
	}
	return s.confirmDatagramChoice(layer, peer, dtype, true)
}

// A passive diagnostic must not turn a stale record into a network request.
func (s *Service) confirmDatagramChoice(layer *datagramLayer, peer domain.PeerIdentity, dtype domain.DType, active bool) bool {
	supported, stale := s.checkDatagramChoice(layer, peer, dtype, active)
	if active && stale {
		s.refreshDatagramSupport(peer, dtype)
	}
	return supported
}

// Keep checking and accounting independent of when the caller can spend a
// lookup on refreshing evidence. An unselected destination never needs one.
func (s *Service) checkDatagramChoice(layer *datagramLayer, peer domain.PeerIdentity, dtype domain.DType, active bool) (supported, stale bool) {
	c := &s.datagramChoices
	c.mu.Lock()
	after, selected := c.peers[dtype][peer]
	c.mu.Unlock()
	if !selected {
		return false, false
	}

	evidence := s.inspectDatagramSupport(layer.network, peer, dtype, after, time.Now())
	declined := evidence.state == supportSessionUnsupported
	supports := evidence.state == supportConfirmed

	c.mu.Lock()
	if current, ok := c.peers[dtype][peer]; !ok || !current.Equal(after) {
		c.mu.Unlock()
		return false, false
	}
	declinedAt := time.Now()
	if !supports && active {
		if declined {
			c.peers[dtype][peer] = declinedAt
		}
		count := c.stats[dtype]
		count.Unconfirmed++
		c.storeLocked(dtype, count)
	}
	c.mu.Unlock()
	if active && declined {
		s.revokeDatagramProof(peer, dtype, declinedAt)
	}
	return supports, !evidence.fresh()
}

// InvalidateDatagramSupport fences a failed attempt for a single selected
// family. Only a new direct session or newer proof may enable it again.
func (s *Service) InvalidateDatagramSupport(peer domain.PeerIdentity, dtype domain.DType) {
	c := &s.datagramChoices
	c.mu.Lock()
	_, selected := c.peers[dtype][peer]
	now := time.Now()
	if selected {
		c.peers[dtype][peer] = now
	}
	c.mu.Unlock()
	if selected {
		s.revokeDatagramProof(peer, dtype, now)
	}
}

func (s *Service) revokeDisconnectedDatagrams(peer domain.PeerIdentity) {
	c := &s.datagramChoices
	c.mu.Lock()
	now := time.Now()
	for _, disabled := range c.deselected {
		delete(disabled, peer)
	}
	for _, peers := range c.peers {
		if _, ok := peers[peer]; ok {
			peers[peer] = now
		}
	}
	c.mu.Unlock()
	s.revokeDatagramProof(peer, "", now)
}

func (c *datagramSelection) storeLocked(dtype domain.DType, count transportCounters) {
	if c.stats == nil {
		c.stats = make(map[domain.DType]transportCounters)
	}
	c.stats[dtype] = count
}

// Only definitive refusals permit an immediate second transport. A failed
// write may have reached the destination. Leave recovery to the owner.
func (s *Service) datagramFallback(dtype domain.DType, outcome datagram.SendOutcomeKind) bool {
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.stats[dtype]
	fallback := false
	switch outcome {
	case datagram.SendQueued:
		count.Queued++
	case datagram.SendNoRoute:
		count.NoRoute++
		fallback = true
	case datagram.SendRejected:
		count.Rejected++
		fallback = true
	default:
		count.Failed++
	}
	c.storeLocked(dtype, count)
	return fallback
}

// A local preparation error precedes any datagram attempt. Otherwise
// count only the first retry after the corresponding handoff.
func (s *Service) noteDMFallback(previous dmPaths) {
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.stats[domain.DTypeDM]
	switch {
	case previous&dmViaDatagram == 0:
		count.Prepare++
	case previous&dmViaUncertain != 0:
		count.Uncertain++
	default:
		count.NoReceipt++
	}
	c.storeLocked(domain.DTypeDM, count)
}

func (s *Service) datagramSelectionStats() map[domain.DType]transportCounters {
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[domain.DType]transportCounters, len(datagramFamilies))
	for _, dtype := range datagramFamilies {
		count := c.stats[dtype]
		count.Selected = len(c.peers[dtype])
		out[dtype] = count
	}
	return out
}
