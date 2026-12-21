package node

import (
	"errors"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
)

// Only local choices live here. A peer can advertise support, never opt in.
// File transfers keep their selection together with per-file stall state.
type datagramSelection struct {
	mu    sync.Mutex
	peers map[domain.DType]map[domain.PeerIdentity]struct{}
	stats map[domain.DType]transportCounters
}

type transportCounters struct {
	Selected    int    `json:"selected_peers"`
	Unconfirmed uint64 `json:"unconfirmed"`
	Queued      uint64 `json:"queued"`
	NoRoute     uint64 `json:"fallback_no_route"`
	Rejected    uint64 `json:"fallback_rejected"`
	Failed      uint64 `json:"failed"`
}

// SetDatagramPeers atomically replaces one explicit, process-local list.
// An empty list restores receive-only for that family. DMControl applies
// only to deletions, never to reactions or unsupported-command responses.
func (s *Service) SetDatagramPeers(dtype domain.DType, peers ...domain.PeerIdentity) error {
	if s == nil || s.identity == nil || (len(peers) != 0 && s.datagramLayer() == nil) {
		return errDatagramNotEnabled
	}
	switch dtype {
	case domain.DTypeFileTransfer, domain.DTypeDeliveryReceipt, domain.DTypeDMControl:
	default:
		return errors.New("expected file_transfer, delivery_receipt or dm_control")
	}
	next := make(map[domain.PeerIdentity]struct{}, len(peers))
	for _, peer := range peers {
		if peer.IsZero() || s.isSelfIdentity(peer) {
			return errors.New("datagram selection requires a non-local identity")
		}
		if _, ok := next[peer]; ok {
			return errors.New("duplicate datagram peer")
		}
		next[peer] = struct{}{}
	}
	if dtype == domain.DTypeFileTransfer {
		s.replaceFileDatagramPeers(next)
		return nil
	}
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peers == nil {
		c.peers = make(map[domain.DType]map[domain.PeerIdentity]struct{})
	}
	c.peers[dtype] = next
	return nil
}

func (s *Service) preferDatagram(peer domain.PeerIdentity, dtype domain.DType) bool {
	layer := s.datagramLayer()
	if layer == nil {
		return false
	}
	if dtype == domain.DTypeFileTransfer {
		return s.fileCanary(layer, peer) != nil
	}
	c := &s.datagramChoices
	c.mu.Lock()
	_, selected := c.peers[dtype][peer]
	c.mu.Unlock()
	return selected && s.confirmDatagramChoice(layer, peer, dtype, time.Time{})
}

func (s *Service) confirmDatagramChoice(layer *datagramLayer, peer domain.PeerIdentity, dtype domain.DType, after time.Time) bool {
	if s.datagramTypeConfirmed(layer, peer, dtype, after) {
		return true
	}
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	count := c.stats[dtype]
	count.Unconfirmed++
	c.storeLocked(dtype, count)
	return false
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

func (s *Service) datagramSelectionStats() map[domain.DType]transportCounters {
	f := &s.fileDatagrams
	f.mu.Lock()
	files := len(f.canary)
	f.mu.Unlock()
	c := &s.datagramChoices
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[domain.DType]transportCounters, 3)
	for _, dtype := range []domain.DType{domain.DTypeFileTransfer, domain.DTypeDeliveryReceipt, domain.DTypeDMControl} {
		count := c.stats[dtype]
		count.Selected = len(c.peers[dtype])
		if dtype == domain.DTypeFileTransfer {
			count.Selected = files
		}
		out[dtype] = count
	}
	return out
}
