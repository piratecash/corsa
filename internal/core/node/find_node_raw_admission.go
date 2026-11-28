package node

import (
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/findnode"
)

// One token is one second of fixed-point credit. Numbers are the existing
// request budget; node burst32 is the explicit one-second-credit implementation
// convention, not an additional rolling-window or availability guarantee.
const findNodeRawToken = time.Second
const findNodeRawSessionRate = 4
const findNodeRawSessionBurst = 16
const findNodeRawNodeRate = 32
const findNodeRawNodeBurst = 32

type findNodeRawBucket struct {
	at, credits time.Duration
	initialized bool
}

// A value trial only; the caller commits both buckets or neither. Saturation
// before multiplication prevents overflow. Caller refuses stale received points;
// the actual admission never refills from another session or refreshes a point.
func (b findNodeRawBucket) trial(at time.Duration, rate, burst int64) findNodeRawBucket {
	capacity := time.Duration(burst) * findNodeRawToken
	if !b.initialized {
		return findNodeRawBucket{at: at, credits: capacity, initialized: true}
	}
	at = max(at, b.at)
	delta := at - b.at
	missing := capacity - b.credits
	if delta >= time.Duration((int64(missing)+rate-1)/rate) {
		b.credits = capacity
	} else {
		b.credits += delta * time.Duration(rate)
	}
	b.at = at
	return b
}

// The service-owned adapter holds the node bucket. Per-session credits live
// on the original published F1 binding, never an ephemeral owner handle/map.
// Lock order: peerMu.R -> original common.mu -> this LEAF mu. No callback,
// clock sample, parser, registry scan, crypto, channel or I/O under the leaf.
type findNodeRawAdmission struct {
	mu   sync.Mutex
	node findNodeRawBucket
}

// Both generic read/command budgets and one-shot strict request take precede
// this seam. Answers return on their original branch before it. Exhaustion is
// a quiet pre-admission refusal, not a connection/ban/health violation, nor an
// accepted round/calendar reservation. Ordinary Off never calls it.
func (s *Service) admitOwnedFindNodeRaw(ingress ownedFindNodeIngress) error {
	c := ingress.capture
	owner := ingress.transport
	if s == nil || s.bridgeCapture == nil || c != s.bridgeCapture || owner == nil || owner.life == nil ||
		s.localFindNodeRole == findNodeRoleOff || !c.consumer.Matches(ingress.stamp, ingress.received) || ingress.received.Elapsed() < 0 {
		return findnode.ErrUnauthenticated
	}
	if s.runCtx == nil || s.findNode == nil || s.findNode.owned == nil {
		return findnode.ErrInvalid
	}
	if err := s.runCtx.Err(); err != nil {
		return err
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	current, found, err := s.collectOwnedFindNodeRawMemberLocked(s.runCtx, owner.id)
	if err != nil {
		return err
	}
	if !found || current != ingress.source {
		return findnode.ErrUnauthenticated
	}
	life := owner.life
	life.mu.Lock()
	defer life.mu.Unlock()
	b := life.findNode
	if !owner.matchesTransportLocked(s, owner.id) || b == nil || !b.published || b.session != ingress.source {
		return findnode.ErrUnauthenticated
	}
	budget := &s.findNode.owned.rawRequests
	budget.mu.Lock()
	defer budget.mu.Unlock()
	// Different sessions may reach this leaf out of receive order. Refuse an
	// old point before debit; it must not borrow tokens from a later arrival.
	// This is conservative pre-admission, not a guarantee of fair raw slots.
	at := ingress.received.Elapsed()
	if at < budget.node.at || at < b.rawRequests.at {
		return findnode.ErrBudget
	}
	node := budget.node.trial(at, findNodeRawNodeRate, findNodeRawNodeBurst)
	session := b.rawRequests.trial(at, findNodeRawSessionRate, findNodeRawSessionBurst)
	if node.credits < findNodeRawToken || session.credits < findNodeRawToken {
		return findnode.ErrBudget
	}
	node.credits -= findNodeRawToken
	session.credits -= findNodeRawToken
	budget.node = node
	b.rawRequests = session
	return nil
}
