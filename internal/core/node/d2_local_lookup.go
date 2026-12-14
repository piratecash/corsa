package node

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"math/bits"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

var (
	errD2NoNeighbor = errors.New("D2 lookup: no eligible connected neighbor")
	errD2Busy       = errors.New("D2 lookup: request budget exhausted")
)

type localD2Lookup struct {
	xorRelay          bool
	loopbackDiscovery bool
	publicDiscovery   bool
	discovery         d2Discovery
	allowlist         []domain.PeerIdentity
	mu                sync.Mutex
	pending           map[domain.FindNodeRequestID]*localD2Request
	starts            [3]time.Time
	relayStarts       [2]time.Time
}
type localD2Link struct {
	life *proofTransportLifetime
	core *netcore.NetCore
}
type localD2Request struct {
	relayed bool
	next    localD2Link
	request protocol.FindNodeRequest
	reply   chan protocol.FindNodeAnswer
}

func d2Loopback(address string) bool {
	addr, err := netip.ParseAddrPort(address)
	return err == nil && addr.Addr().IsLoopback() && addr.Addr().Zone() == ""
}

// XOR distances are unsigned big-endian 160-bit integers.
func d2Closer(a, b, target domain.PeerIdentity) bool {
	for i := range target {
		if a[i] != b[i] {
			return a[i]^target[i] < b[i]^target[i]
		}
	}
	return false
}

func (d *localD2Lookup) permits(id domain.PeerIdentity) bool {
	return !id.IsZero() && (len(d.allowlist) == 0 || slices.Contains(d.allowlist, id))
}

// Callers provide the identity and connection from the same captured F1 session.
func (s *Service) d2LocalLink(id domain.PeerIdentity, connID domain.ConnID) localD2Link {
	if !s.localD2.permits(id) {
		return localD2Link{}
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	entry := s.connEntryByIDLocked(connID)
	info, ok := snapshotEntryLocked(connID, entry)
	if !ok || info.identity != id || (!s.localD2.xorRelay && !d2Loopback(info.remoteAddr)) {
		return localD2Link{}
	}
	return localD2Link{entry.common, entry.core}
}

const d2NoBucket = -1

// Non-identical identities share a bucket when their first differing bit
// relative to self is the same. Each local bucket retains two distinct peers.
func d2Bucket(self, peer domain.PeerIdentity) int {
	for i := range self {
		if delta := self[i] ^ peer[i]; delta != 0 {
			return 8*i + bits.LeadingZeros8(delta)
		}
	}
	return d2NoBucket
}

type d2Peer struct {
	id   domain.PeerIdentity
	link localD2Link
}

type d2BucketPeers [2]d2Peer

func (b *d2BucketPeers) offer(peer d2Peer, self domain.PeerIdentity) {
	for i, current := range b {
		if current.id == peer.id {
			// Pick the same original connection regardless of registry order.
			if peer.link.core.ConnID() < current.link.core.ConnID() {
				b[i] = peer
			}
			return
		}
		if current.id.IsZero() || d2Closer(peer.id, current.id, self) {
			copy(b[i+1:], b[i:])
			b[i] = peer
			return
		}
	}
}

// peerMu is held throughout the selection. A registry row alone does not
// establish eligibility: require the published original and its signed R bit.
func (s *Service) d2Neighbor(info connInfo, now time.Time, required domain.Capability) (localD2Link, bool) {
	if (!s.localD2.xorRelay && !d2Loopback(info.remoteAddr)) || !s.localD2.permits(info.identity) || !info.HasCapability(required) ||
		!s.peerHealthAcceptsOutboundFramesLocked(s.health[s.resolveHealthAddress(info.address)], now) {
		return localD2Link{}, false
	}
	link := s.localD2ResponderLinkLocked(info, required)
	if link.core == nil {
		return localD2Link{}, false
	}
	member, ok, err := s.collectOwnedFindNodeRawMemberLocked(s.runCtx, info.id)
	if err != nil || !ok || member.Identity() != info.identity {
		return localD2Link{}, false
	}
	return link, true
}

// Build the occupied buckets from current links on demand. Losing a connection
// frees its slot on the next lookup without a second registry or a repair timer.
func (s *Service) d2NextHop(from, target domain.PeerIdentity) d2Peer {
	self := domain.PeerIdentityFromWire(s.identity.Address)
	buckets := make(map[int]d2BucketPeers)
	var exact d2Peer
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	now := time.Now()
	s.forEachConnLocked(func(info connInfo) bool {
		index := d2Bucket(self, info.identity)
		if index < 0 {
			return true
		}
		required := domain.CapOverlayResponderV1
		if s.localD2.xorRelay && info.identity != target {
			required = domain.CapOverlayXORRelayV1
		}
		link, ok := s.d2Neighbor(info, now, required)
		if !ok {
			return true
		}
		peer := d2Peer{info.identity, link}
		if peer.id == target && peer.id != from {
			if exact.id.IsZero() || info.id < exact.link.core.ConnID() {
				exact = peer
			}
			return true
		}
		bucket := buckets[index]
		bucket.offer(peer, self)
		buckets[index] = bucket
		return true
	})
	if !exact.id.IsZero() {
		return exact
	}
	var best d2Peer
	for _, bucket := range buckets {
		for _, peer := range bucket {
			if peer.id.IsZero() || peer.id == from || (!from.IsZero() && !d2Closer(peer.id, self, target)) {
				continue
			}
			if best.id.IsZero() || d2Closer(peer.id, best.id, target) {
				best = peer
			}
		}
	}
	return best
}

// The caller holds mu. Relays share both global bounds but cannot take
// the last local slot, even if a pending request outlives the time window.
func (d *localD2Lookup) hasBudget(now time.Time, relay bool) bool {
	const window = 30 * time.Second
	if len(d.pending) >= len(d.starts) || now.Sub(d.starts[0]) < window {
		return false
	}
	if !relay {
		return true
	}
	if now.Sub(d.relayStarts[0]) < window {
		return false
	}
	n := 0
	for _, q := range d.pending {
		if q.relayed {
			n++
		}
	}
	return n < len(d.relayStarts)
}

// Charge successful sends only. Finishing a request releases concurrency
// but never refunds its start in either rolling window.
func (d *localD2Lookup) recordStart(now time.Time, relay bool) {
	copy(d.starts[:], d.starts[1:])
	d.starts[len(d.starts)-1] = now
	if relay {
		copy(d.relayStarts[:], d.relayStarts[1:])
		d.relayStarts[len(d.relayStarts)-1] = now
	}
}

func (s *Service) startLocalD2(ctx context.Context, from domain.PeerIdentity, request protocol.FindNodeRequest) (*localD2Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	neighbor := s.d2NextHop(from, request.Target)
	if neighbor.id.IsZero() {
		return nil, errD2NoNeighbor
	}
	next := neighbor.link
	// A fresh envelope ID at every hop. The challenge and target stay intact.
	var alias [8]byte
	if _, err := rand.Read(alias[:]); err != nil {
		return nil, err
	}
	request.ID = domain.FindNodeRequestID(binary.BigEndian.Uint64(alias[:]))
	frame, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		return nil, err
	}
	d := s.localD2
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	relay := !from.IsZero()
	if d.pending[request.ID] != nil || !d.hasBudget(now, relay) {
		return nil, errD2Busy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := &localD2Request{relayed: relay, next: next, request: request, reply: make(chan protocol.FindNodeAnswer, 1)}
	if status := next.core.SendRaw(append(frame, '\n')); status != netcore.SendOK {
		return nil, netcore.SendStatusToError(status)
	}
	d.recordStart(now, relay)
	d.pending[request.ID] = q
	return q, nil
}

func (d *localD2Lookup) accept(life *proofTransportLifetime, wire string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pending) == 0 {
		return false
	}
	answer, err := protocol.ParseFindNodeAnswer([]byte(wire))
	if err != nil {
		return false
	}
	q := d.pending[answer.ID]
	if q == nil || q.next.life != life || protocol.VerifyFindNodeAnswer(answer, q.request, domain.NetworkID(networkName)) != nil {
		return false
	}
	select {
	case q.reply <- answer:
	default:
	}
	return true
}

func (d *localD2Lookup) finish(q *localD2Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.pending, q.request.ID)
}

func (s *Service) awaitLocalD2(ctx context.Context, q *localD2Request, upstream <-chan struct{}) (protocol.FindNodeAnswer, error) {
	defer s.localD2.finish(q)
	select {
	case answer := <-q.reply:
		if err := ctx.Err(); err != nil {
			return protocol.FindNodeAnswer{}, err
		}
		return answer, nil
	case <-ctx.Done():
		return protocol.FindNodeAnswer{}, ctx.Err()
	case <-s.runCtx.Done():
		return protocol.FindNodeAnswer{}, s.runCtx.Err()
	case <-q.next.core.WriterDone():
		return protocol.FindNodeAnswer{}, errD2NoNeighbor
	case <-upstream:
		return protocol.FindNodeAnswer{}, errD2NoNeighbor
	}
}

// LocalD2Result retains the original challenge so callers can recheck T's signature.
type LocalD2Result struct {
	Request protocol.FindNodeRequest
	Answer  protocol.FindNodeAnswer
}

// LookupLocalD2 verifies the target signature against the initiator's fresh
// challenge on the same connection that carried the outgoing request.
func (s *Service) LookupLocalD2(ctx context.Context, target domain.PeerIdentity) (LocalD2Result, error) {
	if s.localD2 == nil || target.IsZero() || s.isSelfIdentity(target) {
		return LocalD2Result{}, errD2NoNeighbor
	}
	ctx, cancel := context.WithTimeout(ctx, peerRequestTimeout)
	defer cancel()
	request := protocol.FindNodeRequest{Target: target}
	if _, err := rand.Read(request.Challenge[:]); err != nil {
		return LocalD2Result{}, err
	}
	q, err := s.startLocalD2(ctx, domain.PeerIdentity{}, request)
	if err != nil {
		return LocalD2Result{}, err
	}
	answer, err := s.awaitLocalD2(ctx, q, nil)
	if err != nil {
		return LocalD2Result{}, err
	}
	return LocalD2Result{Request: q.request, Answer: answer}, nil
}

func (s *Service) relayLocalD2(from domain.PeerIdentity, upstream *netcore.NetCore, request protocol.FindNodeRequest) error {
	if from == request.Target {
		return errD2NoNeighbor
	}
	ctx, cancel := context.WithTimeout(s.runCtx, peerRequestTimeout)
	q, err := s.startLocalD2(ctx, from, request)
	if err != nil {
		cancel()
		return err
	}
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer cancel()
		answer, err := s.awaitLocalD2(ctx, q, upstream.WriterDone())
		if err != nil {
			return
		}
		answer.ID = request.ID
		wire, err := protocol.MarshalFindNodeAnswer(answer)
		if err == nil {
			upstream.SendRaw(append(wire, '\n'))
		}
	}) {
		cancel()
		s.localD2.finish(q)
		return context.Canceled
	}
	return nil
}
