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
	"sync/atomic"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
)

var (
	errD2NoNeighbor = errors.New("D2 lookup: no eligible connected neighbor")
	errD2Busy       = errors.New("D2 lookup: request budget exhausted")
	errD2MeshReady  = errors.New("D2 lookup: mesh route available after grace period")
)

type localD2Lookup struct {
	xorRelay          bool
	loopbackDiscovery bool
	publicDiscovery   bool
	discovery         d2Discovery
	delivery          d4Delivery
	allowlist         []domain.PeerIdentity
	mu                sync.Mutex
	pending           map[domain.FindNodeRequestID]*localD2Request
	starts            [3]time.Time
	// Two relay starts per half minute bound the entire minute to four.
	relayStarts [4]*d2RelayStart
}

type d2RelayStart struct {
	at         time.Time
	from       domain.PeerIdentity
	target     domain.PeerIdentity
	delivery   bool
	nextClosed <-chan struct{}
	exchanged  atomic.Bool // updated by the verified D4 path, under its own lock
}

// A lost next hop may be replaced immediately. For a live path the only
// continuation is another D4 operation after traffic in both directions.
// Relays cannot read TLS, so this is not proof of a successful key fetch.
func (r *d2RelayStart) permitsFollowup(next *d2RelayStart) bool {
	if r.target != next.target || r.delivery != next.delivery {
		return false
	}
	select {
	case <-r.nextClosed:
		return true
	default:
		return r.delivery && r.exchanged.Load()
	}
}

type localD2Link struct {
	mainnet bool
	life    *proofTransportLifetime
	core    *netcore.NetCore
}
type localD2Request struct {
	relay    *d2RelayStart
	neighbor domain.PeerIdentity
	next     localD2Link
	request  protocol.FindNodeRequest
	reply    chan protocol.FindNodeAnswer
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
// establish eligibility: require the published original and signed peer capabilities.
func (s *Service) d2Neighbor(info connInfo, now time.Time, negotiated domain.Capability, signed ...domain.Capability) (localD2Link, bool) {
	if (!s.dhtPrimary() && !d2Loopback(info.remoteAddr)) || !s.localD2.permits(info.identity) || !info.HasCapability(negotiated) ||
		!s.peerHealthAcceptsOutboundFramesLocked(s.health[s.resolveHealthAddress(info.address)], now) {
		return localD2Link{}, false
	}
	entry := s.connEntryByIDLocked(info.id)
	if entry == nil || entry.common == nil || !s.signedOverlayLocked(info, negotiated, signed...) {
		return localD2Link{}, false
	}
	member, ok, err := s.collectOwnedFindNodeRawMemberLocked(s.runCtx, info.id)
	if err != nil || !ok || member.Identity() != info.identity {
		return localD2Link{}, false
	}
	return localD2Link{life: entry.common, core: entry.core, mainnet: member.Mainnet()}, true
}

// Build the occupied buckets from current links on demand. Losing a connection
// frees its slot on the next lookup without a second registry or a repair timer.
func (s *Service) d2NextHop(from, target domain.PeerIdentity) d2Peer {
	return s.d2Select(from, target, domain.PeerIdentity{}, false)
}

func (s *Service) d2Select(from, target, exclude domain.PeerIdentity, delivery bool) d2Peer {
	self := domain.PeerIdentityFromWire(s.identity.Address)
	// F1 and DM are symmetric. A light origin checks the next hop's
	// signed relay role without advertising that role itself.
	negotiated := domain.CapOverlayFindNodeV1
	var endpointCaps, relayCaps []domain.Capability
	if !s.dhtPrimary() {
		negotiated = domain.CapOverlayResponderV1
	} else {
		relayCaps = []domain.Capability{domain.CapOverlayResponderV1, domain.CapOverlayXORRelayV1}
		if delivery {
			negotiated = domain.CapOverlayDMV1
			endpointCaps = []domain.Capability{domain.CapOverlayFindNodeV1}
			relayCaps = append(relayCaps, endpointCaps...)
		}
	}
	buckets := make(map[int]d2BucketPeers)
	var exact d2Peer
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	now := time.Now()
	s.forEachConnLocked(func(info connInfo) bool {
		index := d2Bucket(self, info.identity)
		if index < 0 || info.identity == exclude {
			return true
		}
		signed := relayCaps
		if info.identity == target {
			signed = endpointCaps
		}
		link, ok := s.d2Neighbor(info, now, negotiated, signed...)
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
func (d *localD2Lookup) hasBudget(now time.Time, relay *d2RelayStart) bool {
	const window = 30 * time.Second
	if len(d.pending) >= len(d.starts) || now.Sub(d.starts[0]) < window {
		return false
	}
	if relay == nil {
		return true
	}
	active, recent, same := 0, 0, 0
	for _, q := range d.pending {
		if q.relay != nil {
			active++
		}
	}
	for _, prev := range d.relayStarts {
		if prev == nil || now.Sub(prev.at) >= time.Minute {
			continue
		}
		if prev.from == relay.from {
			same++
		}
		if now.Sub(prev.at) >= window {
			continue
		}
		recent++
		// Both starts of a first contact cost the peer its entire minute.
		if d.xorRelay && prev.from == relay.from && !prev.permitsFollowup(relay) {
			return false
		}
	}
	return active < 2 && recent < 2 && same < 2
}

// Charge successful sends only. Finishing a request releases concurrency
// but never refunds its start in either rolling window.
func (d *localD2Lookup) recordStart(now time.Time, relay *d2RelayStart) {
	copy(d.starts[:], d.starts[1:])
	d.starts[len(d.starts)-1] = now
	if relay != nil {
		relay.at = now
		copy(d.relayStarts[:], d.relayStarts[1:])
		d.relayStarts[len(d.relayStarts)-1] = relay
	}
}

func (s *Service) startLocalD2(ctx context.Context, from domain.PeerIdentity, request protocol.FindNodeRequest) (*localD2Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.startD2Via(ctx, from, request, domain.PeerIdentity{}, false)
}

func (s *Service) startD2Via(ctx context.Context, from domain.PeerIdentity, request protocol.FindNodeRequest, exclude domain.PeerIdentity, delivery bool) (*localD2Request, error) {
	if !from.IsZero() && s.lightDHT() {
		return nil, errD2NoNeighbor
	}
	neighbor := s.d2Select(from, request.Target, exclude, delivery)
	if neighbor.id.IsZero() {
		return nil, errD2NoNeighbor
	}
	next := neighbor.link
	if !next.mainnet {
		return nil, errD2NoNeighbor
	}
	if from.IsZero() {
		request.Mainnet = true
	}
	// A fresh envelope ID at every hop. The challenge and target stay intact.
	var alias [8]byte
	if _, err := rand.Read(alias[:]); err != nil {
		return nil, err
	}
	request.ID = domain.FindNodeRequestID(binary.BigEndian.Uint64(alias[:]))
	if delivery {
		request.ID = request.ID&^d4Mask | d4Prefix
	} else if request.ID&d4Mask == d4Prefix {
		request.ID ^= 1 << 63
	}
	frame, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		return nil, err
	}
	d := s.localD2
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	var relay *d2RelayStart
	if !from.IsZero() {
		relay = &d2RelayStart{from: from, target: request.Target, delivery: delivery, nextClosed: next.core.WriterDone()}
	}
	if d.pending[request.ID] != nil || !d.hasBudget(now, relay) {
		return nil, errD2Busy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := &localD2Request{neighbor: neighbor.id, relay: relay, next: next, request: request, reply: make(chan protocol.FindNodeAnswer, 1)}
	if status := next.core.SendRawDHT(append(frame, '\n')); status != netcore.SendOK {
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
	if q == nil || q.next.life != life {
		return false
	}
	if protocol.VerifyFindNodeAnswer(answer, q.request, networkName) != nil {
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

// An older relay can silently stop FIND_NODE at a local XOR minimum.
// Give D4 a head start, then check for a usable alternative even if its
// route was still converging at launch. No parallel application writes.
const (
	d4MeshGrace = time.Second
	d4MeshPoll  = 250 * time.Millisecond
)

// Both light and Full origins can need a route their neighbor has
// learned but has not announced yet. Transit lookups have no mesh poll.
func (s *Service) queryMissingMeshRoute(target domain.PeerIdentity, now, next time.Time) time.Time {
	if s.dhtPrimary() && s.routingTable != nil && !now.Before(next) && len(s.routingTable.Lookup(target)) == 0 {
		s.triggerRouteQueryAsync(target)
		return now.Add(routing.DefaultTriggerMinSpacing)
	}
	return next
}

func (s *Service) awaitLocalD2(ctx context.Context, q *localD2Request, upstream <-chan struct{}, meshReady func() bool) (protocol.FindNodeAnswer, error) {
	defer s.localD2.finish(q)
	var check <-chan time.Time
	var nextQuery time.Time
	var timer *time.Timer
	if meshReady != nil {
		timer = time.NewTimer(d4MeshGrace)
		defer timer.Stop()
		check = timer.C
	}
	for {
		select {
		case now := <-check:
			if ctx.Err() != nil || s.runCtx.Err() != nil {
				continue
			}
			if meshReady() {
				return protocol.FindNodeAnswer{}, errD2MeshReady
			}
			nextQuery = s.queryMissingMeshRoute(q.request.Target, now, nextQuery)
			// A route reply need not wait for another full grace period.
			timer.Reset(d4MeshPoll)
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
	result, _, _, err := s.lookupD2(ctx, target, false, 2, nil)
	return result, err
}

// Only the origin retries. Each attempt pays for its own start and uses
// independent challenge material within the original caller's deadline.
func (s *Service) lookupD2(ctx context.Context, target domain.PeerIdentity, delivery bool, attempts int, meshReady func() bool) (LocalD2Result, localD2Link, [32]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, peerRequestTimeout)
	defer cancel()
	started := time.Now()
	var exclude domain.PeerIdentity
	var last error
	for attempt := range attempts {
		var secret [32]byte
		rand.Read(secret[:])
		request := protocol.FindNodeRequest{Target: target, Challenge: secret}
		if delivery {
			request.Challenge = d4Challenge(secret)
		}
		q, err := s.startD2Via(ctx, domain.PeerIdentity{}, request, exclude, delivery)
		if err != nil {
			if last == nil || !errors.Is(err, errD2NoNeighbor) {
				last = err
			}
			break
		}
		// Let a lone neighbor use the full deadline. Only split it
		// when there is another eligible first hop to try.
		window := peerRequestTimeout
		if attempt+1 < attempts && !s.d2Select(domain.PeerIdentity{}, target, q.neighbor, delivery).id.IsZero() {
			window /= 2
		}
		wait, stop := context.WithTimeout(ctx, window)
		answer, err := s.awaitLocalD2(wait, q, nil, meshReady)
		stop()
		if err == nil {
			s.dht.recordLookup(started, true)
			return LocalD2Result{Request: q.request, Answer: answer}, q.next, secret, nil
		}
		last = err
		if ctx.Err() != nil {
			last = ctx.Err()
			break
		}
		if errors.Is(err, errD2MeshReady) {
			// This is the delivery lookup deadline across all first hops.
			// Leave the caller's context live to dispatch the original frame.
			last = context.DeadlineExceeded
			break
		}
		exclude = q.neighbor
	}
	s.dht.recordLookup(started, false)
	return LocalD2Result{}, localD2Link{}, [32]byte{}, last
}

func (s *Service) relayLocalD2(from domain.PeerIdentity, upstream *netcore.NetCore, request protocol.FindNodeRequest, delivery bool) error {
	if from == request.Target {
		return errD2NoNeighbor
	}
	ctx, cancel := context.WithTimeout(s.runCtx, peerRequestTimeout)
	q, err := s.startD2Via(ctx, from, request, domain.PeerIdentity{}, delivery)
	if err != nil {
		cancel()
		return err
	}
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer cancel()
		answer, err := s.awaitLocalD2(ctx, q, upstream.WriterDone(), nil)
		if err != nil {
			return
		}
		if delivery && !s.d4Reserve(&d4Path{request: request, up: upstream, down: q.next.core, relay: q.relay}) {
			return
		}
		answer.ID = request.ID
		wire, err := protocol.MarshalFindNodeAnswer(answer)
		if err == nil {
			upstream.SendRawDHT(append(wire, '\n'))
		}
	}) {
		cancel()
		s.localD2.finish(q)
		return context.Canceled
	}
	return nil
}
