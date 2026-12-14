package node

import (
	"crypto/rand"
	"encoding/hex"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// These frames are confined to the explicit loopback D2 service. A repair
// asks a connected peer for a bounded sample in a missing peer's XOR range.
// It carries neither the lookup target nor a list of the requester's peers.
const (
	d2SampleRequest  = "local_d2_sample"
	d2SampleReply    = "local_d2_sample_reply"
	d2SampleLimit    = 2
	d2SampleInterval = 5 * time.Second
	// First differing bit 0..7 covers 255/256 of uniformly distributed IDs.
	// Avoid sweeping 160 ranges (most would be empty) on every boot.
	d2StartupRanges = 8
)

type d2DialState uint8

const (
	d2DialPending d2DialState = iota
	d2DialMiss
	d2DialInRange
)

type d2Repair struct {
	lost, previous domain.PeerIdentity
	bucket         int
	// Guarded by discovery.mu. Only first-witness contacts are watched.
	dialOutcomes map[domain.PeerAddress]d2DialState
}

func (r *d2Repair) hasDial(state d2DialState) bool {
	for _, outcome := range r.dialOutcomes {
		if outcome == state {
			return true
		}
	}
	return false
}

type d2Sample struct {
	completed chan struct{}
	watch     *d2Repair
}

type d2Discovery struct {
	mu                  sync.Mutex
	requested, answered time.Time
	nextRequest         time.Time
	startupAfter        time.Time
	active              *d2Repair
	pending             []*d2Repair
	changed             chan struct{}
	result              *d2Sample
	nonce               string
	witness             domain.ConnID
}

// Start once, after publishing the first sampling-capable outbound session.
// Give normal bootstrap connections one interval to settle. A disconnect
// can wake the same worker immediately, even during this grace period.
func (s *Service) startD2Discovery() {
	if _, pinned := s.connectOnlyTarget(); pinned || s.runCtx.Err() != nil {
		return
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.startupAfter.IsZero() {
		return
	}
	d.startupAfter = time.Now().Add(d2SampleInterval)
	for bucket := range d2StartupRanges {
		s.queueD2RangeLocked(bucket, domain.PeerIdentity{})
	}
}

// Called after the peer lock is released. Egress pins and explicit identity
// lists describe closed topologies; discovery is for the automatic mode.
func (s *Service) discoverLocalD2(lost domain.PeerIdentity) {
	if lost.IsZero() || (!s.localD2.xorRelay && !s.cfg.AllowPrivatePeers) || len(s.localD2.allowlist) != 0 || s.runCtx.Err() != nil {
		return
	}
	if _, pinned := s.connectOnlyTarget(); pinned {
		return
	}
	bucket := d2Bucket(domain.PeerIdentityFromWire(s.identity.Address), lost)
	if bucket < 0 {
		return
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	defer d.mu.Unlock()
	s.queueD2RangeLocked(bucket, lost)
}

// An empty lost ID denotes startup work. Upgrade an unstarted range in
// place on disconnect. An in-flight query already covers that range.
func (s *Service) queueD2RangeLocked(bucket int, lost domain.PeerIdentity) {
	d := &s.localD2.discovery
	for _, repair := range d.pending {
		if repair.bucket == bucket && !repair.hasDial(d2DialInRange) {
			if repair.lost.IsZero() && !lost.IsZero() && repair != d.active {
				repair.lost = lost
				d.notify()
			}
			return
		}
	}
	if d.changed == nil {
		d.changed = make(chan struct{}, 1)
	}
	d.pending = append(d.pending, &d2Repair{lost: lost, bucket: bucket})
	d.notify()
	if len(d.pending) == 1 && !s.goOwnedRunWorker(s.runCtx.Done(), s.runLocalD2Repairs) {
		d.pending = nil
	}
}

// Repairs take priority over the initial sweep. Both use nextRequest.
func (d *d2Discovery) nextRangeLocked() (int, time.Time) {
	first := -1
	for i, r := range d.pending {
		if r.hasDial(d2DialPending) {
			continue
		}
		if !r.lost.IsZero() {
			return i, d.nextRequest
		}
		if first < 0 {
			first = i
		}
	}
	if d.startupAfter.After(d.nextRequest) {
		return first, d.startupAfter
	}
	return first, d.nextRequest
}

func (s *Service) runLocalD2Repairs() {
	d := &s.localD2.discovery
	d.mu.Lock()
	for len(d.pending) > 0 && s.runCtx.Err() == nil {
		d.pending = slices.DeleteFunc(d.pending, func(r *d2Repair) bool { return r.hasDial(d2DialInRange) })
		if len(d.pending) == 0 {
			break
		}
		// A candidate awaiting a CM slot must not block other ranges.
		i, earliest := d.nextRangeLocked()
		if i < 0 {
			d.mu.Unlock()
			select {
			case <-d.changed:
			case <-s.runCtx.Done():
			}
			d.mu.Lock()
			continue
		}
		if wait := time.Until(earliest); wait > 0 {
			d.mu.Unlock()
			select {
			case <-s.runCtx.Done():
			case <-d.changed:
			case <-time.After(wait):
			}
			d.mu.Lock()
			continue
		}
		repair := d.pending[i]
		d.active = repair
		d.mu.Unlock()
		witness := s.requestLocalD2Sample(repair)
		d.mu.Lock()
		d.active = nil
		d.pending = slices.Delete(d.pending, i, i+1)
		if repair.previous.IsZero() && !witness.IsZero() && !repair.hasDial(d2DialInRange) {
			// Give other waiting ranges their turn before the single retry.
			repair.previous = witness
			d.pending = append(d.pending, repair)
		}
	}
	d.pending = nil
	d.mu.Unlock()
}

// Wake the single worker when a range or a dial outcome becomes available.
func (d *d2Discovery) notify() {
	select {
	case d.changed <- struct{}{}:
	default:
	}
}

// Classify a published peer separately for each range watching this address.
func (d *d2Discovery) dialOutcome(addr domain.PeerAddress, peerBucket int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, repair := range d.pending {
		outcome := d2DialMiss
		if repair.bucket == peerBucket {
			outcome = d2DialInRange
		}
		if current, watching := repair.dialOutcomes[addr]; watching && current != outcome && current != d2DialInRange {
			repair.dialOutcomes[addr] = outcome
			d.notify()
		}
	}
}

// The original fixture uses responder sessions. A stock node repairs
// relay slots only, and exchanges samples only with upgraded relays.
func (s *Service) d2DiscoveryNeighbor(info connInfo, now time.Time, sampling bool) (localD2Link, bool) {
	if !d2Loopback(info.remoteAddr) {
		return localD2Link{}, false
	}
	required := domain.CapOverlayResponderV1
	if s.localD2.xorRelay {
		required = domain.CapOverlayXORRelayV1
		if sampling && !info.HasCapability(domain.CapLocalD2SampleV1) {
			return localD2Link{}, false
		}
	}
	return s.d2Neighbor(info, now, required)
}

// Connections and egress policy may have changed while this range waited.
func (s *Service) localD2SampleWitness(repair *d2Repair) d2Peer {
	self := domain.PeerIdentityFromWire(s.identity.Address)
	now := time.Now()
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	var residents d2BucketPeers
	s.forEachConnLocked(func(info connInfo) bool {
		if d2Bucket(self, info.identity) == repair.bucket {
			if link, ok := s.d2DiscoveryNeighbor(info, now, false); ok {
				residents.offer(d2Peer{info.identity, link}, self)
			}
		}
		return residents[len(residents)-1].id.IsZero()
	})
	if !residents[len(residents)-1].id.IsZero() {
		return d2Peer{}
	}
	for _, addr := range s.cfg.BootstrapPeers {
		peer := s.sessions[domain.PeerAddress(addr)]
		if peer == nil || peer.peerIdentity == repair.lost || peer.peerIdentity == repair.previous {
			continue
		}
		info, ok := s.connInfoByIDLocked(peer.connID)
		if !ok {
			continue
		}
		if link, eligible := s.d2DiscoveryNeighbor(info, now, true); eligible {
			return d2Peer{info.identity, link}
		}
	}
	// Prefer configured bootstraps. If none are available, ask one live
	// peer we dialled ourselves, choosing the one closest to the lost ID.
	var closest d2BucketPeers
	s.forEachConnLocked(func(info connInfo) bool {
		if info.dir == netcore.Outbound && info.identity != repair.lost && info.identity != repair.previous && info.identity != self {
			if link, ok := s.d2DiscoveryNeighbor(info, now, true); ok {
				reference := repair.lost
				if reference.IsZero() {
					reference = self
				}
				closest.offer(d2Peer{info.identity, link}, reference)
			}
		}
		return true
	})
	return closest[0]
}

// Return the identity tried so the queue can exclude it on a retry.
func (s *Service) requestLocalD2Sample(repair *d2Repair) domain.PeerIdentity {
	if _, pinned := s.connectOnlyTarget(); pinned || s.runCtx.Err() != nil {
		return domain.PeerIdentity{}
	}
	if repair.lost.IsZero() && s.connManager.ActiveCount() >= s.cfg.EffectiveMaxOutgoingPeers() {
		return domain.PeerIdentity{}
	}
	witness := s.localD2SampleWitness(repair)
	if witness.link.core == nil {
		return domain.PeerIdentity{}
	}
	var token [16]byte
	rand.Read(token[:])
	nonce := hex.EncodeToString(token[:])
	result := &d2Sample{completed: make(chan struct{})}
	if repair.previous.IsZero() {
		result.watch = repair
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	if s.runCtx.Err() != nil || repair.hasDial(d2DialInRange) {
		d.mu.Unlock()
		return domain.PeerIdentity{}
	}
	d.requested = time.Now()
	deadline := d.requested.Add(d2SampleInterval)
	d.nextRequest = deadline
	d.witness = witness.link.core.ConnID()
	d.nonce = nonce
	d.result = result
	sent := witness.link.core.Send(protocol.Frame{Type: d2SampleRequest, ID: nonce, Count: repair.bucket + 1, Limit: d2SampleLimit})
	d.mu.Unlock()

	if sent == netcore.SendOK {
		select {
		case <-result.completed:
		case <-time.After(time.Until(deadline)):
			// A timely reply can already be claimed by the reader while
			// candidate admission is finishing. Keep that outcome.
			d.mu.Lock()
			claimed := d.nonce == ""
			d.nonce = ""
			d.mu.Unlock()
			if claimed {
				select {
				case <-result.completed:
				case <-s.runCtx.Done():
				}
			}
		case <-s.runCtx.Done():
		}
	}
	d.mu.Lock()
	d.nonce = ""
	d.result = nil
	d.mu.Unlock()
	return witness.id
}

// Advertise only a loopback endpoint that this witness actually dialled and
// authenticated. An inbound socket's ephemeral source port is never offered.
func (s *Service) answerLocalD2Sample(source domain.ConnID, frame protocol.Frame) {
	bucket := frame.Count - 1
	if bucket < 0 || bucket >= 160 || len(frame.ID) != 32 || frame.Limit < 0 || frame.Limit > d2SampleLimit {
		return
	}
	if _, err := hex.DecodeString(frame.ID); err != nil {
		return
	}
	now := time.Now()
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	info, ok := s.connInfoByIDLocked(source)
	if !ok {
		return
	}
	in, ok := s.d2DiscoveryNeighbor(info, now, true)
	if !ok {
		return
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	if now.Sub(d.answered) < d2SampleInterval {
		d.mu.Unlock()
		return
	}
	d.answered = now
	d.mu.Unlock()
	// Older requesters omit Limit and only accept a single endpoint.
	limit := max(1, frame.Limit)
	type candidate struct {
		id   domain.PeerIdentity
		addr domain.PeerAddress
	}
	var best [d2SampleLimit]candidate
	s.forEachConnLocked(func(other connInfo) bool {
		if other.dir != netcore.Outbound || d2Bucket(info.identity, other.identity) != bucket || !d2Loopback(string(other.address)) {
			return true
		}
		if _, eligible := s.d2DiscoveryNeighbor(other, now, false); !eligible {
			return true
		}
		for i, current := range best[:limit] {
			if other.identity == current.id {
				if other.address < current.addr {
					best[i].addr = other.address
				}
				break
			}
			if current.id.IsZero() || d2Closer(other.identity, current.id, info.identity) {
				copy(best[i+1:limit], best[i:limit-1])
				best[i] = candidate{other.identity, other.address}
				break
			}
		}
		return true
	})
	var peers []string
	for _, peer := range best[:limit] {
		if !peer.id.IsZero() {
			peers = append(peers, string(peer.addr))
		}
	}
	if len(peers) > 0 || frame.Limit > 0 {
		in.core.Send(protocol.Frame{Type: d2SampleReply, ID: frame.ID, Peers: peers})
	}
}

// Validate the whole sample before consuming its single-use request.
func (d *d2Discovery) takeHints(connID domain.ConnID, frame protocol.Frame, now time.Time) ([]domain.PeerAddress, *d2Sample) {
	if len(frame.Peers) > d2SampleLimit {
		return nil, nil
	}
	var hints []domain.PeerAddress
	for _, raw := range frame.Peers {
		endpoint, err := netip.ParseAddrPort(raw)
		if err != nil || !endpoint.Addr().IsLoopback() || endpoint.Addr().Zone() != "" || endpoint.Port() == 0 {
			return nil, nil
		}
		address := domain.PeerAddress(netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port()).String())
		if slices.Contains(hints, address) {
			return nil, nil
		}
		hints = append(hints, address)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.nonce == "" || frame.ID != d.nonce || connID != d.witness || !now.Before(d.requested.Add(d2SampleInterval)) {
		return nil, nil
	}
	d.nonce = ""
	// The witness limits replies from receipt of the request. Waiting from
	// its reply also covers the transit time of the previous request.
	d.nextRequest = time.Now().Add(d2SampleInterval)
	return hints, d.result
}

func (s *Service) acceptLocalD2Sample(session *peerSession, frame protocol.Frame) {
	if session == nil || session.netCore == nil || !s.outboundControlFrameAllowed(session) {
		return
	}
	hints, result := s.localD2.discovery.takeHints(session.connID, frame, time.Now())
	if result == nil {
		return
	}
	defer close(result.completed)
	if len(hints) == 0 {
		return
	}
	if _, pinned := s.connectOnlyTarget(); pinned {
		return
	}
	// Recheck the very same published session. The hint only enters normal
	// candidate admission; an endpoint or a hint cannot authorize D2 routing.
	s.peerMu.RLock()
	info, found := s.connInfoByIDLocked(session.connID)
	var live bool
	if found {
		link, ok := s.d2DiscoveryNeighbor(info, time.Now(), true)
		live = ok && link.core == session.netCore
	}
	s.peerMu.RUnlock()
	if !live {
		return
	}
	// Register before admission exposes an address to the connection manager.
	d := &s.localD2.discovery
	if result.watch != nil {
		d.mu.Lock()
		result.watch.dialOutcomes = make(map[domain.PeerAddress]d2DialState, len(hints))
		for _, addr := range hints {
			result.watch.dialOutcomes[addr] = d2DialPending
		}
		d.mu.Unlock()
	}
	admitted := 0
	for _, endpoint := range hints {
		if s.addPeerAddress(endpoint, "", domain.PeerIdentity{}) {
			if s.localD2.xorRelay {
				s.peerProvider.allowD2LoopbackCandidate(endpoint)
			}
			admitted++
		} else if result.watch != nil {
			d.mu.Lock()
			delete(result.watch.dialOutcomes, endpoint)
			d.mu.Unlock()
		}
	}
	if admitted > 0 {
		s.connManager.EmitHint(NewPeersDiscovered{Count: admitted})
	}
}
