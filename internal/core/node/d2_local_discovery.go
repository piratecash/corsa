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

// The local frames below remain loopback-only. A repair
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
	// A disconnected CM slot stays reserved during its reconnect cycle.
	// Keep watching the replacement through all three backoff intervals.
	d2DialWait = reconnectMaxRetries * reconnectBackoffMax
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
	dialDeadline time.Time
	expected     map[domain.PeerAddress]domain.PeerIdentity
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
	bucket    int
	source    domain.PeerIdentity
	completed chan struct{}
	watch     *d2Repair
}

type d2Discovery struct {
	mu                  sync.Mutex
	requested, answered time.Time
	nextRequest         time.Time
	startupAfter        time.Time
	refreshAfter        time.Time
	refreshRange        int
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
	d.refreshAfter = d.startupAfter.Add(d2RefreshInterval)
	for bucket := range d2StartupRanges {
		s.queueD2RangeLocked(bucket, domain.PeerIdentity{})
	}
}

// Revisit a single underfilled startup range per tick of this slow rotation.
// No catch-up bursts after suspend and no additional timer or query allowance.
const d2RefreshInterval = 2 * time.Minute

func (s *Service) refreshD2(now time.Time) {
	if !s.d2DiscoveryEnabled() || !s.localD2.xorRelay || s.runCtx.Err() != nil {
		return
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.refreshAfter.IsZero() || now.Before(d.refreshAfter) || len(d.pending) != 0 {
		return
	}
	d.refreshAfter = now.Add(d2RefreshInterval)
	s.queueD2RangeLocked(d.refreshRange, domain.PeerIdentity{})
	d.refreshRange = (d.refreshRange + 1) % d2StartupRanges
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
		if r.hasDial(d2DialPending) && time.Now().Before(r.dialDeadline) {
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
			// No CM callback is guaranteed for a candidate filtered by
			// subnet diversity, another slot, or a full connection budget.
			earliest = d.pending[0].dialDeadline
			for _, r := range d.pending[1:] {
				if r.dialDeadline.Before(earliest) {
					earliest = r.dialDeadline
				}
			}
		}
		if wait := time.Until(earliest); i < 0 || wait > 0 {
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
	d.dialIdentity(addr, peerBucket, domain.PeerIdentity{})
}

func (d *d2Discovery) dialIdentity(addr domain.PeerAddress, peerBucket int, peer domain.PeerIdentity) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, repair := range d.pending {
		outcome := d2DialMiss
		if id, ok := repair.expected[addr]; repair.bucket == peerBucket && (!ok || id == peer) {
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
	if !s.d2AddressAllowed(info.remoteAddr) {
		return localD2Link{}, false
	}
	if !s.localD2.xorRelay {
		return s.d2Neighbor(info, now, domain.CapOverlayResponderV1)
	}
	if !sampling {
		return s.d2Neighbor(info, now, domain.CapOverlayXORRelayV1, domain.CapOverlayResponderV1)
	}
	if !info.HasCapability(domain.CapOverlayXORRelayV1) {
		return localD2Link{}, false
	}
	return s.d2Neighbor(info, now, s.d2SamplingCapability(), domain.CapOverlayResponderV1, domain.CapOverlayXORRelayV1)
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
	result := &d2Sample{bucket: repair.bucket, source: witness.id, completed: make(chan struct{})}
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
	sent := witness.link.core.SendDHT(protocol.Frame{Type: s.d2RequestType(), ID: nonce, Count: repair.bucket + 1, Limit: d2SampleLimit})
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

// Advertise only an endpoint that this witness actually dialled and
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
	in, best := s.d2SampleContacts(source, bucket, frame.Limit, now)
	if in.core == nil {
		return
	}
	reply := protocol.Frame{Type: s.d2ReplyType(), ID: frame.ID}
	if s.localD2.publicDiscovery {
		var err error
		reply.XORContacts, err = s.d2PublicContacts(best[:], domain.PeerNetwork(int(in.core.ProtocolVersion())))
		if err != nil {
			return
		}
	} else {
		for _, peer := range best {
			if !peer.id.IsZero() {
				reply.Peers = append(reply.Peers, string(peer.addr))
			}
		}
		if len(reply.Peers) == 0 && frame.Limit == 0 {
			return
		}
	}
	in.core.SendDHT(reply)
}

// Snapshot the eligible sessions under peerMu. Read the trust store only
// after releasing it, never during a connection registry walk.
func (s *Service) d2SampleContacts(source domain.ConnID, bucket, limit int, now time.Time) (localD2Link, [d2SampleLimit]d2Candidate) {
	var best [d2SampleLimit]d2Candidate
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	info, ok := s.connInfoByIDLocked(source)
	if !ok {
		return localD2Link{}, best
	}
	in, ok := s.d2DiscoveryNeighbor(info, now, true)
	if !ok {
		return localD2Link{}, best
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	if now.Sub(d.answered) < d2SampleInterval {
		d.mu.Unlock()
		return localD2Link{}, best
	}
	d.answered = now
	d.mu.Unlock()
	limit = max(1, limit)
	s.forEachConnLocked(func(other connInfo) bool {
		if other.dir != netcore.Outbound || d2Bucket(info.identity, other.identity) != bucket || !s.d2AddressAllowed(string(other.address)) {
			return true
		}
		if s.localD2.publicDiscovery && (!s.d2AnnounceableLocked(other) || other.identity == info.identity) {
			return true
		}
		if _, eligible := s.d2DiscoveryNeighbor(other, now, s.localD2.publicDiscovery); !eligible {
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
				best[i] = d2Candidate{other.identity, other.address}
				break
			}
		}
		return true
	})
	return in, best
}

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
	result, ok := d.claim(connID, frame.ID, now)
	if !ok {
		return nil, nil
	}
	return hints, result
}

// Claim the original session and nonce exactly once before public key work.
func (d *d2Discovery) claim(connID domain.ConnID, nonce string, now time.Time) (*d2Sample, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.nonce == "" || nonce != d.nonce || connID != d.witness || !now.Before(d.requested.Add(d2SampleInterval)) {
		return nil, false
	}
	d.nonce = ""
	// The witness limits replies from receipt of the request. Waiting from
	// its reply also covers the transit time of the previous request.
	d.nextRequest = time.Now().Add(d2SampleInterval)
	return d.result, true
}

func (s *Service) acceptLocalD2Sample(session *peerSession, frame protocol.Frame) {
	if session == nil || session.netCore == nil || !s.outboundControlFrameAllowed(session) {
		return
	}
	d := &s.localD2.discovery
	var result *d2Sample
	var hints []domain.PeerAddress
	if s.localD2.publicDiscovery {
		result, _ = d.claim(session.connID, frame.ID, time.Now())
	} else {
		hints, result = d.takeHints(session.connID, frame, time.Now())
	}
	if result == nil {
		return
	}
	defer close(result.completed)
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
	var expected map[domain.PeerAddress]domain.PeerIdentity
	if s.localD2.publicDiscovery {
		if len(frame.Peers) != 0 || info.identity != result.source {
			return
		}
		contacts, ok := d2VerifiedContacts(frame.XORContacts, domain.PeerIdentityFromWire(s.identity.Address), result.source, result.bucket)
		if !ok {
			return
		}
		expected = make(map[domain.PeerAddress]domain.PeerIdentity, len(contacts))
		for _, contact := range contacts {
			addr := domain.PeerAddress(contact.Address)
			hints = append(hints, addr)
			expected[addr] = contact.ID
		}
	}
	if len(hints) == 0 {
		return
	}
	// Register before admission exposes an address to the connection manager.
	if result.watch != nil {
		d.mu.Lock()
		result.watch.expected = expected
		result.watch.dialDeadline = time.Now().Add(d2DialWait)
		result.watch.dialOutcomes = make(map[domain.PeerAddress]d2DialState, len(hints))
		for _, addr := range hints {
			result.watch.dialOutcomes[addr] = d2DialPending
		}
		d.mu.Unlock()
	}
	admitted := 0
	for _, endpoint := range hints {
		if s.addPeerAddress(endpoint, "", domain.PeerIdentity{}) {
			if s.localD2.publicDiscovery {
				s.peerProvider.MarkFresh(endpoint, freshPeerTTL)
			}
			if s.localD2.xorRelay && s.localD2.loopbackDiscovery {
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
