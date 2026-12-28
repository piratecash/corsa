package node

import (
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// liveTraffic holds real-time byte counters snapshot from active MeteredConn
// instances. Used by networkStatsFrame to combine persisted totals with
// in-flight session counters.
type liveTraffic struct {
	sent     int64
	received int64
}

// accumulateSessionTraffic adds byte counters from an outbound peer session's
// MeteredConn to the peer's cumulative traffic totals in health.
func (s *Service) accumulateSessionTraffic(address domain.PeerAddress, mc *netcore.MeteredConn) {
	sent := mc.BytesWritten()
	received := mc.BytesRead()
	if sent == 0 && received == 0 {
		return
	}

	log.Trace().Str("site", "accumulateSessionTraffic").Str("phase", "lock_wait").Str("address", string(address)).Msg("peer_mu_writer")
	s.peerMu.Lock()
	log.Trace().Str("site", "accumulateSessionTraffic").Str("phase", "lock_held").Str("address", string(address)).Msg("peer_mu_writer")
	defer func() {
		s.peerMu.Unlock()
		log.Trace().Str("site", "accumulateSessionTraffic").Str("phase", "lock_released").Str("address", string(address)).Msg("peer_mu_writer")
	}()

	address = s.resolveHealthAddress(address)
	health := s.ensurePeerHealthLocked(address)
	health.BytesSent += sent
	health.BytesReceived += received
}

// isConnTrafficTrustedByIDLocked returns true when the connection's claimed
// peer address can be trusted for traffic attribution.  On the session-auth
// path NetCore.auth exists and we require Verified==true; on the legacy
// (no-session-auth) path auth is nil and attribution is allowed.
// Reads peer-domain registry state (s.conns via coreForIDLocked) —
// caller MUST hold s.peerMu (read or write).
func (s *Service) isConnTrafficTrustedByIDLocked(id domain.ConnID) bool {
	core := s.coreForIDLocked(id)
	if core == nil {
		return false
	}
	state := core.Auth()
	return state == nil || state.Verified
}

// accumulateInboundTraffic adds byte counters from an inbound MeteredConn
// to the peer's cumulative traffic totals. The peer address is resolved
// from the NetCore populated during the hello handshake.
// Traffic is only attributed when the connection's identity has been
// verified (or no session-auth was required), preventing unauthenticated
// clients from spoofing another peer's traffic counters.
func (s *Service) accumulateInboundTraffic(mc *netcore.MeteredConn) {
	sent := mc.BytesWritten()
	received := mc.BytesRead()
	if sent == 0 && received == 0 {
		return
	}

	log.Trace().Str("site", "accumulateInboundTraffic").Str("phase", "lock_wait").Msg("peer_mu_writer")
	s.peerMu.Lock()
	log.Trace().Str("site", "accumulateInboundTraffic").Str("phase", "lock_held").Msg("peer_mu_writer")
	defer func() {
		s.peerMu.Unlock()
		log.Trace().Str("site", "accumulateInboundTraffic").Str("phase", "lock_released").Msg("peer_mu_writer")
	}()

	id, ok := s.connIDForLocked(mc)
	if !ok {
		return
	}
	if !s.isConnTrafficTrustedByIDLocked(id) {
		return
	}
	core := s.coreForIDLocked(id)
	if core == nil || core.Address() == "" {
		return
	}
	address := s.resolveHealthAddress(core.Address())
	health := s.ensurePeerHealthLocked(address)
	health.BytesSent += sent
	health.BytesReceived += received
}

// liveTrafficLocked collects current byte counters from all active
// MeteredConn instances (both outbound peer sessions and inbound
// connections). Reads peer-domain session / registry state — caller
// MUST hold s.peerMu at least for read.
func (s *Service) liveTrafficLocked() map[domain.PeerAddress]liveTraffic {
	return s.collectLiveTrafficLocked(nil)
}

// When current is supplied, record all open connections in the same pass.
// Membership does not imply attribution: an unmetered or unverified
// connection still owns its row, but contributes no bytes. Caller holds peerMu.
func (s *Service) collectLiveTrafficLocked(current map[domain.PeerAddress]struct{}) map[domain.PeerAddress]liveTraffic {
	result := make(map[domain.PeerAddress]liveTraffic)

	// outbound peer sessions
	for addr, session := range s.sessions {
		address := s.resolveHealthAddress(addr)
		if current != nil {
			current[addr] = struct{}{}
			current[address] = struct{}{}
		}
		if session.metered == nil {
			continue
		}
		lt := result[address]
		lt.sent += session.metered.BytesWritten()
		lt.received += session.metered.BytesRead()
		result[address] = lt
	}

	// inbound connections — only attribute traffic for verified (or
	// non-session-auth) connections to prevent address spoofing.
	//
	// Iterate the unified registry and filter to inbound direction because
	// outbound NetCores now share s.conns; outbound traffic
	// is already accumulated via s.sessions above.
	s.forEachInboundConnIDLocked(func(id domain.ConnID, addr domain.PeerAddress, _ bool) bool {
		if addr == "" {
			return true
		}
		address := s.resolveHealthAddress(addr)
		if current != nil {
			current[addr] = struct{}{}
			current[address] = struct{}{}
		}
		metered := s.meteredForIDLocked(id)
		if metered == nil || !s.isConnTrafficTrustedByIDLocked(id) {
			return true
		}
		lt := result[address]
		lt.sent += metered.BytesWritten()
		lt.received += metered.BytesRead()
		result[address] = lt
		return true
	})

	return result
}

// sumLiveTrafficLocked returns the grand total of live byte counters across all
// active MeteredConn instances, without materialising the per-address map that
// liveTrafficLocked allocates. Address resolution and per-address aggregation
// only affect how counters are GROUPED; they do not change the grand total, so
// summing the raw counters yields exactly the same totals
// rebuildNetworkStatsSnapshot derives from liveTrafficLocked. Used by the
// map/slice-free trafficTotalsFrame fast path. Caller MUST hold s.peerMu at
// least for read.
//
// The inbound walk uses forEachInboundConnIDLocked, NOT forEachInboundConnLocked:
// the latter builds a full connInfo per entry via snapshotEntryLocked, which is
// wasted work on this once-a-second collector path that only needs id / address.
// (snapshotEntryLocked's capability read is now the no-copy CapabilitiesRef, so
// it no longer clones, but the rest of the connInfo build is still pointless
// here.) The lightweight iterator exposes exactly the id / address this sum
// needs (the trust check and metered lookup are keyed by id), applying the
// identical inbound-direction filter, so the total is unchanged.
func (s *Service) sumLiveTrafficLocked() (sent, received int64) {
	for _, session := range s.sessions {
		if session.metered == nil {
			continue
		}
		sent += session.metered.BytesWritten()
		received += session.metered.BytesRead()
	}

	s.forEachInboundConnIDLocked(func(id domain.ConnID, address domain.PeerAddress, _ bool) bool {
		metered := s.meteredForIDLocked(id)
		if metered == nil {
			return true
		}
		if !s.isConnTrafficTrustedByIDLocked(id) {
			return true
		}
		if address == "" {
			return true
		}
		sent += metered.BytesWritten()
		received += metered.BytesRead()
		return true
	})

	return sent, received
}

// networkStatsFrame returns the cached network_stats snapshot.
//
// The frame is rebuilt in the background by hotReadsRefreshLoop while a recent
// fetch_network_stats reader is active, and primed synchronously by
// primeHotReadSnapshots() from Run() before the listener opens; the RPC path
// here performs a single atomic load and no locking at all.  This statically
// decouples fetch_network_stats from every writer holding s.peerMu —
// previously a burst of writers on s.peerMu.Lock (bootstrapLoop eviction,
// announce_routes fanout, inbound connect path) starved the RPC's RLock until
// the command timeout.
//
// If the atomic load returns nil (a unit test that bypasses Run() and
// does not prime), toFrame() emits an empty-but-valid network_stats
// frame rather than falling back to a synchronous rebuild — the
// fallback would reach s.peerMu.RLock on the RPC goroutine and break the
// lock-free contract the snapshot infrastructure enforces.
func (s *Service) networkStatsFrame() protocol.Frame {
	log.Trace().Msg("network_stats_frame_begin")
	s.networkStatsAccessNanos.Store(time.Now().UnixNano())
	snap := s.loadNetworkStatsSnapshot()
	frame := snap.toFrame()
	// Atomics and immutable fields only — the call stays lock-free.
	hygiene := s.keyHygieneStats()
	frame.NetworkStats.KeyHygiene = &hygiene
	if snap != nil && frame.NetworkStats != nil {
		log.Trace().
			Int("connected", frame.NetworkStats.ConnectedPeers).
			Int("known", frame.NetworkStats.KnownPeers).
			Msg("network_stats_frame_end")
	}
	return frame
}

// trafficTotalsFrame answers the cumulative byte totals (sent / received /
// total) with NO per-peer breakdown, NO knownPeers/connectedPeers, and — most
// importantly — WITHOUT marking networkStatsAccessNanos.
//
// The metrics collector polls traffic totals once a second for the desktop
// traffic chart's running deltas. Previously it called fetch_network_stats,
// which (a) ran the full O(peers) rebuild with its knownSet + peerAddrs +
// peerTraffic allocations and sort, and (b) stamped the reader-access clock,
// pinning the background rebuild-gate permanently awake even on a headless node
// with no UI attached. That single poll was the reason rebuildNetworkStatsSnapshot
// never slept — the dominant alloc_space line item over long runs.
//
// This path computes only the two int64 totals under a short RLock with zero
// map/slice allocation (see sumLiveTrafficLocked), and deliberately does not
// touch networkStatsAccessNanos, so the full snapshot's rebuild-gate is free to
// idle out whenever no genuine fetch_network_stats reader (the UI) is active.
//
// The reply reuses the network_stats frame shape so the collector reads
// TotalBytesSent / TotalBytesReceived unchanged; the per-peer fields stay zero.
//
// Transport carries the monotonic socket-level totals next to them. They are
// read without peerMu and are a different quantity, not a corrected version
// of the three totals: those keep their meaning (attribution to verified
// peers, persisted across restarts) for the consumers that already read them.
func (s *Service) trafficTotalsFrame() protocol.Frame {
	s.peerMu.RLock()
	sent, received := s.sumLiveTrafficLocked()
	for _, h := range s.health {
		sent += h.BytesSent
		received += h.BytesReceived
	}
	s.peerMu.RUnlock()

	return protocol.Frame{
		Type: "network_stats",
		NetworkStats: &protocol.NetworkStatsFrame{
			TotalBytesSent:     sent,
			TotalBytesReceived: received,
			TotalTraffic:       sent + received,
			Transport:          transportTrafficFrame(s.TransportTrafficStats()),
		},
	}
}

// emitTrafficDeltas publishes a single PeerTrafficBatch event containing
// snapshots for all peers whose cumulative byte count (persisted + live)
// changed since the last emission. Called from bootstrapLoop on every tick
// (~2s). Sample membership under peerMu → deliveryMu, then compare and
// publish outside both locks.
func (s *Service) emitTrafficDeltas() {
	s.peerMu.RLock()
	capturedAt := time.Now()
	current := make(map[domain.PeerAddress]struct{}, max(len(s.health), len(s.peers)))
	live := s.collectLiveTrafficLocked(current)

	// Replacing the complete sample retires addresses that disappeared,
	// including on ticks on which no counter changed.
	snaps := make(map[domain.PeerAddress][2]int64, len(s.health)+len(live))
	for _, peer := range s.peers {
		current[peer.Address] = struct{}{}
	}
	for _, h := range s.health {
		sent := h.BytesSent
		recv := h.BytesReceived
		if lv, ok := live[h.Address]; ok {
			sent += lv.sent
			recv += lv.received
		}
		snaps[h.Address] = [2]int64{sent, recv}
		current[h.Address] = struct{}{}
	}

	// Include live-only peers not yet in health (inbound before handshake).
	for addr, lv := range live {
		if _, ok := s.health[addr]; ok {
			continue
		}
		snaps[addr] = [2]int64{lv.sent, lv.received}
	}
	// A send moves a frame from pending into pendingReserved until it
	// finishes. Both forms pin the row, including queue-only addresses.
	s.deliveryMu.RLock()
	for addr, queue := range s.pending {
		if len(queue) != 0 {
			current[addr] = struct{}{}
		}
	}
	for key := range s.pendingReserved {
		current[key.Address] = struct{}{}
	}
	s.deliveryMu.RUnlock()
	s.peerMu.RUnlock()

	// Compare with last emission and publish only changed peers.
	s.trafficMu.Lock()
	var changed []ebus.PeerTrafficSnapshot
	for addr, counts := range snaps {
		if s.lastTrafficSnap[addr] == counts {
			continue
		}
		changed = append(changed, ebus.PeerTrafficSnapshot{Address: addr, BytesSent: counts[0], BytesReceived: counts[1]})
	}
	s.lastTrafficSnap = snaps
	s.trafficMu.Unlock()
	// Even a quiet tick can retire the last disconnected row. Repeating
	// membership also repairs a missed batch when a subscriber was busy.
	s.eventBus.Publish(ebus.TopicPeerTrafficUpdated, ebus.PeerTrafficBatch{
		CapturedAt: capturedAt, Current: current, Peers: changed,
	})
}
