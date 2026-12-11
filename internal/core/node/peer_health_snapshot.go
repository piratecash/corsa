package node

import (
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// peerHealthRecord is the per-peer data captured from peer-domain state
// (s.peerMu) combined with delivery-domain pending counts (s.deliveryMu),
// snapshotted in a single short RLock section held in canonical
// s.peerMu OUTER → s.deliveryMu INNER order.  After both RLocks are
// released the fields are frozen — the RPC handler (fetch_peer_health)
// reads records from the cached snapshot concurrently and must never
// mutate them.
//
// BytesSent / BytesReceived on the embedded health are adjusted to include
// the live MeteredConn delta at refresh time, so the RPC handler renders the
// combined traffic without a second lookup into liveTraffic.
type peerHealthRecord struct {
	health               peerHealth
	peerID               domain.PeerIdentity
	clientVersion        string
	clientBuild          int
	pendingCount         int
	capabilities         []string
	sessionVersion       int
	sessionConnID        domain.ConnID
	inboundConnIDs       []uint64
	versionLockoutActive bool
}

// inboundLiveRecord captures a peer with live traffic in a MeteredConn but no
// entry in s.health yet — typical for an inbound session still in the
// pre-handshake window.  Rendered as its own row by peerHealthFrames so the
// UI can distinguish it from a fully handshaked peer.
type inboundLiveRecord struct {
	address        domain.PeerAddress
	peerID         domain.PeerIdentity
	clientVersion  string
	clientBuild    int
	capabilities   []string
	sessionVersion int
	sent           int64
	received       int64
	inboundConnIDs []uint64
}

// peerHealthSnapshot is the cached, lock-free view consumed by peerHealthFrames
// (fetch_peer_health RPC).  Primed synchronously by primeHotReadSnapshots()
// in Run() before the listener opens, then rebuilt by hotReadsRefreshLoop
// every networkStatsSnapshotInterval under a short
// s.peerMu.RLock → s.deliveryMu.RLock window.  The RPC handler performs a
// single atomic load and never acquires either Service mutex — there is
// no synchronous fallback rebuild on the RPC goroutine, so the hot path
// is statically decoupled from peer-domain and delivery-domain writers.
//
// If a peerMu writer holds the lock for many seconds, the refresher may
// stall on its RLock but the RPC keeps returning the previous snapshot —
// the hot read path is completely decoupled from writer behaviour.
//
// Peer state transitions (markPeerConnected / markPeerDisconnected) also
// trigger an out-of-band rebuild after releasing s.peerMu.Lock so UI pollers
// observe the new state without waiting for the next 500 ms tick — see
// refreshHotReadSnapshotsAfterPeerStateChange in hot_reads_refresh.go.
// The eager rebuild is skipped when s.runCtx is done so the shutdown
// disconnect storm does not multiply s.peerMu.RLock → s.deliveryMu.RLock
// contention onto the session-teardown goroutines.  Other state mutations
// (traffic bytes, score adjustments, etc.) rely on the bounded-staleness
// model: the next refresher tick captures them.
type peerHealthSnapshot struct {
	dhtRelays   map[uint64]bool
	records     []peerHealthRecord
	inboundOnly []inboundLiveRecord
	// now is the wall-clock timestamp used for peerState computation inside
	// the RLock window.  Captured once so every record in this snapshot is
	// classified against the same clock.  Not part of the wire frame.
	now         time.Time
	generatedAt time.Time
}

// loadPeerHealthSnapshot atomically retrieves the last-published peer-health
// snapshot.  Guaranteed non-nil on the RPC path once Run() has executed
// primeHotReadSnapshots() before opening the listener.  Returns nil only
// for unit tests that bypass Run() without priming manually.
func (s *Service) loadPeerHealthSnapshot() *peerHealthSnapshot {
	return s.peerHealthSnap.Load()
}

// rebuildPeerHealthSnapshot constructs a fresh snapshot under a short
// s.peerMu.RLock → s.deliveryMu.RLock window, then stores it atomically.
// All derived lookups (the inbound address→{ids,caps} index built once up
// front, peerCapabilitiesFromIndexLocked, resolveHealthAddress, etc.) run
// inside the RLock window — they require read access to peer-domain state
// (and pendingCount requires delivery-domain state) — but no formatting,
// sorting or wire conversion happens here.  The RPC handler performs those
// steps lock-free against the cached records.
//
// The inbound connection metadata (conn IDs and capabilities per address) is
// gathered in a SINGLE s.conns pass into a local index, not via a per-peer
// inbound scan (the shape inboundConnIDsLocked still uses for single-address
// callers): with P peers and C inbound conns the per-peer form is O(P×C)
// scans plus a capability clone per (peer, conn), which profiling flagged as
// the dominant allocator left after the queue/announce fixes.  One pass makes
// it O(C).
//
// The per-peer live traffic delta is folded into record.health.BytesSent /
// BytesReceived so the handler can emit the frame without revisiting
// liveTraffic.
// peerHealthRebuildIdleAfter is how long after the last fetch_peer_health
// read the periodic refresher keeps rebuilding the snapshot.  Past this
// window with no reader, maybeRebuildPeerHealthSnapshot turns the 500 ms
// tick into a no-op — the dominant case on production masternodes, which
// run headless and never poll fetch_peer_health, yet were paying for a full
// peer-domain snapshot (caps + inbound-conn-id clones for every peer) twice
// a second forever.  The first read after an idle period gets the last
// snapshot (bounded-stale by however long the node was idle) and re-arms the
// refresher, so a continuously-polling UI — even at a slow cadence well
// inside this window — always sees fresh data within one tick.  Sized as a
// comfortable multiple of networkStatsSnapshotInterval so brief gaps between
// UI polls never stall the rebuild.
const peerHealthRebuildIdleAfter = 5 * time.Second

// maybeRebuildPeerHealthSnapshot is the gated entry point the periodic
// refresher (hotReadsRefreshLoop) uses instead of rebuildPeerHealthSnapshot
// directly.  It rebuilds only when a consumer has read the snapshot within
// peerHealthRebuildIdleAfter; otherwise it returns immediately, skipping the
// s.peerMu.RLock → s.deliveryMu.RLock window and the per-peer allocation.
//
// The eager paths — primeHotReadSnapshots (startup) and
// refreshHotReadSnapshotsAfterPeerStateChange (peer connect/disconnect) —
// deliberately keep calling rebuildPeerHealthSnapshot UNCONDITIONALLY: they
// are event-driven, cheap, and must keep the snapshot correct for a reader
// that polls immediately after a state change.  Only the unconditional 2×/s
// clock tick is gated here.
func (s *Service) maybeRebuildPeerHealthSnapshot() {
	last := s.peerHealthAccessNanos.Load()
	if last == 0 {
		// Never read since process start — nobody is watching peer health.
		return
	}
	if time.Since(time.Unix(0, last)) > peerHealthRebuildIdleAfter {
		return
	}
	s.rebuildPeerHealthSnapshot()
}

// dhtRelayAtLocked reads the metadata of this exact connection under peerMu.
func (s *Service) dhtRelayAtLocked(id domain.ConnID) bool {
	entry := s.connEntryByIDLocked(id)
	return entry != nil && entry.core != nil && entry.core.Advertises(domain.CapabilityName(domain.CapOverlayXORRelayV1))
}

func (s *Service) rebuildPeerHealthSnapshot() {
	log.Trace().Msg("peer_health_snapshot_refresh_begin")

	s.peerMu.RLock()
	// Cross-domain read: peer state (s.peers, s.health, s.peerIDs,
	// s.peerVersions, s.peerBuilds, s.persistedMeta) lives under s.peerMu;
	// s.pending lives under s.deliveryMu.  Canonical order
	// s.peerMu OUTER → s.deliveryMu INNER so the whole snapshot observes
	// a consistent peer↔pending view without reintroducing a reverse
	// edge that the Phase 2 split was designed to prevent.
	s.deliveryMu.RLock()
	now := time.Now().UTC()

	live := s.liveTrafficLocked()

	// Build the inbound-connection index once for the whole rebuild. A
	// per-peer inbound scan (forEachInboundConnLocked) walks all of s.conns,
	// and snapshotEntryLocked clones the capability slice on every entry — so
	// resolving conn IDs and caps per peer is O(peers × conns) scans and
	// clones, the churn profiling flagged here (snapshotEntryLocked, cloneCaps,
	// forEachInboundConnLocked). One pass collapses that to O(conns) here plus
	// O(1) map lookups in the loops below. Built inside the same RLock window,
	// so the view is identical to the old per-peer scans; map iteration order
	// is non-deterministic in both, matching the prior "any inbound conn's
	// caps" / "all inbound ids for the address" contracts.
	dhtRelays := make(map[uint64]bool)
	inboundIDsByAddr := make(map[domain.PeerAddress][]uint64)
	inboundCapsByAddr := make(map[domain.PeerAddress][]string)
	s.forEachInboundConnLocked(func(info connInfo) bool {
		if s.dhtRelayAtLocked(info.id) {
			dhtRelays[uint64(info.id)] = true
		}
		inboundIDsByAddr[info.address] = append(inboundIDsByAddr[info.address], uint64(info.id))
		if len(info.capabilities) > 0 {
			if _, ok := inboundCapsByAddr[info.address]; !ok {
				inboundCapsByAddr[info.address] = domain.CapabilityStrings(info.capabilities)
			}
		}
		return true
	})

	records := make([]peerHealthRecord, 0, len(s.health))
	for _, health := range s.health {
		rec := peerHealthRecord{
			health:               *health,
			peerID:               s.peerIDs.identityOf(health.Address),
			clientVersion:        s.peerVersions[health.Address],
			clientBuild:          s.peerBuilds[health.Address],
			pendingCount:         len(s.pending[health.Address]),
			capabilities:         s.peerCapabilitiesFromIndexLocked(health.Address, inboundCapsByAddr),
			versionLockoutActive: s.isPeerVersionLockedOutLocked(health.Address),
			inboundConnIDs:       inboundIDsByAddr[health.Address],
		}
		// Fold live traffic delta into the embedded health's byte counters
		// so the RPC handler does not need a second lookup.  The underlying
		// *peerHealth in s.health is untouched — we mutate the value copy.
		if lv, ok := live[health.Address]; ok {
			rec.health.BytesSent += lv.sent
			rec.health.BytesReceived += lv.received
		}
		rec.health.State = s.computePeerStateAtLocked(health, now)
		for dialAddr, session := range s.sessions {
			if s.resolveHealthAddress(dialAddr) == health.Address {
				rec.sessionVersion = session.version
				rec.sessionConnID = session.connID
				if s.dhtRelayAtLocked(session.connID) {
					dhtRelays[uint64(session.connID)] = true
				}
				break
			}
		}
		records = append(records, rec)
	}

	healthAddrs := make(map[domain.PeerAddress]struct{}, len(s.health))
	for _, h := range s.health {
		healthAddrs[h.Address] = struct{}{}
	}
	var inboundOnly []inboundLiveRecord
	for addr, lv := range live {
		if _, ok := healthAddrs[addr]; ok {
			continue
		}
		ilr := inboundLiveRecord{
			address:        addr,
			peerID:         s.peerIDs.identityOf(addr),
			clientVersion:  s.peerVersions[addr],
			clientBuild:    s.peerBuilds[addr],
			capabilities:   s.peerCapabilitiesFromIndexLocked(addr, inboundCapsByAddr),
			sent:           lv.sent,
			received:       lv.received,
			inboundConnIDs: inboundIDsByAddr[addr],
		}
		if session, ok := s.sessions[addr]; ok {
			ilr.sessionVersion = session.version
		}
		inboundOnly = append(inboundOnly, ilr)
	}

	s.deliveryMu.RUnlock()
	s.peerMu.RUnlock()
	log.Trace().Int("records", len(records)).Int("inbound_only", len(inboundOnly)).Msg("peer_health_snapshot_rlock_released")

	snap := &peerHealthSnapshot{
		dhtRelays:   dhtRelays,
		records:     records,
		inboundOnly: inboundOnly,
		now:         now,
		generatedAt: time.Now().UTC(),
	}
	s.peerHealthSnap.Store(snap)
	log.Trace().Int("records", len(records)).Msg("peer_health_snapshot_refresh_end")
}

// peerHealthSnapPtr wraps atomic.Pointer[peerHealthSnapshot] so the Service
// struct can declare the field without exposing the generic type syntax
// everywhere.  Zero value is usable (.Load() returns nil).
type peerHealthSnapPtr = atomic.Pointer[peerHealthSnapshot]
