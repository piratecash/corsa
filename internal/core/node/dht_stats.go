package node

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// A receipt identifies the message, not which retry arrived. Attribute it
// only if all observed, confirmed dispatches used the same transport.
type dmPaths uint8

const (
	dmViaMesh dmPaths = 1 << iota
	dmViaDHT
	dmViaDatagram
	dmViaUncertain // exclude an ambiguous handoff from single-path attribution
)

type dhtCounters struct {
	received          atomic.Uint64
	fallbacks         atomic.Uint64
	deliveredDHT      atomic.Uint64
	deliveredMesh     atomic.Uint64
	deliveredDatagram atomic.Uint64
	deliveredUnknown  atomic.Uint64

	lookupMu            sync.Mutex
	successes, failures uint64
	elapsed             time.Duration
}

func (c *dhtCounters) recordLookup(start time.Time, success bool) {
	elapsed := time.Since(start)
	c.lookupMu.Lock()
	defer c.lookupMu.Unlock()
	c.elapsed += elapsed
	if success {
		c.successes++
	} else {
		c.failures++
	}
}

func (c *dhtCounters) delivered(paths dmPaths) {
	switch paths {
	case dmViaDHT:
		c.deliveredDHT.Add(1)
	case dmViaDatagram:
		c.deliveredDatagram.Add(1)
	case dmViaMesh:
		c.deliveredMesh.Add(1)
	default:
		c.deliveredUnknown.Add(1)
	}
}

// DHTStats takes independent snapshots. Never launch a lookup or acquire
// proof resources to answer an observation request.
func (s *Service) DHTStats() domain.DHTStats {
	c := &s.dht
	routes := s.RoutingSnapshot()
	stats := domain.DHTStats{
		Role: "off", StartedAt: s.startedAt,
		MeshFallbacks: c.fallbacks.Load(),
		RouteEntries:  routes.TotalEntries, ActiveRouteEntries: routes.ActiveEntries,
		BytesSent: s.transportTotals.DHTBytesSent(), BytesReceived: c.received.Load(),
		DeliveredDHT: c.deliveredDHT.Load(), DeliveredMesh: c.deliveredMesh.Load(),
		DeliveredDatagram: c.deliveredDatagram.Load(),
		DeliveredUnknown:  c.deliveredUnknown.Load(),
	}
	if s.lightDHT() {
		stats.Role = "light"
	} else if s.dhtPrimary() {
		stats.Role = "xor"
	} else if slices.Contains(s.localHandshakeCapabilities(), domain.CapOverlayResponderV1) {
		stats.Role = "responder"
	}
	if total := stats.DeliveredDHT + stats.DeliveredMesh; total != 0 {
		stats.DHTDeliveryShare = float64(stats.DeliveredDHT) / float64(total)
	}
	c.lookupMu.Lock()
	stats.LookupSuccesses, stats.LookupFailures = c.successes, c.failures
	if count := c.successes + c.failures; count != 0 {
		stats.AverageLookupMS = float64(c.elapsed) / float64(time.Millisecond) / float64(count)
	}
	c.lookupMu.Unlock()

	neighbors := make(map[domain.PeerIdentity]struct{})
	s.peerMu.RLock()
	s.forEachConnLocked(func(info connInfo) bool {
		if !info.identity.IsZero() && s.signedOverlayLocked(info, domain.CapOverlayResponderV1, domain.CapOverlayXORRelayV1) {
			neighbors[info.identity] = struct{}{}
		}
		return true
	})
	s.peerMu.RUnlock()
	stats.XORNeighbors = len(neighbors)
	stats.ReadAt = time.Now().UTC()
	return stats
}
