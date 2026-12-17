package node

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/routing"
)

// Route choice is per service. Keeping a full mesh table on an XOR
// bridge does not make mesh its first choice for a local operation.
func (s *Service) primaryRoutePlane() routing.RoutePlane {
	if s.localD2 != nil && (s.localD2.xorRelay || s.lightDHT()) {
		return routing.RoutePlaneOverlay
	}
	return routing.DefaultRoutePlane
}

func (s *Service) dhtPrimary() bool {
	return s.primaryRoutePlane() == routing.RoutePlaneOverlay
}

// Only clients can shed mesh transit state. Keep the membership read and
// policy change serialized, but never nest peerMu with the table or send.
type routeRoleState struct {
	mu         sync.Mutex
	lastRefill time.Time
}

func (s *Service) refreshRouteRole() {
	if !s.NodeType().IsClient() || s.routingTable == nil {
		return
	}
	state := &s.routeRole
	state.mu.Lock()
	edge := s.allNeighborsSupportEdge()
	var contacts []domain.PeerIdentity
	if edge {
		contacts = s.presenceContacts()
	}
	refill := s.routingTable.SetEdgeRoutes(edge, contacts)
	if !refill || s.runCtx == nil || time.Since(state.lastRefill) < requestResyncAcceptDebounce {
		state.mu.Unlock()
		return
	}
	state.lastRefill = time.Now()
	state.mu.Unlock()

	// A full sync can block on inbound writes. Run it off the session
	// publication path, but join it before Run tears down the transport.
	s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer crashlog.DeferRecover()
		ctx, cancel := context.WithTimeout(s.runCtx, 5*time.Second)
		defer cancel()
		for _, peer := range s.routingCapablePeers() {
			if ctx.Err() != nil || s.routingTable.EdgeRoutes() {
				return
			}
			if announceTargetHasCapability(peer.Capabilities, domain.CapMeshRoutingV2) {
				s.SendRequestResync(ctx, peer.Address)
			}
		}
	})
}

// A signed XOR + DM declaration on the exact live v2 connection is
// independent of our own D1 opt-in. Also require negotiated single-hop
// route repair. A second, legacy session to the same identity still counts.
func (s *Service) allNeighborsSupportEdge() bool {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	if len(s.identitySessions) == 0 {
		return false
	}
	seen := make(map[domain.PeerIdentity]int, len(s.identitySessions))
	check := func(info connInfo) bool {
		if info.identity.IsZero() || !sessionHasAllCapabilities(info.capabilities, []domain.Capability{
			domain.CapMeshRoutingV1, domain.CapMeshRelayV1, domain.CapMeshRoutingV2, domain.CapMeshRouteQueryV1}) ||
			!s.signedOverlayLocked(info, domain.CapOverlayResponderV1, domain.CapOverlayXORRelayV1, domain.CapOverlayDMV1) {
			return false
		}
		seen[info.identity]++
		return true
	}
	for _, session := range s.sessions {
		info, ok := s.connInfoByIDLocked(session.connID)
		if !ok || !check(info) {
			return false
		}
	}
	ok := true
	s.forEachTrackedInboundConnLocked(func(info connInfo) bool {
		ok = check(info)
		return ok
	})
	return ok && maps.Equal(seen, s.identitySessions)
}
