package node

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/routing"
)

func TestD5ClientAndMeshBridge(t *testing.T) {
	t.Run("v2", func(t *testing.T) { testD5RouteRoles(t, false) })
	t.Run("v3", func(t *testing.T) { testD5RouteRoles(t, true) })
}

func testD5RouteRoles(t *testing.T, v3 bool) {
	const destinations = routing.EdgeTransitLimit + 24
	start := func(kind domain.NodeType, xor bool, upstream string) (*Service, func()) {
		t.Helper()
		cfg, id := readyTestInputs(t)
		cfg.Type, cfg.ListenAddress = kind, freeAddress(t)
		cfg.ListenerSet, cfg.ListenerEnabled = true, true
		cfg.EnableMeshRoutingV3 = v3
		// Compress the forced full-sync window only on these test peers.
		cfg.AnnounceInterval = 250 * time.Millisecond
		cfg = deriveTestAdvertisePort(cfg)
		if upstream != "" {
			cfg.ConnectOnly = upstream
			cfg.BootstrapPeers = []string{upstream}
		}
		var s *Service
		if xor {
			var err error
			s, err = NewXORLookupService(cfg, id, nil)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			s = NewService(cfg, id, nil)
		}
		if upstream == "" {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
			if err := seedLoadstandRouteWireTable(s.routingTable, domain.PeerIdentityFromWire(id.Address), destinations); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		_, stop := startTestService(t, ctx, cancel, s)
		stop = sync.OnceFunc(stop)
		t.Cleanup(stop)
		return s, stop
	}
	bridge, _ := start(domain.NodeTypeFull, true, "")
	client, _ := start(domain.NodeTypeClient, false, bridge.cfg.ListenAddress)
	count := func(s *Service) int {
		n := 0
		for i := 1; i <= destinations; i++ {
			if len(s.routingTable.Lookup(loadstandRouteWireSeedIdentity(uint32(i)))) != 0 {
				n++
			}
		}
		return n
	}
	waitFor(t, 8*time.Second, "client enters edge mode", client.routingTable.EdgeRoutes)
	waitFor(t, 8*time.Second, "bounded client receives full announcement", func() bool {
		return count(client) == routing.EdgeTransitLimit
	})
	if bridge.routingTable.EdgeRoutes() || count(bridge) != destinations {
		t.Fatal("bridge lost transit destinations")
	}
	var missing domain.PeerIdentity
	for i := 1; i <= destinations; i++ {
		id := loadstandRouteWireSeedIdentity(uint32(i))
		if len(client.routingTable.Lookup(id)) == 0 {
			missing = id
			break
		}
	}
	if missing.IsZero() || client.presenceRouteStateFor(missing) != presenceRouteUnknown || client.SendRouteQuery(missing) == 0 {
		t.Fatal("uncached identity should be unknown and queryable via the bridge")
	}
	waitFor(t, 5*time.Second, "queried route replaces cold route", func() bool {
		return len(client.routingTable.Lookup(missing)) > 0 && count(client) == routing.EdgeTransitLimit
	})
	legacy, stopLegacy := start(domain.NodeTypeFull, false, client.cfg.ListenAddress)
	waitFor(t, 10*time.Second, "non-overlay neighbor restores full admission and resync", func() bool {
		return !client.routingTable.EdgeRoutes() && count(client) == destinations
	})
	waitFor(t, 10*time.Second, "non-overlay neighbor receives full mesh view", func() bool {
		return count(legacy) == destinations
	})
	stopLegacy()
	waitFor(t, 12*time.Second, "compact again after last legacy session closes", func() bool {
		return client.routingTable.EdgeRoutes() && count(client) == routing.EdgeTransitLimit
	})
}

func TestD5CacheLossDoesNotPublishOffline(t *testing.T) {
	s := newTestService(t, config.NodeTypeClient)
	bus := ebus.New()
	t.Cleanup(bus.Shutdown)
	s.eventBus = bus
	var lost []domain.PeerIdentity
	bus.Subscribe(ebus.TopicIdentityPresenceChanged, func(change ebus.IdentityPresenceChange) {
		lost = append(lost, change.Identities...)
	}, ebus.WithSync())
	via := domaintest.ID("bridge")
	if _, err := s.routingTable.AddDirectPeer(via); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= routing.EdgeTransitLimit+1; i++ {
		id := loadstandRouteWireSeedIdentity(uint32(i))
		if _, err := s.routingTable.UpdateRoute(routing.RouteEntry{
			Identity: id, Origin: id, NextHop: via, Hops: 2, SeqNo: 1, Source: routing.RouteSourceAnnouncement,
		}); err != nil {
			t.Fatal(err)
		}
	}
	s.rebuildRoutingSnapshot()
	s.routingTable.SetEdgeRoutes(true, nil)
	s.lastRoutingSnapAtNanos.Store(0)
	s.rebuildRoutingSnapshot()
	if len(lost) != 0 {
		t.Fatalf("local cache eviction published offline for %v", lost)
	}
}
