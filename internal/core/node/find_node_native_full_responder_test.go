//go:build d1_o1a_native_responder

package node

import (
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/trustedclock"
	"testing"
	"time"
)

func nativeResponderFixture(t *testing.T) (*Service, *RegisteredProvenV2Observation, *D1NativeFullResponderReadout) {
	t.Helper()
	cfg, id := readyTestInputs(t)
	cfg.ListenAddress = "240.70.1.2:64646"
	cfg.BootstrapPeers = []string{"240.70.2.2:64646"}
	cfg.DisableDirectMessages = true
	cfg.ListenerSet = true
	cfg.ListenerEnabled = true
	cfg.AllowPrivatePeers = true
	s, c, r, cleanup, err := NewD1NativeFullResponderWithRouteWireCensus(cfg, id, nil, 4, [32]byte{9}, 0, domain.RouteWireListener)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanup(); s.WaitBackground() })
	return s, c, r
}
func nativeResponderCensus(t *testing.T, s *Service, c *RegisteredProvenV2Observation) ([]RouteWireCensusEndpoint, time.Duration, time.Duration) {
	t.Helper()
	begin := s.k3Registered.baseline.After + time.Nanosecond
	end, err := trustedclock.SinceBoot()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.RouteWireCensus(begin, end)
	if err != nil || len(rows) != 1 {
		t.Fatal("genuine original registry census unavailable", err, len(rows))
	}
	return rows, begin, end
}
func TestNativeFullResponderOriginalReadyProfileAndDefaults(t *testing.T) {
	s, c, r := nativeResponderFixture(t)
	if !r.boundTo(s) || c.source != r.source || r.ready.originalLocalRole != findNodeRoleResponder || s.localFindNodeRole != findNodeRoleResponder || s.cfg.Type != config.NodeTypeFull || s.connManager.config.MaxSlotsFn() != 0 {
		t.Fatal("native original Ready/role/census/dial binding unavailable")
	}
	if s.degree.profile.MaxActive != 512 || r.ready.originalCapture.priority.MaxMembers != 512 || r.ready.originalCapture.priority.MaxRegistryVisits != 1024 {
		t.Fatal("wrong diagnostic allocation")
	}
	_, stock := localRoleReady(t, findNodeRoleOff, domain.NodeTypeFull)
	if stock.localFindNodeRole != findNodeRoleOff || stock.k3Registered != nil {
		t.Fatal("ordinary Off gained native role/observer")
	}
}
func TestNativeFullResponderGuardGenuineF1NoPeerRAndRetirement(t *testing.T) {
	s, c, r := nativeResponderFixture(t)
	_, peer := localRoleReady(t, findNodeRoleTarget, domain.NodeTypeClient)
	pair := localRolePair(t, s, peer)
	localRolePeerDeclaration(t, pair.acceptedProof, false)
	localRolePeerDeclaration(t, pair.dialedProof, true)

	rows, begin, end := nativeResponderCensus(t, s, c)
	if err := r.GuardCurrentForService(s, rows, begin, end); err != nil {
		t.Fatal("genuine live F1/immutable Ready R rejected", err)
	}
	// Start the reconnect window with the original session already established.
	first := rows[0]
	begin = end
	if !pair.fixtureOwner.stopAndJoin(t) {
		t.Fatal("original TLS transport did not stop")
	}
	censusNow := func() ([]RouteWireCensusEndpoint, time.Duration) {
		t.Helper()
		at, err := trustedclock.SinceBoot()
		if err != nil {
			t.Fatal(err)
		}
		current, err := c.RouteWireCensus(begin, at)
		if err != nil {
			t.Fatal(err)
		}
		return current, at
	}
	closed, gapEnd := censusNow()
	if len(closed) != 1 || closed[0].SessionID != first.SessionID || closed[0].Interval.EndAfter >= gapEnd || r.GuardCurrentForService(s, closed, begin, gapEnd) == nil {
		t.Fatal("disconnected census supplied live F1 evidence", closed)
	}

	replacement := localRolePair(t, s, peer)
	localRolePeerDeclaration(t, replacement.dialedProof, true)
	current, end := censusNow()
	if len(current) != 2 {
		t.Fatalf("reconnect census has %d sessions, want original and replacement", len(current))
	}
	old, live := current[0], current[1] // census is ordered by ConnID
	if old != closed[0] || old.ConnID != first.ConnID || old.Peer != live.Peer ||
		live.ConnID != replacement.inbound.id || live.ConnID == old.ConnID || live.SessionID == old.SessionID ||
		old.Interval.EndAfter > live.Interval.BeginBefore || live.Interval.EndBefore != end {
		t.Fatal("census did not separate the two lifetimes of the same peer", current)
	}
	if err := r.GuardCurrentForService(s, current, begin, end); err != nil {
		t.Fatal("original census rejected the live replacement", err)
	}
	replacement.inbound.end()
	if r.GuardCurrentForService(s, current, begin, end) == nil {
		t.Fatal("retired replacement supplied live evidence")
	}
}
func TestNativeFullResponderGuardRejectsForeignOriginalBindings(t *testing.T) {
	s, c, r := nativeResponderFixture(t)
	_, peer := localRoleReady(t, findNodeRoleTarget, domain.NodeTypeClient)
	pair := localRolePair(t, s, peer)
	rows, begin, end := nativeResponderCensus(t, s, c)
	for _, mode := range []string{"unpublished", "role", "session", "peer", "direction", "ConnID", "foreign-service", "nil-ready"} {
		t.Run(mode, func(t *testing.T) {
			changed := append([]RouteWireCensusEndpoint(nil), rows...)
			life := pair.inbound.life
			life.mu.Lock()
			saved := life.findNode.published
			role := s.localFindNodeRole
			switch mode {
			case "unpublished":
				life.findNode.published = false
			}
			life.mu.Unlock()
			expected := s
			ready := r.ready
			switch mode {
			case "role":
				s.localFindNodeRole = findNodeRoleTarget
			case "session":
				changed[0].SessionID[0] ^= 1
			case "peer":
				changed[0].Peer = domain.PeerIdentityFromWire(s.Address())
			case "direction":
				changed[0].Direction = domain.PeerDirectionOutbound
			case "ConnID":
				changed[0].ConnID++
			case "foreign-service":
				expected = peer
			case "nil-ready":
				r.ready = nil
			}
			err := r.GuardCurrentForService(expected, changed, begin, end)
			r.ready = ready
			life.mu.Lock()
			life.findNode.published = saved
			s.localFindNodeRole = role
			life.mu.Unlock()
			if err == nil {
				t.Fatal("foreign/missing original evidence accepted", mode)
			}
		})
	}
}
func TestNativeFullResponderGuardNoNegotiatedF1IsUnavailable(t *testing.T) {
	s, c, r := nativeResponderFixture(t)
	_, peer := localRoleReady(t, findNodeRoleOff, domain.NodeTypeClient)
	localRolePair(t, s, peer)
	rows, begin, end := nativeResponderCensus(t, s, c)
	if r.GuardCurrentForService(s, rows, begin, end) == nil {
		t.Fatal("ordinary V2 census was renamed into F1/R proof")
	}
}
func TestNativeFullResponderRejectsForeignNativePlanBeforeConstruction(t *testing.T) {
	cfg, id := readyTestInputs(t)
	cfg.ListenAddress = "240.70.1.2:64646"
	cfg.BootstrapPeers = []string{"240.70.2.2:64646"}
	cfg.DisableDirectMessages = true
	cfg.ListenerSet = true
	cfg.ListenerEnabled = true
	cfg.AllowPrivatePeers = true
	for _, mode := range []string{"loopback", "public", "client", "DM", "proxy", "bootstrap", "zero-window", "listener-seeded", "listener-partial", "dialer-empty", "dialer-partial", "unknown-role"} {
		t.Run(mode, func(t *testing.T) {
			bad := cfg
			window := [32]byte{9}
			seed := 0
			role := domain.RouteWireListener
			switch mode {
			case "loopback":
				bad.ListenAddress = "127.0.0.1:64646"
			case "public":
				bad.ListenAddress = "8.8.8.8:64646"
			case "client":
				bad.Type = config.NodeTypeClient
			case "DM":
				bad.DisableDirectMessages = false
			case "proxy":
				bad.ProxyAddress = "127.0.0.1:9050"
			case "bootstrap":
				bad.BootstrapPeers = []string{"127.0.0.1:64646"}
			case "zero-window":
				window = [32]byte{}
			case "listener-seeded":
				seed = 10000
			case "listener-partial":
				seed = 1
			case "dialer-empty":
				role = domain.RouteWireDialer
			case "dialer-partial":
				role, seed = domain.RouteWireDialer, 9999
			case "unknown-role":
				role = domain.RouteWireDialRole("unknown")
			}
			s, c, r, cleanup, err := NewD1NativeFullResponderWithRouteWireCensus(bad, id, nil, 4, window, seed, role)
			if err == nil || s != nil || c != nil || r != nil || cleanup != nil {
				t.Fatal("foreign native plan constructed", mode, err)
			}
		})
	}
}

func TestNativeFullResponderOriginalSingleInitiatorSeedMatrix(t *testing.T) {
	for _, test := range []struct {
		name  string
		role  domain.RouteWireDialRole
		seed  int
		slots int
	}{{"dialer", domain.RouteWireDialer, 10000, 1}, {"listener", domain.RouteWireListener, 0, 0}} {
		t.Run(test.name, func(t *testing.T) {
			cfg, id := readyTestInputs(t)
			cfg.ListenAddress = "240.70.1.2:64646"
			cfg.BootstrapPeers = []string{"240.70.2.2:64646"}
			cfg.DisableDirectMessages = true
			cfg.ListenerSet, cfg.ListenerEnabled, cfg.AllowPrivatePeers = true, true, true
			s, census, readout, cleanup, err := NewD1NativeFullResponderWithRouteWireCensus(cfg, id, nil, 4, [32]byte{9}, test.seed, test.role)
			if err != nil {
				t.Fatal("original single-initiator tuple refused", err)
			}
			defer func() { cleanup(); s.WaitBackground() }()
			if census == nil || readout == nil || !readout.boundTo(s) || s.connManager.config.MaxSlotsFn() != test.slots {
				t.Fatal("original role/Ready/census/dial binding missing")
			}
			count := 0
			snapshot := s.routingTable.Snapshot()
			for i := 1; i <= 10000; i++ {
				if _, found := snapshot.Routes[loadstandRouteWireSeedIdentity(uint32(i))]; found {
					count++
				}
			}
			if count != test.seed {
				t.Fatal("receiver was preseeded or sender lost its original routes", count, test.seed)
			}
		})
	}
}

// The Native fixture must select the same original N-in construction BEFORE
// building its one Service, not merely report the same Responder/P0 scalars.
func TestNativeFullResponderOriginalUnknownInboundComposition(t *testing.T) {
	s, census, readout := nativeResponderFixture(t)
	r := readout.ready
	store := s.localContactPinStore()
	if !readout.boundTo(s) || !r.checked || !r.finalized || !r.bindings(s) || !r.registeredBindings(s) || census.source != s.k3Registered || r.originalRegisteredSource != census.source || r.originalRegisteredService != s {
		t.Fatal("Native lost original Ready/census construction binding")
	}
	producer := s.inboundPins
	if producer == nil || producer != r.originalInbound || producer.service != s || producer.store != store || store != r.store || producer.wake != r.originalInboundWake || producer.wake == nil || cap(producer.wake) != 1 {
		t.Fatal("Native has no original Unknown producer/store/wake")
	}
	if !r.originalOptions.loadedInbound || !r.originalOptions.ensureUnknownInbound || r.originalOptions.registered == nil || r.originalOptions.ownDM != nil || r.originalOptions.contactReconciliation || r.originalOptions.signingGate != nil {
		t.Fatal("Native selected an incomplete or unrelated construction")
	}
	store.mu.Lock()
	journal := store.ninJournal
	valid := store.ninFormat3 && journal != nil && journal.strictConfirmed() && journal.phase == ninUnknown && journal.rows == 1 && journal.arena == nil && store.inboundAllocations == 0 && store.inboundConfirmed == 0
	store.mu.Unlock()
	if !valid {
		t.Fatal("Native startup did not preserve strict Unknown/no-earned-class state")
	}
	if s.r2OwnDMOwner != nil || s.identityResolver.recordAdmission != nil {
		t.Fatal("Native N-in construction activated K2 or charged R/R2")
	}
	cfg, id := readyTestInputs(t)
	ordinary := NewService(cfg, id, nil)
	n2OwnedServiceCleanup(t, ordinary)
	if ordinary.localFindNodeRole != findNodeRoleOff || ordinary.inboundPins != nil || ordinary.k3Registered != nil || ordinary.localContactPinStore().ninFormat3 {
		t.Fatal("ordinary construction inherited Native N-in/Responder/census")
	}
}
