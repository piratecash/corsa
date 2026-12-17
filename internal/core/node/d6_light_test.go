package node

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/findnode"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Both endpoints dial R. Neither has a listener or a mesh DM path.
func lightChain(t *testing.T) (*Service, *Service, *Service, *identity.Identity, *identity.Identity) {
	t.Helper()
	return lightChainWith(t, true, nil)
}

func lightChainWith(t *testing.T, datagrams bool, store ConversationControlStore) (*Service, *Service, *Service, *identity.Identity, *identity.Identity) {
	t.Helper()
	start := func(addr string) (*Service, *identity.Identity) {
		cfg, id := readyTestInputs(t)
		cfg.ListenAddress = freeAddress(t)
		cfg.EnableDatagramV1, cfg.HoldDMUntilReachable = datagrams, true
		bus := ebus.New()
		t.Cleanup(bus.Shutdown)
		cfg = deriveTestAdvertisePort(cfg)
		var s *Service
		var err error
		if addr == "" {
			s, err = NewXORLookupService(cfg, id, bus)
		} else {
			cfg.Type = domain.NodeTypeClient
			cfg.ConnectOnly, cfg.BootstrapPeers = addr, []string{addr}
			s, err = NewLightDHTService(cfg, id, bus)
		}
		if err != nil {
			t.Fatal(err)
		}
		s.router = d4NoMesh{}
		if store != nil {
			s.RegisterConversationControlStore(store)
		}
		if addr == "" {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		} else if s.CanForward() || s.cfg.EffectiveListenerEnabled() || s.d2DiscoveryEnabled() || slices.Contains(s.Services(), "relay") || slices.Contains(s.localHandshakeCapabilities(), domain.CapMeshDatagramTransitV1) {
			t.Fatal("light client enabled transit, listener or sampling")
		}
		ctx, cancel := context.WithCancel(t.Context())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		return s, id
	}
	r, _ := start("")
	a, ka := start(r.cfg.ListenAddress)
	b, kb := start(r.cfg.ListenAddress)
	waitFor(t, 8*time.Second, "outbound light sessions", func() bool {
		for _, client := range []*Service{a, b} {
			peer := domain.PeerIdentityFromWire(client.Address())
			if client.DHTStats().XORNeighbors != 1 || r.d2Select(domain.PeerIdentity{}, peer, domain.PeerIdentity{}, true).id != peer {
				return false
			}
		}
		return true
	})
	return a, r, b, ka, kb
}

func TestLightDHTEndpoints(t *testing.T) {
	a, r, b, ka, kb := lightChain(t)
	var zero domain.PeerIdentity
	target := domain.PeerIdentityFromWire(kb.Address)
	source := domain.PeerIdentityFromWire(ka.Address)
	if r.DHTStats().XORNeighbors != 0 {
		t.Fatal("counted light clients as relays")
	}
	for _, delivery := range []bool{false, true} {
		other := domain.PeerIdentityFromWire(mustGenerateIdentity(t).Address)
		if !r.d2Select(zero, other, zero, delivery).id.IsZero() {
			t.Fatal("selected client for transit")
		}
		if r.d2Select(zero, target, zero, delivery).id != target {
			t.Fatal("missing exact light target")
		}
	}
	if _, err := b.LookupLocalD2(t.Context(), source); err != nil {
		t.Fatalf("reverse signed lookup: %v", err)
	}
	hop := a.d2NextHop(zero, target)
	if hop.id.String() != r.Address() {
		t.Fatal("missing signed XOR relay")
	}
	messageID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	msg := incomingMessage{ID: messageID, Topic: "dm", Sender: a.Address(), Recipient: b.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second), Body: sealDMBody(t, ka, kb.Address, identity.BoxPublicKeyBase64(kb.BoxPublicKey))}
	if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
		t.Fatalf("send: %v %s", ok, code)
	}
	waitFor(t, 10*time.Second, "signed DHT receipt on light origin", func() bool { return a.DHTStats().DeliveredDHT == 1 })
	if stats := a.DHTStats(); stats.MeshFallbacks != 0 || stats.LookupSuccesses != 1 {
		t.Fatalf("unexpected delivery stats: %+v", stats)
	}
	b.gossipMu.RLock()
	defer b.gossipMu.RUnlock()
	if msgs := b.topics["dm"]; len(msgs) != 1 || string(msgs[0].Payload) != msg.Body {
		t.Fatal("message missing at light endpoint")
	}
}

func TestLightDHTKeys(t *testing.T) {
	a, _, b, _, kb := lightChain(t)
	target := domain.PeerIdentityFromWire(kb.Address)
	req, err := domain.NewLayerKeyRequest(a.LayerNetwork(), target, domain.LayerKindMLKEM768, domain.None[domain.LayerKeyAnnouncement]())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	result, err := a.EnsureLayerKey(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := result.Key.Get()
	want, err := b.OwnLayerKey()
	if err != nil || !ok || !announcementOf(want).Names(got) || !result.LiveAnswer().Valid() || a.DHTStats().LookupSuccesses != 1 {
		t.Fatalf("missing verified key from light endpoint: %v", err)
	}
	d := &b.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.issued) != 1 {
		t.Fatal("key exchange bypassed DHT")
	}
}

// A signed peer can ignore our advertisement. Feed both kinds of lookup
// to the actual reader with a second live link to the requested target.
func TestLightDHTRefusesTransit(t *testing.T) {
	cfg, id := readyTestInputs(t)
	cfg.Type = domain.NodeTypeClient
	client, err := NewLightDHTService(cfg, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.WaitBackground)
	_, source := localRoleReady(t, findNodeRoleResponder, domain.NodeTypeFull)
	_, target := localRoleReady(t, findNodeRoleResponder, domain.NodeTypeFull)
	from := localRolePair(t, client, source)
	to := localRolePair(t, client, target)
	client.peerMu.RLock()
	path := &d4Path{up: client.connEntryByIDLocked(from.inbound.id).core, down: client.connEntryByIDLocked(to.inbound.id).core}
	client.peerMu.RUnlock()
	if client.d4Reserve(path) {
		t.Fatal("light client admitted a transit ticket")
	}
	_, request := ownedReceiveWire(t, domain.PeerIdentityFromWire(target.Address()))
	for _, prefix := range []domain.FindNodeRequestID{0, d4Prefix} {
		request.ID = prefix | 17
		wire, err := protocol.MarshalFindNodeRequest(request)
		if err != nil || from.outbound.netCore.SendRaw(append(wire, '\n')) != netcore.SendOK {
			t.Fatalf("send: %v", err)
		}
		if err := client.dispatchOwnedFindNodeReceive(ownedAnswerReadOriginalInbound(t, client, from)); !errors.Is(err, findnode.ErrUnauthenticated) {
			t.Fatalf("foreign request %#x: %v", request.ID, err)
		}
	}
}
