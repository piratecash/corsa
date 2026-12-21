package node

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync/atomic"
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
	r, _ := startD6Node(t, freeAddress(t), datagrams, store, nil)
	a, ka := startD6Node(t, freeAddress(t), datagrams, store, nil, r.cfg.ListenAddress)
	b, kb := startD6Node(t, freeAddress(t), datagrams, store, nil, r.cfg.ListenAddress)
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

func startD6Node(t *testing.T, listen string, datagrams bool, store ConversationControlStore, reconnect <-chan struct{}, addrs ...string) (*Service, *identity.Identity) {
	cfg, id := readyTestInputs(t)
	cfg.ListenAddress = listen
	cfg.MaxSaneHops = 1
	cfg.EnableDatagramV1, cfg.HoldDMUntilReachable = datagrams, true
	bus := ebus.New()
	t.Cleanup(bus.Shutdown)
	cfg = deriveTestAdvertisePort(cfg)
	var s *Service
	var err error
	if len(addrs) == 0 {
		s, err = NewXORLookupService(cfg, id, bus)
	} else {
		cfg.Type = domain.NodeTypeClient
		cfg.BootstrapPeers = addrs
		cfg.MaxOutgoingPeers = len(addrs)
		if len(addrs) == 1 {
			cfg.ConnectOnly = addrs[0]
		}
		s, err = NewLightDHTService(cfg, id, bus)
	}
	if err != nil {
		t.Fatal(err)
	}
	s.router = d4NoMesh{}
	if store != nil {
		s.RegisterConversationControlStore(store)
	}
	if len(addrs) == 0 {
		s.connManager.config.MaxSlotsFn = func() int { return 0 }
	} else if s.CanForward() || s.cfg.EffectiveListenerEnabled() || s.d2DiscoveryEnabled() || slices.Contains(s.Services(), "relay") || slices.Contains(s.localHandshakeCapabilities(), domain.CapMeshDatagramTransitV1) {
		t.Fatal("light client enabled transit, listener or sampling")
	}
	if reconnect != nil {
		dial := s.connManager.config.DialFn
		var calls atomic.Int32
		s.connManager.config.DialFn = func(ctx context.Context, peers []domain.PeerAddress) (DialResult, error) {
			if int(calls.Add(1)) > len(addrs) {
				select {
				case <-ctx.Done():
					return DialResult{}, ctx.Err()
				case <-reconnect:
				}
			}
			return dial(ctx, peers)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	_, stop := startTestService(t, ctx, cancel, s)
	t.Cleanup(stop)
	return s, id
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
	relay := func() *Service {
		t.Helper()
		cfg, id := readyTestInputs(t)
		s, err := NewXORLookupService(cfg, id, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.WaitBackground)
		return s
	}
	source, target := relay(), relay()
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

func startD6RelayPair(t *testing.T, datagrams bool) (*Service, *Service) {
	t.Helper()
	r1, _ := startD6Node(t, freeAddress(t), datagrams, nil, nil)
	// ConnectionManager selects at most one automatic candidate per IP.
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	r2, _ := startD6Node(t, addr, datagrams, nil, nil)
	return r1, r2
}

// Both endpoints have only outbound connections. Neither the message
// router nor the datagram layer can carry traffic between them.
func TestD63LightFailoverAndReconnect(t *testing.T) {
	r1, r2 := startD6RelayPair(t, false)
	relays := []string{r1.cfg.ListenAddress, r2.cfg.ListenAddress}
	reconnect := make(chan struct{})
	a, ka := startD6Node(t, freeAddress(t), false, nil, reconnect, relays...)
	b, kb := startD6Node(t, freeAddress(t), false, nil, nil, relays...)
	target := domain.PeerIdentityFromWire(kb.Address)
	var zero domain.PeerIdentity
	hop := func() d2Peer { return a.d2Select(zero, target, zero, true) }
	defer func() {
		if t.Failed() {
			for _, s := range []*Service{a, b, r1, r2} {
				t.Logf("%s %+v slots=%+v", s.cfg.ListenAddress, s.DHTStats(), s.connManager.Slots())
			}
		}
	}()
	waitFor(t, 10*time.Second, "both relays at both endpoints", func() bool {
		return a.DHTStats().XORNeighbors == 2 && b.DHTStats().XORNeighbors == 2 &&
			r1.d2Select(zero, target, zero, true).id == target && r2.d2Select(zero, target, zero, true).id == target
	})
	send := func() messageIdentity {
		t.Helper()
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		msg := incomingMessage{ID: id, Topic: "dm", Sender: a.Address(), Recipient: b.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second), Body: sealDMBody(t, ka, kb.Address, identity.BoxPublicKeyBase64(kb.BoxPublicKey))}
		if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
			t.Fatalf("send: %v %s", ok, code)
		}
		return a.ownMessageIdentity(id, b.Address())
	}
	delivered := func(id messageIdentity, n int) {
		t.Helper()
		waitFor(t, 9*time.Second, "signed DHT receipt", func() bool {
			d := &a.localD2.delivery
			d.mu.Lock()
			idle := d.sending == (messageIdentity{})
			d.mu.Unlock()
			if !idle || a.DHTStats().DeliveredDHT != uint64(n) {
				return false
			}
			a.deliveryMu.RLock()
			defer a.deliveryMu.RUnlock()
			return a.awaitingDelivered[id] == nil
		})
		b.gossipMu.RLock()
		defer b.gossipMu.RUnlock()
		seen := 0
		for _, msg := range b.topics["dm"] {
			if msg.ID == id.MessageID {
				seen++
			}
		}
		if seen != 1 || len(b.topics["dm"]) != n {
			t.Fatalf("recipient got %d copies, total %d", seen, len(b.topics["dm"]))
		}
	}
	first := hop()
	delivered(send(), 1)
	first.link.core.Close()
	waitFor(t, 6*time.Second, "alternate XOR neighbor", func() bool {
		next := hop()
		return a.DHTStats().XORNeighbors == 1 && next.id != first.id && !next.id.IsZero()
	})
	delivered(send(), 2)
	second := hop()
	second.link.core.Close()
	waitFor(t, 6*time.Second, "isolated sender", func() bool { return a.DHTStats().XORNeighbors == 0 && hop().id.IsZero() })
	pending := send()
	waitFor(t, 4*time.Second, "message held while offline", func() bool {
		a.deliveryMu.RLock()
		defer a.deliveryMu.RUnlock()
		e := a.awaitingDelivered[pending]
		return e != nil && e.Hold == holdUnreachable && e.Attempts == 0 && e.waitingD4
	})
	close(reconnect)
	waitFor(t, 15*time.Second, "fresh D4 session", func() bool {
		h := hop()
		return h.link.core != nil && h.link.core != first.link.core && h.link.core != second.link.core
	})
	delivered(pending, 3)
	if stats := a.DHTStats(); stats.DeliveredMesh != 0 || stats.MeshFallbacks != 0 || stats.LookupSuccesses != 3 || a.isPeerReachable(target) {
		t.Fatalf("unexpected route or stats: %+v", stats)
	}
	d := a.localD2
	d.mu.Lock()
	starts := d.starts
	d.mu.Unlock()
	if starts[0].IsZero() || !starts[0].Before(starts[1]) || !starts[1].Before(starts[2]) {
		t.Fatalf("reconnecting reset lookup accounting: %v", starts)
	}
}
