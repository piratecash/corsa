package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

type d4NoMesh struct{}

func (d4NoMesh) Route(protocol.Envelope) RoutingDecision { return RoutingDecision{} }

// Block the first receipt until the origin has lost the original circuit.
type d4PauseStore struct {
	staticResultMessageStore
	arrived chan struct{}
	resume  chan struct{}
}

func (s *d4PauseStore) StoreMessage(ctx context.Context, _ protocol.Envelope, _ StoreMode) StoreResult {
	select {
	case s.arrived <- struct{}{}:
		select {
		case <-s.resume:
		case <-ctx.Done():
			return StoreFailed
		}
	default:
	}
	return StoreInserted
}

func TestD4Delivery(t *testing.T) {
	t.Run("classic", func(t *testing.T) { testD4(t, false, nil) })
	t.Run("layered_after_disconnect", func(t *testing.T) { testD4(t, true, nil) })
	t.Run("lost_receipt", func(t *testing.T) {
		testD4(t, false, &d4PauseStore{arrived: make(chan struct{}, 1), resume: make(chan struct{})})
	})
}
func testD4(t *testing.T, cut bool, pause *d4PauseStore) {
	var nodes [4]*Service
	var keys [4]*identity.Identity
	var ids [4]domain.PeerIdentity
	for i := range keys {
		_, keys[i] = readyTestInputs(t)
		ids[i] = domain.PeerIdentityFromWire(keys[i].Address)
	}
	if !d2Closer(ids[2], ids[1], ids[3]) {
		ids[2], ids[1] = ids[1], ids[2]
		keys[2], keys[1] = keys[1], keys[2]
	}
	addr := ""
	for i := 3; i >= 0; i-- {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = freeAddress(t)
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1, cfg.HoldDMUntilReachable = true, true, true, true
		if addr != "" {
			cfg.ConnectOnly = addr
			cfg.BootstrapPeers = []string{addr}
		}
		s, err := NewXORLookupService(cfg, keys[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		s.router = d4NoMesh{}
		if i == 3 {
			if pause != nil {
				s.RegisterMessageStore(pause)
			}
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		}
		ctx, cancel := context.WithCancel(t.Context())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		nodes[i] = s
		addr = cfg.ListenAddress
	}
	waitFor(t, 8*time.Second, "D4 links", func() bool {
		for i := 0; i < 3; i++ {
			if nodes[i].d2Select(domain.PeerIdentity{}, ids[i+1], domain.PeerIdentity{}, true).id != ids[i+1] {
				return false
			}
		}
		return true
	})
	a, target := nodes[0], nodes[3]
	// The dead end dials A, so the first hop is inbound at A. It has
	// no path to T. Losing that exact link must retry via R1 and R2.
	var dead *identity.Identity
	if cut {
		cfg, key := readyTestInputs(t)
		for !d2Closer(domain.PeerIdentityFromWire(key.Address), ids[1], ids[3]) {
			var err error
			key, err = identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
		}
		dead = key
		cfg.ListenAddress = freeAddress(t)
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		cfg.ConnectOnly = addr
		cfg.BootstrapPeers = []string{addr}
		s, err := NewXORLookupService(cfg, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		s.router = d4NoMesh{}
		ctx, cancel := context.WithCancel(t.Context())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		waitFor(t, 6*time.Second, "dead end is preferred", func() bool {
			return a.d2Select(domain.PeerIdentity{}, ids[3], domain.PeerIdentity{}, true).id.String() == key.Address
		})
	}
	messageID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	msg := incomingMessage{ID: messageID, Topic: "dm", Sender: a.Address(), Recipient: target.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second), Body: sealDMBody(t, keys[0], keys[3].Address, identity.BoxPublicKeyBase64(keys[3].BoxPublicKey))}
	ref := domain.MessageRef{Topic: "dm", ID: string(msg.ID), Sender: msg.Sender, Recipient: msg.Recipient}
	if cut {
		msg.Body = sealLayeredDMToKeyForTest(t, keys[0], keys[3], layerKeyForTest(t, keys[3]), ref, layeredDMBody, msg.CreatedAt)
	}
	if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
		t.Fatalf("send: %v %s", ok, code)
	}
	id := a.ownMessageIdentity(msg.ID, target.Address())
	defer func() {
		if t.Failed() {
			for i, s := range nodes {
				d := &s.localD2.delivery
				d.mu.Lock()
				t.Log(i, "paths", len(d.paths), "active", d.sending)
				for _, p := range d.paths {
					t.Log(i, p.flows)
				}
				d.mu.Unlock()
				s.localD2.mu.Lock()
				t.Log(i, s.localD2.starts)
				s.localD2.mu.Unlock()
			}
		}
	}()
	if cut {
		var selected localD2Link
		waitFor(t, 6*time.Second, "first lookup in flight", func() bool {
			a.localD2.mu.Lock()
			defer a.localD2.mu.Unlock()
			for _, q := range a.localD2.pending {
				if q.neighbor.String() == dead.Address {
					selected = q.next
					return true
				}
			}
			return false
		})
		selected.core.Close()
	}
	if pause != nil {
		select {
		case <-pause.arrived:
		case <-time.After(7 * time.Second):
			t.Fatal("target did not receive first DM")
		}
		first := a.d2NextHop(domain.PeerIdentity{}, ids[1]).link
		first.core.Close()
		close(pause.resume)
		waitFor(t, 15*time.Second, "original path closed and peer reconnected", func() bool {
			a.localD2.delivery.mu.Lock()
			idle := !a.localD2.delivery.sending
			a.localD2.delivery.mu.Unlock()
			next := a.d2Select(domain.PeerIdentity{}, ids[1], domain.PeerIdentity{}, true)
			return idle && next.id == ids[1] && next.link.core != first.core
		})
		// Move only this outbox row past its ordinary backoff.
		a.deliveryMu.Lock()
		entry := a.awaitingDelivered[id]
		if entry == nil || entry.Attempts != 1 {
			a.deliveryMu.Unlock()
			t.Fatal("lost receipt settled or double charged the DM")
		}
		entry.ClaimedAt = time.Now().Add(-time.Minute)
		entry.LastEmittedAt = entry.ClaimedAt
		entry.NextAttemptAt = time.Now()
		a.deliveryMu.Unlock()
	}
	waitFor(t, 12*time.Second, "signed DHT receipt returned", func() bool {
		a.deliveryMu.RLock()
		defer a.deliveryMu.RUnlock()
		return a.awaitingDelivered[id] == nil
	})
	a.localD2.mu.Lock()
	starts := a.localD2.starts
	a.localD2.mu.Unlock()
	if starts[2].IsZero() || !starts[0].IsZero() || (cut || pause != nil) == starts[1].IsZero() {
		t.Fatalf("incorrect query charges %v", starts)
	}
	opened, err := target.envelopeReader.OpenForMessage(keys[3], ref, identity.PublicKeyBase64(keys[0].PublicKey), msg.Body)
	if err != nil || opened.Message == nil || cut && opened.Message.Body != layeredDMBody || !cut && opened.Message.Body != "test-body" {
		t.Fatalf("opening delivered body: %v", err)
	}
	msg.Via = "loopback"
	if stored, _, code := target.storeIncomingMessage(t.Context(), msg, true); stored || code != "" {
		t.Fatalf("mesh duplicate: %v %s", stored, code)
	}
	for i, s := range nodes {
		s.gossipMu.RLock()
		msgs := s.topics["dm"]
		want := i == 0 || i == 3
		ok := len(msgs) == 0 && !want || want && len(msgs) == 1 && string(msgs[0].Payload) == msg.Body
		s.gossipMu.RUnlock()
		if !ok {
			t.Fatalf("node %d: %d messages", i, len(msgs))
		}
	}
}

func TestD4TicketAndFlowLimits(t *testing.T) {
	var d d4Delivery
	now := time.Now()
	for i := range 16 {
		key := domain.FindNodeChallenge{byte(i)}
		if !d.issue(key, now) || d.issue(key, now.Add(time.Second)) {
			t.Fatal("ticket replay or refused fresh ticket")
		}
	}
	if d.issue(domain.FindNodeChallenge{100}, now.Add(59*time.Second)) || d.issue(domain.FindNodeChallenge{}, now.Add(59*time.Second)) {
		t.Fatal("evicted a live ticket")
	}
	if !d.issue(domain.FindNodeChallenge{100}, now.Add(time.Minute)) {
		t.Fatal("expired tickets blocked fresh lookup")
	}
	var flow d4Flow
	if flow.charge(0) || flow.charge(d4Chunk+1) {
		t.Fatal("bad chunk")
	}
	for range d4MaxBytes / d4Chunk {
		if !flow.charge(d4Chunk) {
			t.Fatal("early refusal")
		}
	}
	if flow.charge(1) {
		t.Fatal("byte limit exceeded")
	}
	flow = d4Flow{}
	for range d4MaxChunks {
		if !flow.charge(1) {
			t.Fatal("early chunk refusal")
		}
	}
	if flow.charge(1) {
		t.Fatal("chunk limit exceeded")
	}
}

func TestXORLookupSlowRefresh(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := &Service{runCtx: ctx, runCancel: cancel, localD2: &localD2Lookup{xorRelay: true, loopbackDiscovery: true}}
	defer func() { cancel(); s.stopOwnedFindNodeLoops() }()
	d := &s.localD2.discovery
	now := time.Now()
	d.nextRequest = now.Add(time.Hour)
	s.refreshD2(now)
	if len(d.pending) != 0 {
		t.Fatal("refresh before startup")
	}
	d.refreshAfter = now
	s.refreshD2(now)
	s.refreshD2(now.Add(20 * time.Minute))
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pending) != 1 || d.pending[0].bucket != 0 || d.refreshRange != 1 || !d.nextRequest.Equal(now.Add(time.Hour)) {
		t.Fatal("refresh must not start a burst or reset budget")
	}
}
