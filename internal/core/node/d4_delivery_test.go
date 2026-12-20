package node

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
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
func d4TestChain(t *testing.T, pause *d4PauseStore, maxHops int) ([4]*Service, [4]*identity.Identity, [4]domain.PeerIdentity) {
	t.Helper()
	return dhtTestChain(t, pause, maxHops, false)
}

func dhtTestChain(t *testing.T, pause *d4PauseStore, maxHops int, mesh bool) ([4]*Service, [4]*identity.Identity, [4]domain.PeerIdentity) {
	t.Helper()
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
		cfg.MaxSaneHops = maxHops
		if mesh {
			cfg.AnnounceInterval = 250 * time.Millisecond
		}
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
		if !mesh {
			s.router = d4NoMesh{}
		} else if i == 0 {
			s.router = &d5MeshProbe{Router: s.router}
		}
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
	for i := 0; i < 3; i++ {
		hop := nodes[i].d2Select(domain.PeerIdentity{}, ids[i+1], domain.PeerIdentity{}, true)
		if !hop.link.mainnet {
			t.Fatalf("unexpected session domain on link %d", i)
		}
	}
	return nodes, keys, ids
}

func testD4(t *testing.T, cut bool, pause *d4PauseStore) {
	nodes, keys, ids := d4TestChain(t, pause, 0)
	a, target := nodes[0], nodes[3]
	// The dead end dials A, so the first hop is inbound at A. It has
	// no path to T. Losing that exact link must retry via R1 and R2.
	var dead *identity.Identity
	if cut {
		addr := a.cfg.ListenAddress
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
			idle := a.localD2.delivery.sending == (messageIdentity{})
			a.localD2.delivery.mu.Unlock()
			next := a.d2Select(domain.PeerIdentity{}, ids[1], domain.PeerIdentity{}, true)
			return idle && next.id == ids[1] && next.link.core != first.core
		})
		if stats := a.DHTStats(); stats.DeliveredDHT+stats.DeliveredMesh+stats.DeliveredUnknown != 0 {
			t.Fatalf("lost receipt counted as delivery: %+v", stats)
		}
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
	// The target can authenticate the last hop even when the author
	// is not its direct neighbor. Account for R2 across both attempts.
	delivery := &target.localD2.delivery
	delivery.mu.Lock()
	for _, ticket := range delivery.issued {
		if ticket.from != ids[2] {
			t.Error("ticket was not charged to R2")
		}
	}
	if len(delivery.issued) == 0 {
		t.Error("no ticket retained after delivery")
	}
	delivery.mu.Unlock()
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

func TestD4UnreadableDMWithoutStoreStaysPending(t *testing.T) {
	nodes, keys, _ := d4TestChain(t, nil, 0)
	author, target := nodes[0], nodes[3]
	send := func(boxKey []byte) incomingMessage {
		t.Helper()
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		msg := incomingMessage{ID: id, Topic: "dm", Sender: author.Address(), Recipient: target.Address(),
			Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second)}
		// The outer layer and identity are current even when the box key is stale.
		to := &identity.Identity{Address: target.Address(), BoxPublicKey: boxKey}
		msg.Body = sealLayeredDMToKeyForTest(t, keys[0], to, layerKeyForTest(t, keys[3]), admissionRef(msg), layeredDMBody, msg.CreatedAt)
		if ok, _, code := author.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
			t.Fatalf("send: %v %s", ok, code)
		}
		return msg
	}
	idle := func() bool {
		d := &author.localD2.delivery
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.sending == (messageIdentity{})
	}
	good := send(keys[3].BoxPublicKey)
	waitFor(t, 12*time.Second, "readable D4 message acknowledged", func() bool {
		return author.DHTStats().DeliveredDHT == 1 && idle()
	})
	bad := send(mustGenerateIdentity(t).BoxPublicKey)
	_, err := target.envelopeReader.OpenForMessage(keys[3], admissionRef(bad), identity.PublicKeyBase64(keys[0].PublicKey), bad.Body)
	if outcome, ok := directmsg.SealedUnreadableOutcome(err); !ok || outcome != domain.LayerOpenOuterOpened {
		t.Fatalf("expected authentic envelope with unreadable inner copy: %v", err)
	}
	id := author.ownMessageIdentity(bad.ID, target.Address())
	waitFor(t, d4Lifetime+10*time.Second, "second D4 write and end of receipt wait", func() bool {
		author.deliveryMu.RLock()
		entry := author.awaitingDelivered[id]
		written := entry == nil || entry.confirmed()
		author.deliveryMu.RUnlock()
		return written && idle()
	})
	author.deliveryMu.RLock()
	entry := author.awaitingDelivered[id]
	pending := entry != nil && entry.confirmed() && entry.Attempts == 1 && !entry.NextAttemptAt.IsZero()
	author.deliveryMu.RUnlock()
	if stats := author.DHTStats(); !pending || stats.DeliveredDHT != 1 || stats.DeliveredMesh+stats.DeliveredUnknown != 0 {
		t.Fatalf("unreadable message lost its retry or got a receipt: pending=%v stats=%+v", pending, stats)
	}
	target.gossipMu.RLock()
	defer target.gossipMu.RUnlock()
	if msgs := target.topics["dm"]; len(msgs) != 1 || msgs[0].ID != good.ID || target.seen.Has(admissionRef(bad).Key()) {
		t.Fatal("unreadable message was retained or marked as seen")
	}
}

func TestD4TicketAndFlowLimits(t *testing.T) {
	var d d4Delivery
	now := time.Now()
	for i := range 16 {
		key := domain.FindNodeChallenge{byte(i)}
		from := domain.PeerIdentity{byte(i/4 + 1)}
		if !d.issue(key, from, now) || d.issue(key, domain.PeerIdentity{9}, now.Add(time.Second)) {
			t.Fatal("ticket replay or refused fresh ticket")
		}
	}
	if d.issue(domain.FindNodeChallenge{100}, domain.PeerIdentity{9}, now.Add(59*time.Second)) || d.issue(domain.FindNodeChallenge{}, domain.PeerIdentity{9}, now.Add(59*time.Second)) {
		t.Fatal("evicted a live ticket")
	}
	if !d.issue(domain.FindNodeChallenge{100}, domain.PeerIdentity{9}, now.Add(time.Minute)) {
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

func TestD4TicketQuotaAndAdmissionRollback(t *testing.T) {
	s := &Service{localD2: &localD2Lookup{xorRelay: true}}
	d := &s.localD2.delivery
	now := time.Now()
	a, b := domain.PeerIdentity{1}, domain.PeerIdentity{2}
	for i := range 4 {
		if !d.issue(domain.FindNodeChallenge{byte(i)}, a, now) {
			t.Fatal("refused a ticket within quota")
		}
	}
	key := domain.FindNodeChallenge{10}
	if d.issue(key, a, now) || !d.issue(key, b, now) {
		t.Fatal("quota must be per authenticated neighbor")
	}
	if d.issue(key, a, now.Add(time.Minute-time.Nanosecond)) || !d.issue(key, a, now.Add(time.Minute)) {
		t.Fatal("incorrect ticket expiration")
	}
	path := &d4Path{source: b, request: protocol.FindNodeRequest{Challenge: domain.FindNodeChallenge{11}}}
	if !s.d4Reserve(path) {
		t.Fatal("could not reserve target path")
	}
	d.refuseTarget(path)
	if len(d.issued) != 1 || len(d.paths) != 0 {
		t.Fatal("synchronous refusal charged a ticket or retained the path")
	}
	replacement := &d4Path{source: b, request: path.request}
	if !s.d4Reserve(replacement) {
		t.Fatal("refusal prevented a later admission")
	}
	defer d.refuseTarget(replacement)
	d.refuseTarget(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.issued) != 2 || len(d.paths) != 1 {
		t.Fatal("stale rollback removed a newer reservation")
	}
}

func TestD4SizeBeforeLookup(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.localD2 = &localD2Lookup{xorRelay: true}
	sender := registerSenderKey(t, s)
	env := protocol.Envelope{Topic: "dm", Sender: s.Address(), Recipient: sender.Address, CreatedAt: time.Now(), Payload: []byte(strings.Repeat("x", 74000))}
	if !s.d4Eligible(env) || !d4FrameFits(ownDMFrame(env)) {
		t.Fatal("ordinary classic envelope rejected")
	}
	env.Payload = []byte(strings.Repeat("x", 146463))
	if !s.d4Eligible(env) || d4FrameFits(ownDMFrame(env)) {
		t.Fatal("oversized DM must stay DHT-only and fail the frame size check")
	}
	env.Payload = []byte(strings.Repeat("x", protocol.MaxFrameLine-1))
	if d4FrameFits(ownDMFrame(env)) {
		t.Fatal("size check omitted ticket or framing")
	}
	env.Payload = []byte(strings.Repeat("<", 30000))
	if d4FrameFits(ownDMFrame(env)) {
		t.Fatal("size check ignored JSON escaping")
	}
}

func TestD4LegacyReceiptRequiresStore(t *testing.T) {
	for _, tc := range []struct {
		name string
		mesh bool
	}{{"first", false}, {"mesh_memory_only", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestService(t, config.NodeTypeFull)
			sender := registerSenderKey(t, s)
			msg := incomingMessage{ID: "legacy-d4", Topic: "dm", Sender: sender.Address, Recipient: s.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC(), Body: sealDMBody(t, sender, s.Address(), identity.BoxPublicKeyBase64(s.identity.BoxPublicKey))}
			s.messageStore = staticResultMessageStore{result: StoreFailed}
			if tc.mesh {
				if ok, _, code := s.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
					t.Fatalf("legacy mesh admission changed: %v %s", ok, code)
				}
				s.WaitBackground()
			}
			reply := make(chan protocol.DeliveryReceipt, 2)
			msg.d4Receipt = reply
			if ok, _, code := s.storeIncomingMessage(t.Context(), msg, true); ok || code != protocol.ErrCodeStoreDeferred {
				t.Fatalf("D4 accepted failed store: %v %s", ok, code)
			}
			s.WaitBackground()
			if len(reply) != 0 || (!tc.mesh && (s.seen.Has(admissionRef(msg).Key()) || len(s.topics["dm"]) != 0)) {
				t.Fatal("failed D4 write left a receipt or a duplicate mark")
			}
			s.messageStore = staticResultMessageStore{result: StoreInserted}
			if _, _, code := s.storeIncomingMessage(t.Context(), msg, true); code != "" {
				t.Fatalf("retry after storage recovery: %s", code)
			}
			s.WaitBackground()
			select {
			case receipt := <-reply:
				if receipt.Status != protocol.ReceiptStatusDelivered || receipt.MessageID != msg.ID || receipt.Signature == "" {
					t.Fatal("missing signed delivery receipt after recovery")
				}
			default:
				t.Fatal("no receipt after recovery")
			}
		})
	}
}

func TestD64OversizedOutboxDoesNotBlockNextDM(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.localD2 = &localD2Lookup{xorRelay: true}
	peer := registerSenderKey(t, s)
	now := time.Now().UTC()
	large := protocol.Envelope{ID: "large", Topic: "dm", Sender: s.Address(), Recipient: peer.Address, CreatedAt: now, Payload: []byte(strings.Repeat("x", protocol.MaxFrameLine))}
	next := large
	next.ID = "next"
	next.Payload = []byte(sealDMBody(t, s.identity, peer.Address, identity.BoxPublicKeyBase64(peer.BoxPublicKey)))
	journal := &stubFailureJournal{}
	s.deliveryFailureJournal = journal
	s.RegisterDeliveryOutbox(stubDeliveryOutbox{envelopes: []protocol.Envelope{large, next}})
	if len(journal.failed) != 1 || journal.failed[0] != envelopeRef(large) || len(s.awaitingDelivered) != 1 || s.awaitingDelivered[messageIdentityOf(next)] == nil {
		t.Fatalf("failed=%v, queued=%d", journal.failed, len(s.awaitingDelivered))
	}
}

func TestD64SeenRetryCapacity(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.localD2 = &localD2Lookup{xorRelay: true}
	now := time.Now().UTC()
	for _, id := range []protocol.MessageID{"a", "b", "c"} {
		s.registerAwaitingSeenAckLocked(protocol.DeliveryReceipt{MessageID: id, Sender: s.Address(), Recipient: "peer", Status: protocol.ReceiptStatusSeen, NegotiatedSignature: true}, now.Add(-time.Hour))
	}
	s.localD2.delivery.controlSending = true
	if len(s.planDueSeenAcks(now)) != 0 {
		t.Fatal("busy control consumed retries")
	}
	s.localD2.delivery.controlSending = false
	s.localD2.starts[0] = now
	if len(s.planDueSeenAcks(now)) != 0 {
		t.Fatal("exhausted budget consumed retries")
	}
	s.localD2.starts[0] = time.Time{}
	if len(s.planDueSeenAcks(now)) != 1 {
		t.Fatal("expected one control retry")
	}
	attempts := 0
	for _, entry := range s.awaitingSeenAck {
		attempts += entry.Attempts
	}
	if attempts != 1 {
		t.Fatalf("charged %d retries", attempts)
	}
}

func TestD64LegacyReceiptStaysOutOfMesh(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.localD2 = &localD2Lookup{xorRelay: true}
	r := protocol.DeliveryReceipt{MessageID: "old", Sender: s.Address(), Recipient: mustGenerateIdentity(t).Address, Status: protocol.ReceiptStatusSeen, DeliveredAt: time.Now().UTC()}
	s.peerMu.Lock()
	s.finishReceipt(receiptKeyOf(r), r, false)
	s.peerMu.Unlock()
	s.distributeReceipt(r)
	if len(s.receipts[r.Recipient]) != 0 || len(s.relayRetry) != 0 || len(s.awaitingSeenAck) != 1 {
		t.Fatal("legacy receipt should remain with the local retry owner")
	}
}
