package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestLocalD2ReservesLocalLookupWithinGlobalBudget(t *testing.T) {
	now := time.Unix(1000, 0)
	d := localD2Lookup{pending: make(map[domain.FindNodeRequestID]*localD2Request)}
	var relay *d2RelayStart
	for i := range 2 {
		relay = &d2RelayStart{from: domain.PeerIdentity{byte(i + 1)}}
		if !d.hasBudget(now, relay) {
			t.Fatal("relay refused too early")
		}
		d.recordStart(now, relay)
		d.pending[domain.FindNodeRequestID(i+1)] = &localD2Request{relay: relay}
	}
	later := now.Add(30 * time.Second)
	if d.hasBudget(later, relay) || !d.hasBudget(later, nil) {
		t.Fatal("relays consumed the local concurrency reservation")
	}
	clear(d.pending)
	if d.hasBudget(now, relay) || !d.hasBudget(now, nil) {
		t.Fatal("completed relays consumed the local start reservation")
	}
	d.recordStart(now, nil)
	if d.hasBudget(later.Add(-time.Nanosecond), nil) || d.hasBudget(now, relay) {
		t.Fatal("global start limit exceeded")
	}
	if !d.hasBudget(later, relay) || !d.hasBudget(later, nil) {
		t.Fatal("rolling window did not expire")
	}
	for range 3 {
		if !d.hasBudget(later, nil) {
			t.Fatal("local calls must be able to use all three slots")
		}
		d.recordStart(later, nil)
	}
	if d.hasBudget(later, relay) || d.hasBudget(later, nil) {
		t.Fatal("relay escaped global start limit")
	}
}

func TestLocalD2FourNodeLookup(t *testing.T) {
	var nodes [4]*Service
	var keys [4]*identity.Identity
	var ids [4]domain.PeerIdentity
	for i := range keys {
		key, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = key
		ids[i] = domain.PeerIdentityFromWire(key.Address)
	}
	// Assign the closer of the two random relay identities to R2 so the
	// chain has a strictly progressing hop for every choice of keys.
	if !d2Closer(ids[2], ids[1], ids[3]) {
		ids[1], ids[2] = ids[2], ids[1]
		keys[1], keys[2] = keys[2], keys[1]
	}
	neighbors := [][]domain.PeerIdentity{{ids[1]}, {ids[0], ids[2]}, {ids[1], ids[3]}, {ids[2]}}
	var addr string
	for i := 3; i >= 0; i-- {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = freeAddress(t)
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		if addr != "" {
			cfg.ConnectOnly = addr
			cfg.BootstrapPeers = []string{addr}
		}
		s, err := NewLocalD2Service(cfg, keys[i], nil, neighbors[i]...)
		if err != nil {
			t.Fatalf("node %d: %v", i, err)
		}
		if i == 3 {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		}
		ctx, cancel := context.WithCancel(context.Background())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		nodes[i] = s
		addr = cfg.ListenAddress
	}
	waitFor(t, 10*time.Second, "three authenticated loopback links", func() bool {
		for i, s := range nodes {
			for _, id := range neighbors[i] {
				if s.d2NextHop(domain.PeerIdentity{}, id).id != id {
					return false
				}
			}
		}
		return true
	})
	checkTopology := func() {
		t.Helper()
		for i, s := range nodes {
			members := f1Members(t, s).sessions
			if len(members) != len(neighbors[i]) {
				t.Fatalf("node %d has %d live F1 sessions, want %d", i, len(members), len(neighbors[i]))
			}
			for _, id := range neighbors[i] {
				if s.d2NextHop(domain.PeerIdentity{}, id).id != id {
					t.Fatalf("node %d lost expected neighbor %s", i, id)
				}
			}
		}
	}
	checkTopology()
	// An unknown identity has no signer in this topology. The caller's
	// deadline releases its slot and a subsequent genuine lookup succeeds.
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	unknown := ids[3]
	unknown[19] ^= 1
	if _, err := nodes[0].LookupLocalD2(ctx, unknown); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unreachable target: %v", err)
	}
	result, err := nodes[0].LookupLocalD2(t.Context(), ids[3])
	if err != nil || result.Answer.Target != ids[3] || result.Answer.PublicKey.Fingerprint() != ids[3].String() {
		t.Fatalf("A lookup: target %s, err %v", result.Answer.Target, err)
	}
	if err := protocol.VerifyFindNodeAnswer(result.Answer, result.Request, domain.MainnetID); err != nil {
		t.Fatalf("A could not verify T against original challenge: %v", err)
	}
	checkTopology()
	if c := nodes[2].bridgeCapture.intake.ResourceSnapshot().Intake; c.Answered != 1 {
		t.Fatalf("R2 forwarded %d answers, want 1", c.Answered)
	}
	if c := nodes[3].bridgeCapture.intake.ResourceSnapshot().Local.Local; c.Completed != 1 {
		t.Fatalf("T completed %d signatures, want 1", c.Completed)
	}
	t.Log("verified T signature at A over A → R1 → R2 → T with live degrees 1,2,2,1")
	// Two forwarded starts, including the cancelled search, still leave
	// R1 one local start. A third forwarded request cannot use it.
	if _, err := nodes[1].startLocalD2(t.Context(), ids[0], result.Request); !errors.Is(err, errD2Busy) {
		t.Fatalf("third relay: %v", err)
	}
	if _, err := nodes[1].LookupLocalD2(t.Context(), ids[2]); err != nil {
		t.Fatalf("reserved local lookup: %v", err)
	}
	if _, err := nodes[1].LookupLocalD2(t.Context(), ids[2]); !errors.Is(err, errD2Busy) {
		t.Fatalf("fourth start: %v", err)
	}
}

// Only the physical links are provisioned. None of the five Services is
// configured with its neighbors' identities or with a route to T.
func TestLocalD2XORNeighborReplacement(t *testing.T) {
	const (
		a = iota
		r1
		r2
		r3
		target
		count
	)
	var keys [count]*identity.Identity
	var ids [count]domain.PeerIdentity
	var addresses [count]string
	var nodes [count]*Service
	// In R1's first bucket A and R2 are closer to R1 than R3. R3 is
	// already authenticated but can enter that bucket only after the cut.
	// The two high bits below are expressed relative to T's identity.
	prefix := [count]byte{a: 0x00, r1: 0x80, r2: 0x00, r3: 0x40}
	for _, i := range []int{target, a, r1, r2, r3} {
		for {
			key, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			id := domain.PeerIdentityFromWire(key.Address)
			delta := id[0] ^ ids[target][0]
			if i != target && delta&0xc0 != prefix[i] {
				continue
			}
			keys[i], ids[i] = key, id
			break
		}
		addresses[i] = freeAddress(t)
	}
	// A → R1 and R1 → R2 → T → R3 → R1 are dial directions only.
	// Hold R1's first dial until R2 listens, then cut only that edge.
	dest := [count]int{r1, r2, target, r1, r3}
	r2Ready := make(chan struct{})
	var cut atomic.Bool
	for _, i := range []int{r1, r3, target, r2, a} {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = addresses[i]
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		cfg.ConnectOnly = addresses[dest[i]]
		cfg.BootstrapPeers = []string{cfg.ConnectOnly}
		s, err := NewLocalD2Service(cfg, keys[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		if i == r1 {
			dial := s.connManager.config.DialFn
			s.connManager.config.DialFn = func(ctx context.Context, addrs []domain.PeerAddress) (DialResult, error) {
				select {
				case <-ctx.Done():
					return DialResult{}, ctx.Err()
				case <-r2Ready:
				}
				if cut.Load() {
					return DialResult{}, errors.New("test: R1–R2 link down")
				}
				return dial(ctx, addrs)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		nodes[i] = s
		if i == r2 {
			close(r2Ready)
		}
	}
	adjacent := [count][]int{{r1}, {a, r2, r3}, {r1, target}, {r1, target}, {r2, r3}}
	topology := func() bool {
		for i, expected := range adjacent {
			if len(f1Members(t, nodes[i]).sessions) != len(expected) {
				return false
			}
			for _, peer := range expected {
				if nodes[i].d2NextHop(domain.PeerIdentity{}, ids[peer]).id != ids[peer] {
					return false
				}
			}
		}
		return true
	}
	waitFor(t, 15*time.Second, "five authenticated edges", topology)
	lookup := func() LocalD2Result {
		t.Helper()
		result, err := nodes[a].LookupLocalD2(t.Context(), ids[target])
		if err != nil {
			t.Fatal(err)
		}
		if result.Request.Target != ids[target] || result.Answer.PublicKey.Fingerprint() != ids[target].String() {
			t.Fatal("unexpected FIND_NODE target or signer")
		}
		if err := protocol.VerifyFindNodeAnswer(result.Answer, result.Request, domain.MainnetID); err != nil {
			t.Fatalf("A rejected T signature: %v", err)
		}
		return result
	}
	forwarded := func(i int) uint64 { return nodes[i].bridgeCapture.intake.ResourceSnapshot().Intake.Answered }
	// A nearby (non-exact) key would select R3 immediately if the table
	// were simply forwarding to any live peer. It selects R2 until repair.
	nearR3 := ids[r3]
	nearR3[len(nearR3)-1] ^= 1
	if got := nodes[r1].d2NextHop(ids[a], nearR3).id; got != ids[r2] {
		t.Fatalf("before cut: R1 chose %s for a key near R3, want R2", got)
	}
	before := lookup()
	if forwarded(r2) != 1 || forwarded(r3) != 0 {
		t.Fatalf("before cut: R2/R3 forwarded %d/%d, want 1/0", forwarded(r2), forwarded(r3))
	}
	cut.Store(true)
	old := nodes[r1].d2NextHop(ids[a], ids[target])
	if old.id != ids[r2] {
		t.Fatal("R1 did not prefer R2")
	}
	old.link.core.Close()
	adjacent[r1], adjacent[r2] = []int{a, r3}, []int{target}
	waitFor(t, 10*time.Second, "only R1–R2 disconnected", topology)
	if got := nodes[r1].d2NextHop(ids[a], nearR3).id; got != ids[r3] {
		t.Fatalf("after cut: R1 chose %s for the same key, want R3", got)
	}
	after := lookup()
	replay := before.Answer
	replay.ID = after.Request.ID
	if after.Request.Challenge == before.Request.Challenge || protocol.VerifyFindNodeAnswer(replay, after.Request, domain.MainnetID) == nil {
		t.Fatal("A accepted the old proof for its new lookup")
	}
	if forwarded(r2) != 1 || forwarded(r3) != 1 || nodes[target].bridgeCapture.intake.ResourceSnapshot().Local.Local.Completed != 2 || !topology() {
		t.Fatalf("after cut: R2/R3 forwarded %d/%d, want 1/1 and two T signatures on the surviving links", forwarded(r2), forwarded(r3))
	}
	t.Log("A verified T via R1–R2 before the cut and R1–R3 after it")
}

func TestLocalD2RejectsUnboundAnswer(t *testing.T) {
	_, key := readyTestInputs(t)
	target := domain.PeerIdentityFromWire(key.Address)
	request := protocol.FindNodeRequest{Mainnet: true, ID: 84, Target: target}
	request.Challenge[0] = 1
	answer := ownedAnswerSignedIdentity(t, key, request)
	wire, err := protocol.MarshalFindNodeAnswer(answer)
	if err != nil {
		t.Fatal(err)
	}
	var original, other proofTransportLifetime
	q := &localD2Request{next: localD2Link{life: &original}, request: request, reply: make(chan protocol.FindNodeAnswer, 1)}
	d := localD2Lookup{pending: map[domain.FindNodeRequestID]*localD2Request{request.ID: q}}
	if d.accept(&other, string(wire)) {
		t.Fatal("accepted answer on another connection")
	}
	q.request.Challenge[0]++
	if d.accept(&original, string(wire)) {
		t.Fatal("accepted signature for previous challenge")
	}
	q.request = request
	answer.Mainnet = false
	changed, err := protocol.MarshalFindNodeAnswer(answer)
	if err != nil {
		t.Fatal(err)
	}
	q.neighbor = target
	if d.accept(&original, string(changed)) {
		t.Fatal("direct target changed a v2 request to v1")
	}
	q.neighbor[0] ^= 1
	if d.accept(&original, string(changed)) {
		t.Fatal("relay changed a v2 request to v1")
	}
	q.request = request
	if !d.accept(&original, string(wire)) {
		t.Fatal("original binding rejected")
	}
}

func TestXORLookupSkipsCloserLightClientUnlessExact(t *testing.T) {
	cfg, key := readyTestInputs(t)
	initiator, err := NewXORLookupService(cfg, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, key = readyTestInputs(t)
	relay, err := NewXORLookupService(cfg, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, key = readyTestInputs(t)
	cfg.Type = domain.NodeTypeClient
	light, err := NewLightDHTService(cfg, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	localRolePair(t, initiator, light)
	localRolePair(t, initiator, relay)
	plain := domain.PeerIdentityFromWire(light.Address())
	xor := domain.PeerIdentityFromWire(relay.Address())
	if got := initiator.d2NextHop(domain.PeerIdentity{}, plain).id; got != plain {
		t.Fatalf("direct light target: got %s, want %s", got, plain)
	}

	// Choose a different target closer to the light client than the XOR relay.
	near := plain
	near[len(near)-1] ^= 1
	if !d2Closer(plain, xor, near) {
		near = plain
		near[0] ^= 0x80
	}
	if got := initiator.d2NextHop(domain.PeerIdentity{}, near).id; got != xor {
		t.Fatalf("non-exact target: got %s, want XOR relay %s over closer light client %s", got, xor, plain)
	}
}

func TestXORLookupRelayAllowanceByIdentity(t *testing.T) {
	now := time.Unix(1000, 0)
	d := localD2Lookup{xorRelay: true}
	a, b, target := domain.PeerIdentity{1}, domain.PeerIdentity{2}, domain.PeerIdentity{3}
	first := &d2RelayStart{from: a, target: target, delivery: true}
	second := &d2RelayStart{from: a, target: target, delivery: true}
	other := &d2RelayStart{from: b, target: target}
	d.recordStart(now, first)
	if d.hasBudget(now, second) || !d.hasBudget(now, other) {
		t.Fatal("two lookups from one identity could take both relay slots")
	}
	first.exchanged.Store(true)
	if d.hasBudget(now, &d2RelayStart{from: a, target: b, delivery: true}) ||
		d.hasBudget(now, &d2RelayStart{from: a, target: target}) || !d.hasBudget(now, second) {
		t.Fatal("only a continuation to the same D4 target may share this window")
	}
	d.recordStart(now, second)
	if d.hasBudget(now, other) || !d.hasBudget(now, nil) {
		t.Fatal("continuation escaped relay limit or consumed local reserve")
	}
	later := now.Add(30 * time.Second)
	if d.hasBudget(later, second) || !d.hasBudget(later, other) {
		t.Fatal("a pair must leave the next half minute to other identities")
	}
	d.recordStart(later, other)
	d.recordStart(later, &d2RelayStart{from: target, target: b})
	if !d.hasBudget(now.Add(time.Minute), second) {
		t.Fatal("expired pair still limits the peer")
	}
}

func TestXORLookupRelayRepairAfterNextHopLoss(t *testing.T) {
	now := time.Unix(1000, 0)
	d := localD2Lookup{xorRelay: true}
	closed := make(chan struct{})
	a, target := domain.PeerIdentity{1}, domain.PeerIdentity{2}
	d.recordStart(now, &d2RelayStart{from: a, target: target, nextClosed: closed})
	retry := &d2RelayStart{from: a, target: target}
	if d.hasBudget(now, retry) {
		t.Fatal("plain lookup admitted twice")
	}
	close(closed)
	if d.hasBudget(now, &d2RelayStart{from: a, target: domain.PeerIdentity{3}}) || !d.hasBudget(now, retry) {
		t.Fatal("only the original target may retry after losing the downstream connection")
	}
}

func TestLocalD2MeshGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Service{runCtx: t.Context(), localD2: &localD2Lookup{}}
		wait := func(readyAfter, replyAfter, budget time.Duration, want error, elapsed time.Duration) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()
			q := &localD2Request{next: localD2Link{core: &netcore.NetCore{}}, reply: make(chan protocol.FindNodeAnswer, 1)}
			s.localD2.pending = map[domain.FindNodeRequestID]*localD2Request{q.request.ID: q}
			start := time.Now()
			if replyAfter > 0 {
				reply := time.AfterFunc(replyAfter, func() { q.reply <- protocol.FindNodeAnswer{} })
				defer reply.Stop()
			}
			var ready func() bool
			if readyAfter >= 0 {
				ready = func() bool { return time.Since(start) >= readyAfter }
			}
			_, err := s.awaitLocalD2(ctx, q, nil, ready)
			if !errors.Is(err, want) || time.Since(start) != elapsed || len(s.localD2.pending) != 0 {
				t.Fatalf("after %v got %v, pending=%d, want %v after %v", time.Since(start), err, len(s.localD2.pending), want, elapsed)
			}
		}
		// Prefer a verified D4 answer. Never shorten a DHT-only operation
		// or a lookup whose alternative is still unusable.
		wait(0, 100*time.Millisecond, peerRequestTimeout, nil, 100*time.Millisecond)
		wait(-1, 2*time.Second, peerRequestTimeout, nil, 2*time.Second)
		wait(time.Minute, 0, peerRequestTimeout, context.DeadlineExceeded, peerRequestTimeout)
		wait(0, 0, 500*time.Millisecond, context.DeadlineExceeded, 500*time.Millisecond)
		wait(0, 0, peerRequestTimeout, errD2MeshReady, time.Second)
		wait(1500*time.Millisecond, 0, peerRequestTimeout, errD2MeshReady, 1500*time.Millisecond)
	})
}
