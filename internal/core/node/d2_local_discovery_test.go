package node

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestLocalD2DiscoversAndConnectsReplacement(t *testing.T) {
	testLocalD2DiscoversReplacement(t, d2RepairFromSeed)
}

func TestLocalD2DiscoveryUsesSecondCandidateAfterDialFailure(t *testing.T) {
	// Linux routes all of 127/8 to lo. Three independent candidate IPs keep
	// the ordinary one-address-per-IP admission and dial limits in force.
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux 127/8 loopback routing")
	}
	testLocalD2DiscoversReplacement(t, d2FirstDialFails)
}

func TestLocalD2DiscoveryRetriesAfterAllCandidateDialsFail(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux 127/8 loopback routing")
	}
	testLocalD2DiscoversReplacement(t, d2AllDialsFail)
}

func TestLocalD2DiscoveryRetriesAfterOutOfRangeConnections(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux 127/8 loopback routing")
	}
	testLocalD2DiscoversReplacement(t, d2OutOfRange)
}

func TestLocalD2DiscoveryAfterBootstrapLoss(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux 127/8 loopback routing")
	}
	testLocalD2DiscoversReplacement(t, d2BootstrapLost)
}

type d2RepairScenario int

const (
	d2RepairFromSeed d2RepairScenario = iota
	d2FirstDialFails
	d2BootstrapLost
	d2AllDialsFail
	d2OutOfRange
)

func testLocalD2DiscoversReplacement(t *testing.T, scenario d2RepairScenario) {
	t.Helper()
	const (
		a = iota
		r1
		r2
		r3
		target
		seed
		unreachable
		backup
		wrong0
		wrong1
		count
	)
	var nodes [count]*Service
	var keys [count]*identity.Identity
	var ids [count]domain.PeerIdentity
	var addresses [count]string
	// W (seed) is further from T than R1. R2 and R3 are in the same
	// bucket at R1. A knows only R1 throughout the test.
	prefix := [count]byte{a: 0x80, r1: 0x80, r2: 0x00, r3: 0x40, seed: 0xc0, unreachable: 0x40, backup: 0xc0, wrong0: 0xc0, wrong1: 0xc0}
	twoWitnesses := scenario == d2AllDialsFail || scenario == d2OutOfRange
	members := []int{target, a, r1, r2, r3, seed}
	if twoWitnesses {
		members = append(members, unreachable, backup)
	}
	if scenario == d2OutOfRange {
		members = append(members, wrong0, wrong1)
	}
	for _, i := range members {
		for {
			key, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			id := domain.PeerIdentityFromWire(key.Address)
			if i == target || (id[0]^ids[target][0])&0xc0 == prefix[i] {
				keys[i], ids[i] = key, id
				break
			}
		}
		addresses[i] = freeAddress(t)
	}
	// CM admits at most one automatic candidate per IP. Use both real
	// loopback families so the discovered R3 can coexist with the seed.
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	addresses[r3] = ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	if scenario != d2RepairFromSeed {
		listener, err := net.Listen("tcp4", "127.0.0.2:0")
		if err != nil {
			t.Fatal(err)
		}
		if scenario == d2BootstrapLost {
			addresses[r2] = listener.Addr().String()
		} else {
			addresses[target] = listener.Addr().String()
		}
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if twoWitnesses {
		for i, addr := range map[int]string{backup: "127.0.0.3:0", unreachable: "127.0.0.4:0"} {
			ln, err := net.Listen("tcp4", addr)
			if err != nil {
				t.Fatal(err)
			}
			addresses[i] = ln.Addr().String()
			if err := ln.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	releaseSecond := make(chan struct{})
	var failedDirect atomic.Bool
	dest := [count]int{r1, seed, r1, target, r2, r3}
	r1Ready := make(chan struct{})
	var cut atomic.Bool
	order := []int{r2, target, r3, seed, r1, a}
	if twoWitnesses {
		// The backup dials R3 on startup. Start it after R3 is listening
		// so building the initial graph doesn't depend on a failed dial
		// and a reconnect concurrent with the first lookup.
		order = []int{unreachable, r2, target, r3, seed, backup, r1, a}
		dest[backup] = r3
	}
	if scenario == d2OutOfRange {
		order = append([]int{wrong0, wrong1}, order...)
	}
	for _, i := range order {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = addresses[i]
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		cfg.BootstrapPeers = []string{addresses[dest[i]]}
		if twoWitnesses && i == seed {
			cfg.BootstrapPeers = []string{addresses[target], addresses[unreachable]}
			cfg.MaxOutgoingPeers = 2
		} else if twoWitnesses && i == r1 {
			cfg.BootstrapPeers = []string{addresses[seed], addresses[backup]}
			cfg.MaxOutgoingPeers = 5
		} else if i == unreachable || i == wrong0 || i == wrong1 {
			cfg.BootstrapPeers = nil
		} else if scenario == d2FirstDialFails && i == seed {
			// W has authenticated both T (first by XOR) and R3.
			cfg.BootstrapPeers = []string{addresses[target], addresses[r3]}
			cfg.MaxOutgoingPeers = 2
		} else if scenario == d2BootstrapLost && i == r2 {
			// R1 and T both dial R2 in this topology.
			cfg.BootstrapPeers = nil
		} else if i != r1 {
			cfg.ConnectOnly = addresses[dest[i]]
		} else {
			cfg.MaxOutgoingPeers = 2
			if scenario == d2BootstrapLost {
				cfg.BootstrapPeers = []string{addresses[r2]}
			}
		}
		s, err := NewLocalD2Service(cfg, keys[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		if i == unreachable || i == wrong0 || i == wrong1 {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		}
		if i == r1 && (scenario == d2FirstDialFails || scenario == d2AllDialsFail) {
			dial := s.connManager.config.DialFn
			s.connManager.config.DialFn = func(ctx context.Context, addrs []domain.PeerAddress) (DialResult, error) {
				if scenario == d2AllDialsFail && slices.Contains(addrs, domain.PeerAddress(addresses[unreachable])) {
					select {
					case <-releaseSecond:
						return DialResult{}, errors.New("test: second candidate refused")
					case <-ctx.Done():
						return DialResult{}, ctx.Err()
					}
				}
				if len(addrs) > 0 && addrs[0] == domain.PeerAddress(addresses[target]) {
					failedDirect.Store(true)
					return DialResult{}, errors.New("test: direct R1–T dial refused")
				}
				if len(addrs) > 0 && addrs[0] == domain.PeerAddress(addresses[r3]) && !failedDirect.Load() {
					t.Error("R1 dialed R3 before trying the first candidate")
				}
				return dial(ctx, addrs)
			}
		}
		if scenario == d2OutOfRange && i == r1 {
			// W still has its original sessions. New TCP connections from R1
			// to both sampled endpoints now reach peers with different keys.
			dial := s.peerTCPDial
			s.peerTCPDial = func(ctx context.Context, address string, timeout time.Duration) (net.Conn, error) {
				switch address {
				case addresses[target]:
					address = addresses[wrong0]
				case addresses[unreachable]:
					select {
					case <-releaseSecond:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					address = addresses[wrong1]
				}
				return dial(ctx, address, timeout)
			}
		}
		if scenario == d2BootstrapLost && i == r1 {
			// W is an ordinary known outbound peer. R2 is the only seed.
			if !s.addPeerAddress(domain.PeerAddress(addresses[seed]), "", domain.PeerIdentity{}) {
				t.Fatal("could not add the independent witness")
			}
			dial := s.connManager.config.DialFn
			s.connManager.config.DialFn = func(ctx context.Context, addrs []domain.PeerAddress) (DialResult, error) {
				if cut.Load() {
					addrs = slices.DeleteFunc(slices.Clone(addrs), func(addr domain.PeerAddress) bool {
						return addr == domain.PeerAddress(addresses[r2])
					})
					if len(addrs) == 0 {
						return DialResult{}, errors.New("test: bootstrap unavailable")
					}
				}
				return dial(ctx, addrs)
			}
		}
		if i == r1 && scenario != d2RepairFromSeed {
			s.connManager.config.BackoffFn = func(int) time.Duration { return 50 * time.Millisecond }
		}
		if i == r2 {
			dial := s.connManager.config.DialFn
			s.connManager.config.DialFn = func(ctx context.Context, addrs []domain.PeerAddress) (DialResult, error) {
				select {
				case <-ctx.Done():
					return DialResult{}, ctx.Err()
				case <-r1Ready:
				}
				if cut.Load() || scenario == d2BootstrapLost {
					return DialResult{}, errors.New("test: R2–R1 dial unavailable")
				}
				return dial(ctx, addrs)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		nodes[i] = s
		if i == r1 {
			close(r1Ready)
		}
	}
	adjacent := [count][]int{{r1}, {a, r2, seed}, {r1, target}, {seed, target}, {r2, r3}, {r1, r3}}
	if scenario == d2FirstDialFails {
		adjacent[seed] = append(adjacent[seed], target)
		adjacent[target] = append(adjacent[target], seed)
	}
	replacementWitness := seed
	if twoWitnesses {
		replacementWitness = backup
		adjacent[seed] = []int{r1, target, unreachable}
		adjacent[unreachable] = []int{seed}
		adjacent[backup] = []int{r1, r3}
		adjacent[r1] = append(adjacent[r1], backup)
		adjacent[target] = append(adjacent[target], seed)
		adjacent[r3] = []int{backup, target}
	}
	topology := func() bool {
		for _, i := range members {
			expected := adjacent[i]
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
	waitFor(t, 15*time.Second, "initial topology without R1–R3", topology)
	r3addr := domain.PeerAddress(addresses[r3])
	verify := func(via int) LocalD2Result {
		t.Helper()
		res, err := nodes[a].LookupLocalD2(t.Context(), ids[target])
		if err != nil {
			t.Fatalf("lookup via R%d: %v (relay %+v, T signatures %d, topology intact %t)",
				via, err, nodes[via].bridgeCapture.intake.ResourceSnapshot().Intake,
				nodes[target].bridgeCapture.intake.ResourceSnapshot().Local.Local.Completed, topology())
		}
		if res.Request.Target != ids[target] || res.Answer.PublicKey.Fingerprint() != keys[target].Address {
			t.Fatal("wrong target or signer")
		}
		if err := protocol.VerifyFindNodeAnswer(res.Answer, res.Request, domain.NetworkID(networkName)); err != nil {
			t.Fatal(err)
		}
		return res
	}
	countAnswers := func(i int) uint64 { return nodes[i].bridgeCapture.intake.ResourceSnapshot().Intake.Answered }
	before := verify(r2)
	if countAnswers(r2) != 1 || countAnswers(r3) != 0 {
		t.Fatal("first lookup did not use R2")
	}
	primary := nodes[r2].d2NextHop(ids[target], ids[r1])
	if primary.id != ids[r1] {
		t.Fatal("missing primary link")
	}
	if nodes[r1].peerProvider.KnownPeerStatic(r3addr) != nil || !topology() {
		t.Fatal("R1 already knew R3 or the initial topology changed before the cut")
	}
	if scenario == d2FirstDialFails && (failedDirect.Load() || nodes[r1].peerProvider.KnownPeerStatic(domain.PeerAddress(addresses[target])) != nil) {
		t.Fatal("R1 already knew the first candidate before the cut")
	}
	cut.Store(true)
	primary.link.core.Close()
	repair := &nodes[r1].localD2.discovery
	var firstSent time.Time
	if twoWitnesses {
		firstConn := nodes[r1].d2NextHop(ids[a], ids[seed]).link.core.ConnID()
		waitFor(t, 10*time.Second, "first candidate missed the range and second is pending", func() bool {
			repair.mu.Lock()
			defer repair.mu.Unlock()
			if len(repair.pending) != 1 || repair.witness != firstConn {
				return false
			}
			contacts := repair.pending[0].dialOutcomes
			firstSent = repair.requested
			return len(contacts) == 2 && contacts[domain.PeerAddress(addresses[target])] == d2DialMiss &&
				contacts[domain.PeerAddress(addresses[unreachable])] == d2DialPending
		})
		if scenario == d2OutOfRange && nodes[r1].d2NextHop(ids[a], ids[wrong0]).id != ids[wrong0] {
			t.Fatal("first sampled endpoint did not establish the out-of-range session")
		}
		repair.mu.Lock()
		next := repair.nextRequest
		repair.mu.Unlock()
		time.Sleep(time.Until(next.Add(100 * time.Millisecond)))
		repair.mu.Lock()
		early := !repair.requested.Equal(firstSent)
		repair.mu.Unlock()
		if early {
			t.Fatal("sent a second discovery request while a candidate was still pending")
		}
		close(releaseSecond)
	}
	adjacent[r1], adjacent[r2], adjacent[r3] = []int{a, seed, r3}, []int{target}, []int{replacementWitness, target, r1}
	if twoWitnesses {
		adjacent[r1] = append(adjacent[r1], backup)
	}
	if scenario == d2OutOfRange {
		adjacent[r1] = append(adjacent[r1], wrong0, wrong1)
		adjacent[wrong0], adjacent[wrong1] = []int{r1}, []int{r1}
	}
	waitFor(t, 15*time.Second, "R1 to discover and dial R3 after the cut", topology)
	replacement := nodes[r1].d2NextHop(ids[a], ids[target])
	if replacement.id != ids[r3] || replacement.link.core.Dir() != netcore.Outbound || replacement.link.core.RemoteAddr() != addresses[r3] {
		t.Fatal("R1 did not dial the discovered R3 endpoint")
	}
	waitFor(t, time.Second, "repair queue to drain after connection", func() bool {
		repair.mu.Lock()
		defer repair.mu.Unlock()
		return len(repair.pending) == 0
	})
	witness := nodes[r1].d2NextHop(ids[a], ids[replacementWitness])
	repair.mu.Lock()
	fromWitness := (firstSent.IsZero() || repair.requested.Sub(firstSent) >= d2SampleInterval) && witness.id == ids[replacementWitness] && repair.witness == witness.link.core.ConnID() && repair.nonce == ""
	repair.mu.Unlock()
	if !fromWitness || nodes[r1].peerProvider.KnownPeerStatic(r3addr) == nil {
		t.Fatal("missing completed sample from the expected witness or admitted R3 endpoint")
	}
	if scenario == d2FirstDialFails && !failedDirect.Load() {
		t.Fatal("R1 reached the replacement without attempting the unavailable candidate")
	}
	after := verify(r3)
	replay := before.Answer
	replay.ID = after.Request.ID
	if before.Request.Challenge == after.Request.Challenge || protocol.VerifyFindNodeAnswer(replay, after.Request, domain.NetworkID(networkName)) == nil {
		t.Fatal("old signature reused")
	}
	if countAnswers(r2) != 1 || countAnswers(r3) != 1 || nodes[target].bridgeCapture.intake.ResourceSnapshot().Local.Local.Completed != 2 {
		t.Fatal("expected one answer through each relay and two signatures from T")
	}
}

func TestLocalD2DiscoveryDialMatchesOnlyItsRange(t *testing.T) {
	const first, second domain.PeerAddress = "127.0.0.2:1", "127.0.0.3:1"
	left := &d2Repair{bucket: 0, dialOutcomes: map[domain.PeerAddress]d2DialState{first: d2DialPending, second: d2DialPending}}
	right := &d2Repair{bucket: 1, dialOutcomes: map[domain.PeerAddress]d2DialState{first: d2DialPending}}
	d := d2Discovery{pending: []*d2Repair{left, right}}

	d.dialOutcome(first, right.bucket)
	if left.dialOutcomes[first] != d2DialMiss || !left.hasDial(d2DialPending) || !right.hasDial(d2DialInRange) {
		t.Fatal("one connection should satisfy only its own range")
	}
	d.dialOutcome(second, left.bucket)
	if left.hasDial(d2DialPending) || !left.hasDial(d2DialInRange) {
		t.Fatal("the second in-range contact should complete the mixed sample")
	}
}

func TestLocalD2DiscoveryHintBinding(t *testing.T) {
	now := time.Now()
	d := d2Discovery{witness: 17, nonce: "request", requested: now}
	for _, test := range []struct {
		session   domain.ConnID
		nonce     string
		endpoints []string
		at        time.Time
	}{
		{18, "request", []string{"127.0.0.1:1234"}, now},
		{17, "different", []string{"127.0.0.1:1234"}, now},
		{17, "request", []string{"127.0.0.1:1234"}, now.Add(d2SampleInterval)},
		{17, "request", []string{"203.0.113.1:1234"}, now},
		{17, "request", []string{"localhost:1234"}, now},
		{17, "request", []string{"[::1]:0"}, now},
		{17, "request", []string{"127.0.0.1:1234", "[::1]:4321", "127.0.0.2:1"}, now},
		{17, "request", []string{"127.0.0.1:1234", "203.0.113.1:1234"}, now},
		{17, "request", []string{"[::1]:4321", "[0:0:0:0:0:0:0:1]:4321"}, now},
		{17, "request", []string{"127.0.0.1:1234", "[::ffff:127.0.0.1]:1234"}, now},
	} {
		if hints, _ := d.takeHints(test.session, protocol.Frame{ID: test.nonce, Peers: test.endpoints}, test.at); len(hints) != 0 {
			t.Fatalf("invalid hint accepted: %+v", test)
		}
	}
	reply := protocol.Frame{ID: "request", Peers: []string{"[::1]:1234", "127.0.0.1:4321"}}
	if hints, _ := d.takeHints(17, reply, now); !slices.Equal(hints, []domain.PeerAddress{"[::1]:1234", "127.0.0.1:4321"}) {
		t.Fatal("original hint rejected")
	}
	if hints, _ := d.takeHints(17, reply, now); len(hints) != 0 {
		t.Fatal("replayed hint accepted")
	}
}

func TestLocalD2DiscoverySimultaneousRanges(t *testing.T) {
	testLocalD2Ranges(t, false)
}

func TestLocalD2DiscoveryRetriesSilentAndEmptyWitness(t *testing.T) {
	testLocalD2Ranges(t, true)
}

func testLocalD2Ranges(t *testing.T, retry bool) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux 127/8 loopback routing")
	}
	const (
		relay = iota
		seed
		client
		old0
		old1
		new0
		new1
		emptySeed
		count
	)
	// At the relay, each lost peer and its replacement share a bucket.
	// The witness and the client are outside both affected buckets.
	prefix := [count]byte{old0: 0x80, new0: 0x80, old1: 0x40, new1: 0x40}
	var ids [count]domain.PeerIdentity
	var keys [count]*identity.Identity
	var nodes [count]*Service
	var addr [count]string
	for i := range keys {
		for {
			key, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			id := domain.PeerIdentityFromWire(key.Address)
			if i == relay || (id[0]^ids[relay][0])&0xc0 == prefix[i] {
				keys[i], ids[i] = key, id
				break
			}
		}
		addr[i] = freeAddress(t)
	}
	hosts := map[int]string{new0: "127.0.0.2:0", new1: "127.0.0.3:0"}
	order := []int{new0, new1, seed, relay, client, old0, old1}
	if retry {
		hosts[emptySeed] = "127.0.0.4:0"
		order = append([]int{emptySeed}, order...)
	}
	for i, host := range hosts {
		ln, err := net.Listen("tcp4", host)
		if err != nil {
			t.Fatal(err)
		}
		addr[i] = ln.Addr().String()
		if err := ln.Close(); err != nil {
			t.Fatal(err)
		}
	}
	lostCtx, cut := context.WithCancel(t.Context())
	defer cut()
	for _, i := range order {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = addr[i]
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		parent := t.Context()
		switch i {
		case seed:
			cfg.BootstrapPeers = []string{addr[new0], addr[new1]}
			cfg.MaxOutgoingPeers = 2
		case relay:
			cfg.BootstrapPeers = []string{addr[seed]}
			cfg.MaxOutgoingPeers = 3
			if retry {
				cfg.BootstrapPeers = []string{addr[emptySeed], addr[seed]}
				cfg.MaxOutgoingPeers++
			}
		case client, old0, old1:
			cfg.BootstrapPeers = []string{addr[relay]}
			cfg.ConnectOnly = addr[relay]
			if i != client {
				parent = lostCtx
			}
		}
		s, err := NewLocalD2Service(cfg, keys[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		if i == new0 || i == new1 || i == emptySeed {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		}
		ctx, cancel := context.WithCancel(parent)
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		nodes[i] = s
	}
	linked := func(from, to int) bool {
		return nodes[from].d2NextHop(domain.PeerIdentity{}, ids[to]).id == ids[to]
	}
	waitFor(t, 10*time.Second, "two occupied ranges and a connected witness", func() bool {
		return (!retry || (linked(relay, emptySeed) && linked(emptySeed, relay))) && linked(relay, old0) && linked(relay, old1) && linked(relay, client) &&
			linked(relay, seed) && linked(seed, relay) && linked(seed, new0) && linked(seed, new1)
	})
	for _, i := range []int{new0, new1} {
		if nodes[relay].peerProvider.KnownPeerStatic(domain.PeerAddress(addr[i])) != nil {
			t.Fatal("relay already knew a replacement before the cuts")
		}
	}
	d := &nodes[relay].localD2.discovery
	if retry {
		// Prime the first witness's reply budget on the real published
		// session. It must ignore the first request and return an empty
		// sample for the other range after the budget replenishes.
		link := nodes[emptySeed].d2NextHop(domain.PeerIdentity{}, ids[relay]).link
		nodes[emptySeed].answerLocalD2Sample(link.core.ConnID(), protocol.Frame{
			ID: "0123456789abcdef0123456789abcdef", Count: 1, Limit: d2SampleLimit,
		})
	}
	cut()

	// Observe each outbound request, independent of which lost peer was
	// reported first. Fresh ranges must precede retries in the same FIFO.
	want := []int{seed, seed}
	if retry {
		want = []int{emptySeed, emptySeed, seed, seed}
	}
	var last time.Time
	for _, peer := range want {
		conn := nodes[relay].d2NextHop(domain.PeerIdentity{}, ids[peer]).link.core.ConnID()
		var sent time.Time
		waitFor(t, 9*time.Second, "request to the expected witness", func() bool {
			d.mu.Lock()
			defer d.mu.Unlock()
			sent = d.requested
			return sent.After(last) && d.witness == conn
		})
		if !last.IsZero() && sent.Sub(last) < d2SampleInterval {
			t.Fatalf("shared request interval %v", sent.Sub(last))
		}
		if retry && peer == emptySeed {
			if last.IsZero() {
				waitFor(t, time.Second, "silent witness leaves the request open", func() bool {
					d.mu.Lock()
					defer d.mu.Unlock()
					return d.nonce != "" && len(d.pending) == 2
				})
			} else {
				waitFor(t, time.Second, "empty reply consumed before timeout", func() bool {
					d.mu.Lock()
					defer d.mu.Unlock()
					return d.nonce == "" && len(d.pending) == 2
				})
			}
		}
		last = sent
	}
	waitFor(t, 10*time.Second, "both replacement sessions", func() bool {
		d.mu.Lock()
		drained := len(d.pending) == 0 && d.nonce == ""
		d.mu.Unlock()
		return drained && linked(relay, new0) && linked(relay, new1)
	})
	for _, i := range []int{new0, new1} {
		result, err := nodes[client].LookupLocalD2(t.Context(), ids[i])
		if err != nil {
			t.Fatal(err)
		}
		if result.Request.Target != ids[i] || protocol.VerifyFindNodeAnswer(result.Answer, result.Request, domain.NetworkID(networkName)) != nil {
			t.Fatalf("invalid signed answer from replacement %d", i)
		}
	}
}

func TestLocalD2DiscoveryCoalescesRangesUntilShutdown(t *testing.T) {
	cfg, key := readyTestInputs(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &Service{cfg: cfg, identity: key, runCtx: ctx, runCancel: cancel, localD2: &localD2Lookup{}}
	d := &s.localD2.discovery
	d.nextRequest = time.Now().Add(d2SampleInterval)
	self := domain.PeerIdentityFromWire(key.Address)
	var events sync.WaitGroup
	for _, mask := range []byte{0x80, 0x81, 0x40, 0x41} {
		events.Go(func() {
			lost := self
			lost[0] ^= mask
			s.discoverLocalD2(lost)
		})
	}
	events.Wait()
	d.mu.Lock()
	queued := len(d.pending)
	d.mu.Unlock()
	cancel()
	s.stopOwnedFindNodeLoops()
	if queued != 2 || len(d.pending) != 0 || !d.requested.IsZero() {
		t.Fatalf("queued %d ranges, retained %d after shutdown, last request %v", queued, len(d.pending), d.requested)
	}
}

func TestXORLookupSamplingScope(t *testing.T) {
	for _, tc := range []struct {
		name, listen, seed, pin, proxy string
		enabled                        bool
	}{
		{"local", "127.0.0.1:0", "[::1]:4000", "", "", true},
		{"pinned witness", "[::1]:0", "127.0.0.1:4000", "127.0.0.1:4000", "", true},
		{"wildcard", ":64646", "127.0.0.1:4000", "", "", false},
		{"remote seed", "127.0.0.1:0", "192.0.2.1:4000", "", "", false},
		{"remote pin", "127.0.0.1:0", "127.0.0.1:4000", "192.0.2.1:4000", "", false},
		{"proxy", "127.0.0.1:0", "127.0.0.1:4000", "", "127.0.0.1:9050", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, key := readyTestInputs(t)
			cfg.AllowPrivatePeers = false
			cfg.ListenAddress, cfg.BootstrapPeers = tc.listen, []string{tc.seed}
			cfg.ConnectOnly, cfg.ProxyAddress = tc.pin, tc.proxy
			s, err := NewXORLookupService(cfg, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			caps := s.localHandshakeCapabilities()
			if !slices.Contains(caps, domain.CapOverlayXORRelayV1) || slices.Contains(caps, domain.CapLocalD2SampleV1) != tc.enabled || s.localD2DiscoveryEnabled() != tc.enabled {
				t.Fatalf("unexpected XOR negotiation: %v", caps)
			}
		})
	}
}

func TestXORLookupLocalCandidateScope(t *testing.T) {
	cfg := testProviderConfig()
	cfg.AllowPrivateCandidates = false
	pp := NewPeerProvider(cfg)
	const hint domain.PeerAddress = "[::1]:64646"
	const lan domain.PeerAddress = "192.168.1.1:64646"
	pp.Add(hint, domain.PeerSourcePeerExchange)
	pp.Add(lan, domain.PeerSourcePeerExchange)
	pp.Add("127.0.0.1:64647", domain.PeerSourceAnnounce)
	pp.allowD2LoopbackCandidate(lan)
	pp.allowD2LoopbackCandidate(hint)
	if got := pp.Candidates(); len(got) != 1 || got[0].Address != hint {
		t.Fatalf("expected only the selected loopback hint, got %v", got)
	}
	pp.Remove(hint)
	pp.Add(hint, domain.PeerSourcePersisted)
	if got := pp.Candidates(); len(got) != 0 {
		t.Fatalf("local permission survived removal: %v", got)
	}
}

func TestXORLookupColdStartSharesRepairBudget(t *testing.T) {
	cfg, key := readyTestInputs(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &Service{cfg: cfg, identity: key, runCtx: ctx, runCancel: cancel, localD2: &localD2Lookup{xorRelay: true, loopbackDiscovery: true}}
	d := &s.localD2.discovery
	deadline := time.Now().Add(time.Minute)
	d.nextRequest = deadline
	s.startD2Discovery()
	s.startD2Discovery()
	lost := domain.PeerIdentityFromWire(key.Address)
	lost[0] ^= 0x40
	s.discoverLocalD2(lost)
	d.mu.Lock()
	i, next := d.nextRangeLocked()
	ok := len(d.pending) == d2StartupRanges && i >= 0 && d.pending[i].lost == lost && d.pending[i].bucket == 1 && next.Equal(deadline)
	d.mu.Unlock()
	cancel()
	s.stopOwnedFindNodeLoops()
	if !ok || !d.requested.IsZero() || len(d.pending) != 0 {
		t.Fatal("duplicate startup, repair priority or shared query deadline violated")
	}
}
