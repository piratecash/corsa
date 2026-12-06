package node

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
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
		count
	)
	var nodes [count]*Service
	var keys [count]*identity.Identity
	var ids [count]domain.PeerIdentity
	var addresses [count]string
	// W (seed) is further from T than R1. R2 and R3 are in the same
	// bucket at R1. A knows only R1 throughout the test.
	prefix := [count]byte{a: 0x80, r1: 0x80, r2: 0x00, r3: 0x40, seed: 0xc0}
	for _, i := range []int{target, a, r1, r2, r3, seed} {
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
	var failedDirect atomic.Bool
	dest := [count]int{r1, seed, r1, target, r2, r3}
	r1Ready := make(chan struct{})
	var cut atomic.Bool
	for _, i := range []int{r2, target, r3, seed, r1, a} {
		cfg, _ := readyTestInputs(t)
		cfg.ListenAddress = addresses[i]
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		cfg.BootstrapPeers = []string{addresses[dest[i]]}
		if scenario == d2FirstDialFails && i == seed {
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
		if i == r1 && scenario == d2FirstDialFails {
			dial := s.connManager.config.DialFn
			s.connManager.config.DialFn = func(ctx context.Context, addrs []domain.PeerAddress) (DialResult, error) {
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
	waitFor(t, 15*time.Second, "initial topology without R1–R3", topology)
	r3addr := domain.PeerAddress(addresses[r3])
	verify := func() LocalD2Result {
		t.Helper()
		res, err := nodes[a].LookupLocalD2(t.Context(), ids[target])
		if err != nil {
			t.Fatal(err)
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
	before := verify()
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
	adjacent[r1], adjacent[r2], adjacent[r3] = []int{a, seed, r3}, []int{target}, []int{seed, target, r1}
	waitFor(t, 15*time.Second, "R1 to discover and dial R3 after the cut", topology)
	replacement := nodes[r1].d2NextHop(ids[a], ids[target])
	if replacement.id != ids[r3] || replacement.link.core.Dir() != netcore.Outbound || replacement.link.core.RemoteAddr() != addresses[r3] {
		t.Fatal("R1 did not dial the discovered R3 endpoint")
	}
	witness := nodes[r1].d2NextHop(ids[a], ids[seed])
	repair := &nodes[r1].localD2.discovery
	repair.mu.Lock()
	fromWitness := witness.id == ids[seed] && repair.witness == witness.link.core.ConnID() && repair.nonce == ""
	repair.mu.Unlock()
	if !fromWitness || nodes[r1].peerProvider.KnownPeerStatic(r3addr) == nil {
		t.Fatal("missing completed sample from the expected witness or admitted R3 endpoint")
	}
	if scenario == d2FirstDialFails && !failedDirect.Load() {
		t.Fatal("R1 reached the replacement without attempting the unavailable candidate")
	}
	after := verify()
	replay := before.Answer
	replay.ID = after.Request.ID
	if before.Request.Challenge == after.Request.Challenge || protocol.VerifyFindNodeAnswer(replay, after.Request, domain.NetworkID(networkName)) == nil {
		t.Fatal("old signature reused")
	}
	if countAnswers(r2) != 1 || countAnswers(r3) != 1 || nodes[target].bridgeCapture.intake.ResourceSnapshot().Local.Local.Completed != 2 {
		t.Fatal("expected one answer through each relay and two signatures from T")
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
		if hints := d.takeHints(test.session, protocol.Frame{ID: test.nonce, Peers: test.endpoints}, test.at); len(hints) != 0 {
			t.Fatalf("invalid hint accepted: %+v", test)
		}
	}
	reply := protocol.Frame{ID: "request", Peers: []string{"[::1]:1234", "127.0.0.1:4321"}}
	if hints := d.takeHints(17, reply, now); !slices.Equal(hints, []domain.PeerAddress{"[::1]:1234", "127.0.0.1:4321"}) {
		t.Fatal("original hint rejected")
	}
	if hints := d.takeHints(17, reply, now); len(hints) != 0 {
		t.Fatal("replayed hint accepted")
	}
}
