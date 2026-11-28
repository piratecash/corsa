package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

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
				if _, ok := s.d2Neighbor(id); !ok {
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
				if _, ok := s.d2Neighbor(id); !ok {
					t.Fatalf("node %d lost configured neighbor %s", i, id)
				}
			}
		}
	}
	checkTopology()
	result, err := nodes[0].LookupLocalD2(t.Context(), ids[3])
	if err != nil || result.Answer.Target != ids[3] || result.Answer.PublicKey.Fingerprint() != ids[3].String() {
		t.Fatalf("A lookup: target %s, err %v", result.Answer.Target, err)
	}
	if err := protocol.VerifyFindNodeAnswer(result.Answer, result.Request, domain.NetworkID(networkName)); err != nil {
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
	// An unknown identity has no signer in this topology. The caller's
	// deadline releases its slot and a subsequent genuine lookup succeeds.
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	unknown := ids[3]
	unknown[19] ^= 1
	if _, err := nodes[0].LookupLocalD2(ctx, unknown); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unreachable target: %v", err)
	}
	if _, err := nodes[0].LookupLocalD2(t.Context(), ids[3]); err != nil {
		t.Fatalf("lookup after cancellation: %v", err)
	}
}

func TestLocalD2RejectsUnboundAnswer(t *testing.T) {
	_, key := readyTestInputs(t)
	target := domain.PeerIdentityFromWire(key.Address)
	request := protocol.FindNodeRequest{ID: 84, Target: target}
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
	if !d.accept(&original, string(wire)) {
		t.Fatal("original binding rejected")
	}
}
