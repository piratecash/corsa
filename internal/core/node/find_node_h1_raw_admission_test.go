package node

import (
	"bufio"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/findnode"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func h1GreenSources(t *testing.T, n int) (*Service, *atomic.Int64, []f1ProofFixture) {
	t.Helper()
	s, clock, _ := ownedExecutingTestServiceWorker(t, false)
	sources := make([]f1ProofFixture, 0, n)
	for range n {
		remote, _, _ := ownedCaptureTestService(t, 8, 8, 16)
		f, _ := ownedRawAccepted(t, s, remote)
		sources = append(sources, f)
	}
	clock.Store(int64(3 * time.Second))
	return s, clock, sources
}
func h1GreenIngress(t *testing.T, s *Service, f f1ProofFixture, id int) ownedFindNodeIngress {
	t.Helper()
	request := protocol.FindNodeRequest{Mainnet: true, ID: domain.FindNodeRequestID(id), Target: domain.PeerIdentity{0xfe, 0xe1, byte(id), byte(id >> 8)}, Challenge: domain.FindNodeChallenge{1, byte(id)}}
	raw, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	line, receipt, claimed, receiveErr, readErr := s.readInboundOwnedFindNodeLine(bufio.NewReader(strings.NewReader(string(raw)+"\n")), f.inbound.id, f.inbound)
	if !claimed || receiveErr != nil || readErr != nil || !s.admitInboundCommandLine(f.inbound.id, fmt.Sprintf("h1-owned-%d", f.inbound.id), line) {
		t.Fatal("original ingress", claimed, receiveErr, readErr)
	}
	ingress, err := s.takeOwnedFindNodeReceive(t.Context(), receipt)
	if err != nil {
		t.Fatal(err)
	}
	return ingress
}
func h1GreenBuckets(s *Service, f f1ProofFixture) (findNodeRawBucket, findNodeRawBucket) {
	life := f.inbound.life
	life.mu.Lock()
	defer life.mu.Unlock()
	s.findNode.owned.rawRequests.mu.Lock()
	defer s.findNode.owned.rawRequests.mu.Unlock()
	return s.findNode.owned.rawRequests.node, life.findNode.rawRequests
}
func TestFindNodeH1RawRefillAndAtomicDebit(t *testing.T) {
	s, clock, f := h1GreenSources(t, 1)
	for n := 1; n <= 16; n++ {
		if !h1RawRequestAdmitted(t, s, f[0], "inbound", n) {
			t.Fatal("burst", n)
		}
	}
	node, session := h1GreenBuckets(s, f[0])
	clock.Store(int64(3*time.Second + 249*time.Millisecond))
	if h1RawRequestAdmitted(t, s, f[0], "inbound", 17) {
		t.Fatal("session refilled before quarter second")
	}
	n2, s2 := h1GreenBuckets(s, f[0])
	if n2 != node || s2 != session {
		t.Fatal("refusal partly charged/refilled shared state")
	}
	clock.Store(int64(3250 * time.Millisecond))
	if !h1RawRequestAdmitted(t, s, f[0], "inbound", 18) {
		t.Fatal("one original quarter-second credit unavailable")
	}
	node, session = h1GreenBuckets(s, f[0])
	if node.credits != 23*findNodeRawToken || session.credits != 0 {
		t.Fatal("wrong atomic refill/debit", node, session)
	}
	if h1RawRequestAdmitted(t, s, f[0], "inbound", 19) {
		t.Fatal("same quarter-second credit reused")
	}
	n2, s2 = h1GreenBuckets(s, f[0])
	if n2 != node || s2 != session {
		t.Fatal("second refusal changed either bucket")
	}
}
func TestFindNodeH1RawOldReceiveCannotBorrowFutureCredits(t *testing.T) {
	for _, scope := range []string{"session", "node"} {
		t.Run(scope, func(t *testing.T) {
			s, clock, f := h1GreenSources(t, 3)
			for n := 1; n <= 16; n++ {
				if !h1RawRequestAdmitted(t, s, f[0], "inbound", n) {
					t.Fatal(n)
				}
			}
			if scope == "node" {
				for n := 17; n <= 32; n++ {
					if !h1RawRequestAdmitted(t, s, f[1], "inbound", n) {
						t.Fatal(n)
					}
				}
			}
			heldSource := 0
			if scope == "node" {
				heldSource = 2
			}
			held := h1GreenIngress(t, s, f[heldSource], 100)
			if held.received.Elapsed() != 3*time.Second {
				t.Fatal("old genuine receive point changed")
			}
			clock.Store(int64(3250 * time.Millisecond))
			if !h1RawRequestAdmitted(t, s, f[1], "inbound", 101) {
				t.Fatal("fresh later source refused")
			}
			beforeNode, beforeSession := h1GreenBuckets(s, f[heldSource])
			if err := s.admitOwnedFindNodeRaw(held); !errors.Is(err, findnode.ErrBudget) {
				t.Fatal("old receive borrowed unrelated future credit", err)
			}
			afterNode, afterSession := h1GreenBuckets(s, f[heldSource])
			if afterNode != beforeNode || afterSession != beforeSession {
				t.Fatal("old refusal mutated credit")
			}
			if held.received.Elapsed() != 3*time.Second {
				t.Fatal("raw LP refreshed")
			}
			if !h1RawRequestAdmitted(t, s, f[heldSource], "inbound", 102) {
				t.Fatal("fresh original point did not regain eligible credit")
			}
		})
	}
}
func TestFindNodeH1RawOriginalEndAndForeignPointNoDebit(t *testing.T) {
	t.Run("original-End", func(t *testing.T) {
		s, _, f := h1GreenSources(t, 1)
		held := h1GreenIngress(t, s, f[0], 1)
		before, _ := h1GreenBuckets(s, f[0])
		f[0].inbound.end()
		if err := s.admitOwnedFindNodeRaw(held); !errors.Is(err, findnode.ErrUnauthenticated) {
			t.Fatal("ended original charged", err)
		}
		after, _ := h1GreenBuckets(s, f[0])
		if before != after {
			t.Fatal("end consumed node credit")
		}
	})
	t.Run("foreign-current-registry", func(t *testing.T) {
		s, _, f := h1GreenSources(t, 2)
		held := h1GreenIngress(t, s, f[0], 1)
		before, session := h1GreenBuckets(s, f[0])
		s.peerMu.Lock()
		original := s.conns[f[0].inbound.id]
		replacement := s.conns[f[1].inbound.id]
		if original == nil || replacement == nil || original == replacement {
			s.peerMu.Unlock()
			t.Fatal("two actual entries required")
		}
		s.conns[f[0].inbound.id] = replacement
		s.peerMu.Unlock()
		err := s.admitOwnedFindNodeRaw(held)
		s.peerMu.Lock()
		s.conns[f[0].inbound.id] = original
		s.peerMu.Unlock()
		if !errors.Is(err, findnode.ErrUnauthenticated) {
			t.Fatal("foreign current original accepted", err)
		}
		after, s2 := h1GreenBuckets(s, f[0])
		if after != before || s2 != session {
			t.Fatal("registry refusal charged credits")
		}
	})
	t.Run("foreign-original-point", func(t *testing.T) {
		s, _, f := h1GreenSources(t, 1)
		other, _, g := h1GreenSources(t, 1)
		held := h1GreenIngress(t, s, f[0], 1)
		foreign := h1GreenIngress(t, other, g[0], 2)
		held.received = foreign.received
		before, session := h1GreenBuckets(s, f[0])
		if err := s.admitOwnedFindNodeRaw(held); !errors.Is(err, findnode.ErrUnauthenticated) {
			t.Fatal("foreign owned point charged", err)
		}
		after, s2 := h1GreenBuckets(s, f[0])
		if before != after || session != s2 {
			t.Fatal("foreign point changed budgets")
		}
	})
}
func TestFindNodeH1RawAnswerExemptionAndNoBan(t *testing.T) {
	s, _, f := h1GreenSources(t, 1)
	for n := 1; n <= 16; n++ {
		if !h1RawRequestAdmitted(t, s, f[0], "inbound", n) {
			t.Fatal(n)
		}
	}
	if h1RawRequestAdmitted(t, s, f[0], "inbound", 17) {
		t.Fatal("extra request admitted")
	}
	before, session := h1GreenBuckets(s, f[0])
	request := protocol.FindNodeRequest{Mainnet: true, ID: 901, Target: domain.PeerIdentityFromWire(s.identity.Address), Challenge: domain.FindNodeChallenge{1}}
	answer := ownedAnswerSignedBody(t, s, request)
	raw, err := protocol.MarshalFindNodeAnswer(answer)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		line, receipt, claimed, receiveErr, readErr := s.readInboundOwnedFindNodeLine(bufio.NewReader(strings.NewReader(string(raw)+"\n")), f[0].inbound.id, f[0].inbound)
		if !claimed || receiveErr != nil || readErr != nil || !s.admitInboundCommandLine(f[0].inbound.id, fmt.Sprintf("h1-owned-%d", f[0].inbound.id), line) {
			t.Fatal("answer original admission", receiveErr, readErr)
		}
		if err := s.dispatchOwnedFindNodeReceive(receipt); errors.Is(err, findnode.ErrBudget) {
			t.Fatal("answer charged request bucket")
		}
	}
	after, s2 := h1GreenBuckets(s, f[0])
	if after != before || s2 != session {
		t.Fatal("answer modified request credit")
	}
	f[0].inbound.life.mu.Lock()
	ended := f[0].inbound.life.ended
	f[0].inbound.life.mu.Unlock()
	if ended || !s.admitInboundCommandLine(f[0].inbound.id, fmt.Sprintf("h1-owned-%d", f[0].inbound.id), `{"type":"ping"}`) {
		t.Fatal("FN refusal closed original or consumed unrelated generic allowance")
	}
}
func TestFindNodeH1RawArithmeticSaturatesWithoutClockRefresh(t *testing.T) {
	for _, pair := range [][2]int64{{findNodeRawSessionRate, findNodeRawSessionBurst}, {findNodeRawNodeRate, findNodeRawNodeBurst}} {
		b := findNodeRawBucket{}.trial(1, pair[0], pair[1])
		b.credits = 0
		b = b.trial(time.Duration(1<<63-1), pair[0], pair[1])
		if b.credits != time.Duration(pair[1])*findNodeRawToken {
			t.Fatal("refill overflow", b)
		}
	}
}

func TestFindNodeH1RawZeroFirstPointCannotResetBurst(t *testing.T) {
	s, clock, _ := ownedExecutingTestServiceWorker(t, false)
	remote, _, _ := ownedCaptureTestService(t, 8, 8, 16)
	f, _ := ownedRawAccepted(t, s, remote)
	if clock.Load() != 0 {
		t.Fatal("zero fixture must start at its original domain point")
	}
	for n := 1; n <= 16; n++ {
		if !h1RawRequestAdmitted(t, s, f, "inbound", n) {
			t.Fatal(n)
		}
	}
	node, session := h1GreenBuckets(s, f)
	if !node.initialized || !session.initialized || node.at != 0 || session.at != 0 || session.credits != 0 {
		t.Fatal("zero timestamp confused with fresh state", node, session)
	}
	if h1RawRequestAdmitted(t, s, f, "inbound", 17) {
		t.Fatal("zero timestamp reset drained session burst")
	}
}
func TestFindNodeH1RawNodeExactRefillAndNewSessionDoesNotReset(t *testing.T) {
	s, clock, f := h1GreenSources(t, 3)
	for n := 1; n <= 32; n++ {
		if !h1RawRequestAdmitted(t, s, f[(n-1)/16], "inbound", n) {
			t.Fatal(n)
		}
	}
	beforeNode, beforeSession := h1GreenBuckets(s, f[2])
	if h1RawRequestAdmitted(t, s, f[2], "inbound", 33) {
		t.Fatal("node burst exceeded")
	}
	afterNode, afterSession := h1GreenBuckets(s, f[2])
	if beforeNode != afterNode || beforeSession != afterSession {
		t.Fatal("node refusal debited fresh session")
	}
	clock.Store(int64(3*time.Second + 31249999*time.Nanosecond))
	if h1RawRequestAdmitted(t, s, f[2], "inbound", 34) {
		t.Fatal("node refilled before31.25ms")
	}
	clock.Store(int64(3*time.Second + 31250*time.Microsecond))
	if !h1RawRequestAdmitted(t, s, f[2], "inbound", 35) {
		t.Fatal("one original node credit unavailable")
	}
	// A genuine new transport gets its own fresh session credit, never a new
	// node bucket. Original End+replacement cannot mint aggregate allowance.
	f[0].inbound.end()
	remote, _, _ := ownedCaptureTestService(t, 8, 8, 16)
	fresh, _ := ownedRawAccepted(t, s, remote)
	node, session := h1GreenBuckets(s, fresh)
	if node.credits != 0 || session.initialized {
		t.Fatal("fresh F1 mutated existing node credit")
	}
	if h1RawRequestAdmitted(t, s, fresh, "inbound", 36) {
		t.Fatal("new session reset node allowance")
	}
	n2, s2 := h1GreenBuckets(s, fresh)
	if n2 != node || s2 != session {
		t.Fatal("new-session refusal changed either bucket")
	}
}

func TestFindNodeH1RawOriginalPointMustNotPredateF1Publication(t *testing.T) {
	s, clock, f := h1GreenSources(t, 1)
	old := h1GreenIngress(t, s, f[0], 1)
	clock.Store(int64(4 * time.Second))
	remote, _, _ := ownedCaptureTestService(t, 8, 8, 16)
	later, _ := ownedRawAccepted(t, s, remote)
	current := h1GreenIngress(t, s, later, 2)
	// Both points are genuine in the same original domain. The earlier point
	// cannot be relabelled as received on the later F1 publication.
	current.received = old.received
	current.stamp = old.stamp
	before, session := h1GreenBuckets(s, later)
	if err := s.admitOwnedFindNodeRaw(current); !errors.Is(err, findnode.ErrBudget) {
		t.Fatal("pre-publication point charged", err)
	}
	after, s2 := h1GreenBuckets(s, later)
	if before != after || session != s2 {
		t.Fatal("pre-publication refusal changed credits")
	}
}
