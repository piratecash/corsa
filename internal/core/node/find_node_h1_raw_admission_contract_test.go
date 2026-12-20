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

// These are semantic REDs for the published raw request limits. TLS proof,
// original F1 publication/CM and production read/admission/dispatch functions
// are genuine; the supplied line buffer and owner clock are unit fixtures.
// Unknown but valid targets avoid pending/pair/calendar/signing contention.
// No positive class, bucket reset, malformed frame or fake Session is used.
func h1RawOriginalSources(t *testing.T, direction string, count int) (*Service, []f1ProofFixture) {
	t.Helper()
	s, clock, _ := ownedExecutingTestServiceWorker(t, false)
	commandClock := new(atomic.Int64)
	commandClock.Store(time.Unix(1, 0).UnixNano())
	s.cmdLimiter = newCommandRateLimiter(func() time.Time { return time.Unix(0, commandClock.Load()) })
	fixtures := make([]f1ProofFixture, 0, count)
	var originalSlots []*slot
	for n := 0; n < count; n++ {
		remote, _, _ := ownedCaptureTestService(t, 8, 8, 16)
		if direction == "inbound" {
			f, _ := ownedRawAccepted(t, s, remote)
			fixtures = append(fixtures, f)
			continue
		}
		f := f1PairOn(t, true, nil, remote, s)
		start := ownedRawPrepareCMAtSlot(t, f, domain.PeerAddress(fmt.Sprintf("127.0.0.1:%d", 64201+n)))
		// Keep only this fixture's previously published, genuine CM slots.
		// The helper installs the new dial slot before the actual CM event.
		cm := s.connManager
		cm.mu.Lock()
		cm.slots = append(cm.slots, originalSlots...)
		cm.mu.Unlock()
		done := make(chan struct{})
		f.fixtureOwner.caseDone = done
		go func() { defer close(done); start() }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("genuine original CM did not join")
		}
		// Dispatch completion is not publication completion: use the same
		// original F1 inspection wait as the existing outbound fixtures.
		waitFor(t, 2*time.Second, "original H1 outbound CM publication", func() bool {
			return len(f1Members(t, s).sessions) == n+1
		})
		cm.mu.Lock()
		originalSlots = append([]*slot(nil), cm.slots...)
		cm.mu.Unlock()
		fixtures = append(fixtures, f)
	}
	clock.Store(int64(3 * time.Second))
	facts, err := s.captureOwnedFindNodeObservation(t.Context())
	if err != nil || len(facts.facts.allOriginal) != count {
		t.Fatal("rate RED needs complete genuine F1 owners", len(facts.facts.allOriginal), err)
	}
	for _, f := range fixtures {
		id := f.inbound.id
		if direction == "outbound" {
			id = f.outbound.connID
		}
		matched := false
		for _, member := range facts.facts.allOriginal {
			if member.ConnID() == id {
				matched = true
			}
		}
		if !matched {
			t.Fatal("genuine original source not in actual capture")
		}
	}
	return s, fixtures
}

// Follow the exact existing lane order. A missing target is expected AFTER
// genuine authority/strict parsing, but is not a successful intake/admission.
// The RED asks that raw budget refusal happen before paying unlimited scans.
func h1RawRequestAdmitted(t *testing.T, s *Service, f f1ProofFixture, direction string, number int) bool {
	t.Helper()
	target := domain.PeerIdentity{0xfe, 0xe1, byte(number), byte(number >> 8)}
	request := protocol.FindNodeRequest{Mainnet: true, ID: domain.FindNodeRequestID(number), Target: target, Challenge: domain.FindNodeChallenge{1, byte(number)}}
	raw, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(strings.NewReader(string(raw) + "\n"))
	var receipt ownedFindNodeReceive
	var claimed bool
	var receiveErr, readErr error
	if direction == "inbound" {
		_, receipt, claimed, receiveErr, readErr = s.readInboundOwnedFindNodeLine(reader, f.inbound.id, f.inbound)
		if readErr != nil || !claimed {
			t.Fatal("original inbound read", claimed, readErr)
		}
		if !s.admitInboundCommandLine(f.inbound.id, fmt.Sprintf("h1-owned-%d", f.inbound.id), string(raw)) {
			return false
		}
		if receiveErr != nil {
			if errors.Is(receiveErr, findnode.ErrBudget) {
				return false
			}
			t.Fatal(receiveErr)
		}
		err = s.dispatchOwnedFindNodeReceive(receipt)
	} else {
		f.outbound.common.mu.Lock()
		owner := f.outbound.common.ownerLocked()
		f.outbound.common.mu.Unlock()
		_, receipt, claimed, receiveErr, readErr = s.readOutboundOwnedFindNodeLine(reader, f.outbound, owner)
		if readErr != nil || !claimed {
			t.Fatal("original outbound read", claimed, readErr)
		}
		if receiveErr != nil {
			if errors.Is(receiveErr, findnode.ErrBudget) {
				return false
			}
			t.Fatal(receiveErr)
		}
		err = s.dispatchOutboundOwnedFindNode(f.outbound, receipt)
	}
	if errors.Is(err, findnode.ErrBudget) {
		return false
	}
	if !errors.Is(err, findnode.ErrNotReady) {
		t.Fatal("valid unknown target must reach original target selection", err)
	}
	if s.bridgeCapture.intake.OwnedRoundPending() {
		t.Fatal("unknown target unexpectedly retained intake work")
	}
	return true
}

func TestFindNodeH1RawSessionBurstContract(t *testing.T) {
	for _, direction := range []string{"inbound", "outbound"} {
		t.Run(direction, func(t *testing.T) {
			s, sources := h1RawOriginalSources(t, direction, 1)
			for n := 1; n <= 16; n++ {
				if !h1RawRequestAdmitted(t, s, sources[0], direction, n) {
					t.Fatalf("legal raw session burst refused at%d", n)
				}
			}
			if h1RawRequestAdmitted(t, s, sources[0], direction, 17) {
				t.Fatal("H1 session raw request17 admitted beyond burst16")
			}
			key := fmt.Sprintf("h1-owned-%d", sources[0].inbound.id)
			if direction == "outbound" {
				key = outboundControlFrameLimitKey(sources[0].outbound.connID)
			}
			if !s.cmdLimiter.allowCommand(key) {
				t.Fatal("FIND_NODE limit exhausted unrelated generic command budget")
			}
		})
	}
}

func TestFindNodeH1RawNodeAdmissionContract(t *testing.T) {
	for _, direction := range []string{"inbound", "outbound"} {
		t.Run(direction, func(t *testing.T) {
			s, sources := h1RawOriginalSources(t, direction, 3)
			admitted := 0
			for n := 1; n <= 33; n++ {
				source := sources[(n-1)/16]
				if h1RawRequestAdmitted(t, s, source, direction, n) {
					admitted++
				}
			}
			// No source exceeds its session burst:16+16+1 at one frozen point.
			// Only an upper bound is asserted, not a promise of32 successes.
			if admitted > 32 {
				t.Fatalf("H1 node admitted%d raw requests beyond32 at one point", admitted)
			}
			if admitted == 0 {
				t.Fatal("fixture admitted no genuine unknown-target request")
			}
		})
	}
}
