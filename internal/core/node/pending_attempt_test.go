package node

import (
	"fmt"
	"sync"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func pendingPush(id string, recipient domain.PeerIdentity) protocol.Frame {
	return protocol.Frame{Type: "push_message", Topic: "dm", Item: &protocol.MessageFrame{
		ID: id, Sender: idPeerB.String(), Recipient: recipient.String(), Body: "old",
	}}
}

// Pause the real session admission between extraction and return. A
// zero-capacity send queue exercises backpressure without a live socket.
func pausePendingAttempt(t *testing.T, s *Service, addr domain.PeerAddress, route bool, capacity int) func() {
	t.Helper()
	s.sessions[addr] = &peerSession{address: addr, sendCh: make(chan peerSendItem, capacity)}
	s.health[addr] = &peerHealth{Address: addr, Connected: true, State: peerStateHealthy}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	s.sendAdmissionBarrier = func() { once.Do(func() { close(entered); <-release }) }
	go func() {
		defer close(done)
		if route {
			s.drainPendingForIdentities(map[domain.PeerIdentity]struct{}{idTargetX: {}})
		} else {
			s.flushPendingPeerFrames(addr)
		}
	}()
	resume := sync.OnceFunc(func() { close(release); waitS6Pending(t, done) })
	t.Cleanup(resume)
	waitS6Pending(t, entered)
	return resume
}

func checkPendingKeys(t *testing.T, s *Service, want int) {
	t.Helper()
	requireS6Pending(t, s, int64(want))
	s.deliveryMu.RLock()
	defer s.deliveryMu.RUnlock()
	seen := make(map[pendingKey]bool)
	for addr, frames := range s.pending {
		if len(frames) > s.pendingRingSize() {
			t.Fatalf("peer %s exceeds ring capacity", addr)
		}
		for _, item := range frames {
			key := pendingFrameKey(addr, item.Frame)
			if _, ok := s.pendingKeys[key]; !ok || seen[key] {
				t.Fatalf("missing or duplicate pending key: %+v", key)
			}
			seen[key] = true
		}
	}
	if len(seen) != want || len(s.pendingKeys) != want || len(s.pendingReserved) != 0 || s.AggregateStatus().PendingMessages != want {
		t.Fatalf("slots=%d keys=%d reserved=%d aggregate=%d, want %d", len(seen), len(s.pendingKeys), len(s.pendingReserved), s.AggregateStatus().PendingMessages, want)
	}
}

func TestPendingReservationProtectsGlobalCapacity(t *testing.T) {
	for _, route := range []bool{false, true} {
		t.Run(fmt.Sprintf("route=%v", route), func(t *testing.T) {
			s, _ := newS6PendingObservedService(t)
			const addr domain.PeerAddress = "10.81.0.1:64646"
			first := pendingPush("a", idTargetX)
			if !s.queuePeerFrame(addr, first) {
				t.Fatal("enqueue refused")
			}
			resume := pausePendingAttempt(t, s, addr, route, 0)
			// A second frame with the same unsigned ID but another recipient is
			// distinct. A newer payload for the original key consumes no extra slot.
			if !s.queuePeerFrame(addr, pendingPush("a", idPeerB)) {
				t.Fatal("distinct recipient refused")
			}
			for i := 0; i < maxPendingFramesTotal-2; i++ {
				peer := domain.PeerAddress(fmt.Sprintf("10.82.0.%d:64646", 1+i/maxPendingFramesPerPeer))
				if !s.queuePeerFrame(peer, pendingPush(fmt.Sprint(i), idPeerB)) {
					t.Fatalf("admission %d refused early", i)
				}
			}
			if s.queuePeerFrame("10.83.0.1:64646", first) {
				t.Fatal("another peer consumed the reserved slot")
			}
			newer := pendingPush("a", idTargetX)
			newer.Item.Body = "latest"
			if !s.queuePeerFrame(addr, newer) {
				t.Fatal("same key consumed a second slot")
			}
			requireS6Pending(t, s, maxPendingFramesTotal-1)
			resume()
			checkPendingKeys(t, s, maxPendingFramesTotal)
			if got := s.pending[addr]; len(got) != 2 || got[0].Frame.Item.Body != "latest" || got[1].Frame.Item.Recipient != idPeerB.String() {
				t.Fatalf("wrong replacement or order: %+v", got)
			}
		})
	}
}

func TestPendingReservationRingAndWithdrawals(t *testing.T) {
	for _, route := range []bool{false, true} {
		for _, withdraw := range []bool{false, true} {
			t.Run(fmt.Sprintf("route=%v/withdraw=%v", route, withdraw), func(t *testing.T) {
				s, _ := newS6PendingObservedService(t)
				s.cfg.PendingRingSize = 2
				const addr domain.PeerAddress = "10.81.0.1:64646"
				first := pendingPush("a", idTargetX)
				if !s.queuePeerFrame(addr, first) || !s.queuePeerFrame(addr, pendingPush("b", idPeerB)) {
					t.Fatal("initial enqueue refused")
				}
				resume := pausePendingAttempt(t, s, addr, route, 0)
				want := 2
				if withdraw {
					s.deliveryMu.Lock()
					s.beginPendingQueueObservationLocked()
					s.clearPendingMessageLocked(messageIdentityOf(frameEnvelope(first)))
					s.commitPendingQueueObservationLocked()
					s.deliveryMu.Unlock()
					want = 1
				} else if !s.queuePeerFrame(addr, pendingPush("c", idPeerB)) {
					t.Fatal("concurrent enqueue refused")
				}
				resume()
				checkPendingKeys(t, s, want)
				got := s.pending[addr]
				if got[0].Frame.Item.ID != "b" || want == 2 && got[1].Frame.Item.ID != "c" {
					t.Fatal("lost order or resurrected removed frame")
				}
			})
		}
	}
}

func TestPendingSuccessfulFlushPublishesConcurrentCount(t *testing.T) {
	s, _ := newS6PendingObservedService(t)
	const addr domain.PeerAddress = "10.81.0.1:64646"
	s.eventBus = ebus.New()
	t.Cleanup(s.eventBus.Shutdown)
	count := -1
	s.eventBus.Subscribe(ebus.TopicPeerPendingChanged, func(delta ebus.PeerPendingDelta) { count = delta.Count }, ebus.WithSync())
	if !s.queuePeerFrame(addr, pendingPush("first", idTargetX)) {
		t.Fatal("initial enqueue refused")
	}
	resume := pausePendingAttempt(t, s, addr, false, 1)
	if !s.queuePeerFrame(addr, pendingPush("second", idTargetX)) {
		t.Fatal("concurrent enqueue refused")
	}
	count = -1
	resume()
	checkPendingKeys(t, s, 1)
	if count != 1 || s.pending[addr][0].Frame.Item.ID != "second" {
		t.Fatalf("flush published count %d, want 1", count)
	}
}

// A partial route drain and a full reconnect flush overlap while another
// producer appends to the same address. Neither completion order may
// move a later item ahead of one of the interleaved original recipients.
func TestPendingReservationOverlappingReturns(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("reverse=%v", reverse), func(t *testing.T) {
			s, _ := newS6PendingObservedService(t)
			const addr domain.PeerAddress = "10.81.0.1:64646"
			for _, f := range []protocol.Frame{pendingPush("a", idTargetX), pendingPush("b", idPeerB), pendingPush("c", idTargetX)} {
				if !s.queuePeerFrame(addr, f) {
					t.Fatal("enqueue refused")
				}
			}
			take := func(match func(pendingFrame) bool) []pendingAttempt {
				s.deliveryMu.Lock()
				defer s.deliveryMu.Unlock()
				s.beginPendingQueueObservationLocked()
				batch := s.takePendingLocked(addr, match)
				s.commitPendingQueueObservationLocked()
				return batch
			}
			a := take(func(item pendingFrame) bool { return item.Frame.Item.Recipient == idTargetX.String() })
			b := take(nil)
			if !s.queuePeerFrame(addr, pendingPush("d", idPeerB)) {
				t.Fatal("concurrent enqueue refused")
			}
			if reverse {
				a, b = b, a
			}
			for _, batch := range [][]pendingAttempt{a, b} {
				s.finishPendingAttempts(map[domain.PeerAddress][]pendingAttempt{addr: batch}, "", false)
			}
			checkPendingKeys(t, s, 4)
			for i, want := range []string{"a", "b", "c", "d"} {
				if got := s.pending[addr][i].Frame.Item.ID; got != want {
					t.Fatalf("position %d: got %s want %s", i, got, want)
				}
			}
		})
	}
}
