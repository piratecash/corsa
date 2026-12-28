package node

import (
	"fmt"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestCancelBatchFiltersWholeIdentitiesOnce(t *testing.T) {
	s, _ := newS6PendingObservedService(t)
	const addr domain.PeerAddress = "10.81.0.7:64646"
	const other domain.PeerAddress = "10.81.0.8:64646"
	first := s6PendingFrame(s, "first")
	second := s6PendingFrame(s, "second")
	keep := s6PendingFrame(s, "keep")
	transit := pendingPush("first", idTargetX)
	own := pendingPush("first", idTargetX)
	own.Item.Sender = s.Address()
	anotherTopic := pendingPush("first", idTargetX)
	anotherTopic.Item.Sender = s.Address()
	anotherTopic.Topic = "another"
	for _, frame := range []protocol.Frame{first, keep, second, own, transit, anotherTopic} {
		if !s.queuePeerFrame(addr, frame) {
			t.Fatal("enqueue refused")
		}
	}
	if !s.queuePeerFrame(other, first) {
		t.Fatal("second address refused")
	}
	s.eventBus = ebus.New()
	t.Cleanup(s.eventBus.Shutdown)
	seen := make(map[domain.PeerAddress][]int)
	s.eventBus.Subscribe(ebus.TopicPeerPendingChanged, func(delta ebus.PeerPendingDelta) {
		seen[delta.Address] = append(seen[delta.Address], delta.Count)
	}, ebus.WithSync())
	before := requireS6Pending(t, s, 7)
	scope := map[protocol.MessageID]struct{}{"first": {}, "second": {}, "confirmed": {}}
	s.frozenDeliveries = s.ownMessageSet(scope, idTargetX.String())
	s.markedNeverEmitted = s.ownMessageSet(scope, idTargetX.String())
	result, err := s.CancelOutgoingDeliveriesTo(idTargetX, scope)
	if err != nil || result.Cancelled != 2 || len(s.cancelledDeliveries) != 2 || len(s.frozenDeliveries) != 0 || len(s.markedNeverEmitted) != 0 {
		t.Fatalf("scope not released, cancellation=%+v err=%v", result, err)
	}
	checkPendingKeys(t, s, 3)
	if got := s.pending[addr]; got[0].Frame.ID != "keep" || got[1].Frame.Item.Sender != idPeerB.String() || got[2].Frame.Topic != "another" {
		t.Fatal("wrong survivors")
	}
	if len(seen) != 2 || len(seen[addr]) != 1 || seen[addr][0] != 3 || len(seen[other]) != 1 || seen[other][0] != 0 {
		t.Fatalf("expected one final count per peer, got %v", seen)
	}
	if requireS6Pending(t, s, 3).Sequence != before.Sequence+1 {
		t.Fatal("batch committed more than once")
	}
}

func TestCancelBatchRevokesExtractedSlots(t *testing.T) {
	s, _ := newS6PendingObservedService(t)
	const addr domain.PeerAddress = "10.81.0.7:64646"
	if !s.queuePeerFrame(addr, s6PendingFrame(s, "withdrawn")) || !s.queuePeerFrame(addr, pendingPush("withdrawn", idTargetX)) {
		t.Fatal("enqueue refused")
	}
	resume := pausePendingAttempt(t, s, addr, false, 0)
	result, err := s.CancelOutgoingDeliveriesTo(idTargetX, nil)
	if err != nil || result.Cancelled != 1 {
		t.Fatalf("withdrawal=%+v err=%v", result, err)
	}
	resume()
	checkPendingKeys(t, s, 1)
	if s.pending[addr][0].Frame.Type != "push_message" || len(s.outbound) != 0 {
		t.Fatal("withdrawal reappeared or transit was removed")
	}
}

func TestCancellationWindowExpiresWithoutFurtherWrites(t *testing.T) {
	s, _ := newS6PendingObservedService(t)
	start := time.Now().UTC()
	now := start
	s.deliveryClock = func() time.Time { return now }
	ids := []messageIdentity{}
	for _, id := range []protocol.MessageID{"claim", "confirm", "idle"} {
		if _, err := s.CancelOutgoingDelivery(id, idTargetX); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, s.ownMessageIdentity(id, idTargetX.String()))
	}
	now = start.Add(cancelledDeliveryMemory - time.Nanosecond)
	if got := s.claimEmissionLocked(ids, start, nil); len(got.Withheld) != len(ids) {
		t.Fatal("premature expiry at claim")
	}
	if got := s.confirmEmission(emissionOutcome{Unproven: ids}, nil, start); len(got.Withheld) != len(ids) {
		t.Fatal("premature expiry at confirmation")
	}
	now = start.Add(cancelledDeliveryMemory)
	if got := s.claimEmissionLocked(ids[:1], start, nil); len(got.Withheld) != 0 {
		t.Fatal("stale claim gate")
	}
	if got := s.confirmEmission(emissionOutcome{Unproven: ids[1:2]}, nil, start); len(got.Withheld) != 0 {
		t.Fatal("stale confirmation gate")
	}
	if len(s.cancelledDeliveries) != 1 {
		t.Fatal("gate reclaimed unrelated entries")
	}
	s.sweepTerminalOutbound(now)
	if len(s.cancelledDeliveries) != 0 {
		t.Fatal("idle sweep retained expired cancellation")
	}
}

// Time the withdrawal itself. Set up one frame and one backlog envelope
// per ID, with each peer queue bounded by the ordinary ring capacity.
func BenchmarkCancelOutgoingDeliveriesTo(b *testing.B) {
	for _, n := range []int{16, 128, 1024, maxPendingFramesTotal} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := &Service{identity: &identity.Identity{Address: idNodeA.String()}, topics: make(map[string][]protocol.Envelope), pending: make(map[domain.PeerAddress][]pendingFrame), pendingKeys: make(map[pendingKey]struct{}, n)}
			backlog := make([]protocol.Envelope, n)
			queues := make(map[domain.PeerAddress][]pendingFrame)
			for i := range n {
				id := fmt.Sprint(i)
				addr := domain.PeerAddress(fmt.Sprintf("peer-%d", i/maxPendingFramesPerPeer))
				frame := protocol.Frame{Type: "send_message", Topic: "dm", ID: id, Address: s.identity.Address, Recipient: idTargetX.String()}
				backlog[i] = frameEnvelope(frame)
				queues[addr] = append(queues[addr], pendingFrame{Frame: frame})
			}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				s.topics["dm"] = append([]protocol.Envelope(nil), backlog...)
				for addr, frames := range queues {
					s.pending[addr] = append([]pendingFrame(nil), frames...)
					for i := range frames {
						s.pendingKeys[pendingFrameKey(addr, frames[i].Frame)] = struct{}{}
					}
				}
				s.cancelledDeliveries = nil
				b.StartTimer()
				res, err := s.CancelOutgoingDeliveriesTo(idTargetX, nil)
				if err != nil || res.Cancelled != n || len(s.pendingKeys) != 0 {
					b.Fatalf("cancelled=%d err=%v", res.Cancelled, err)
				}
			}
		})
	}
}
