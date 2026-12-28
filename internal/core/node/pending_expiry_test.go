package node

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// All delivery paths see the same three frames. The first is too old for
// the queue, the second is fresh in the queue but past the payload's TTL,
// and the last proves the path actually delivered the surviving frame.
func TestPendingExpiryAcrossDeliveryPaths(t *testing.T) {
	for _, path := range []string{"reconnect", "route", "inbound"} {
		t.Run(path, func(t *testing.T) {
			s, _ := newS6PendingObservedService(t)
			const addr domain.PeerAddress = "10.81.0.5:64646"
			now := time.Now().UTC()
			stale := pendingPush("stale", idTargetX)
			expired := pendingPush("expired", idTargetX)
			expired.Item.CreatedAt = now.Add(-time.Hour).Format(time.RFC3339)
			expired.Item.TTLSeconds = 60
			fresh := pendingPush("fresh", idTargetX)
			for _, f := range []protocol.Frame{stale, expired, fresh} {
				if !s.queuePeerFrame(addr, f) {
					t.Fatal("enqueue refused")
				}
			}
			s.pending[addr][0].QueuedAt = now.Add(-pendingFrameTTL - time.Second)
			var sent protocol.Frame
			if path == "inbound" {
				const conn = netcore.ConnID(8012)
				reader := attachPushObserver(t, s, idTargetX.String(), conn)
				s.flushPendingFireAndForget(conn, addr)
				sent = readPushedFrame(t, reader, "push_message", 3*time.Second)
			} else {
				ch := make(chan peerSendItem, 3)
				s.sessions[addr] = &peerSession{address: addr, sendCh: ch}
				s.health[addr] = &peerHealth{Address: addr, Connected: true, State: peerStateHealthy}
				if path == "route" {
					s.drainPendingForIdentities(map[domain.PeerIdentity]struct{}{idTargetX: {}})
				} else {
					s.flushPendingPeerFrames(addr)
				}
				if len(ch) != 1 {
					t.Fatalf("sent %d frames, want 1", len(ch))
				}
				sent = (<-ch).Frame
			}
			if sent.Item == nil || sent.Item.ID != "fresh" {
				t.Fatalf("delivered wrong frame: %+v", sent.Item)
			}
			checkPendingKeys(t, s, 0)
		})
	}
}

func TestPendingExpiryIdleSweep(t *testing.T) {
	s, _ := newS6PendingObservedService(t)
	const addr domain.PeerAddress = "10.81.0.5:64646"
	const other domain.PeerAddress = "10.81.0.6:64646"
	now := time.Now().UTC().Truncate(time.Second)
	direct := s6PendingFrame(s, "expired")
	direct.CreatedAt = now.Add(-time.Minute).Format(time.RFC3339)
	direct.TTLSeconds = 60
	live := s6PendingFrame(s, "keep")
	live.TTLSeconds = 0
	stale := pendingPush("stale", idTargetX)
	for _, f := range []protocol.Frame{direct, live, stale} {
		if !s.queuePeerFrame(addr, f) {
			t.Fatal("enqueue refused")
		}
	}
	s.pending[addr][1].QueuedAt = now.Add(-time.Hour)
	s.pending[addr][2].QueuedAt = now.Add(-pendingFrameTTL)
	relay := direct
	relay.Type = "relay_message"
	if !s.queuePeerFrame(other, relay) {
		t.Fatal("relay refused")
	}
	s.eventBus = ebus.New()
	t.Cleanup(s.eventBus.Shutdown)
	counts := map[domain.PeerAddress]int{}
	s.eventBus.Subscribe(ebus.TopicPeerPendingChanged, func(delta ebus.PeerPendingDelta) { counts[delta.Address] = delta.Count }, ebus.WithSync())
	before := requireS6Pending(t, s, 4)
	s.sweepExpiredPending(now.Add(-time.Nanosecond))
	checkPendingKeys(t, s, 4)
	if len(counts) != 0 {
		t.Fatal("premature expiration")
	}
	s.sweepExpiredPending(now)
	checkPendingKeys(t, s, 1)
	if len(counts) != 2 || counts[addr] != 1 || counts[other] != 0 || s.pending[addr][0].Frame.ID != live.ID {
		t.Fatalf("wrong survivors or deltas: %v", counts)
	}
	if got := s.outbound[messageIdentityOf(frameEnvelope(direct))].Status; got != "expired" {
		t.Fatalf("outbound state: %s", got)
	}
	if after := requireS6Pending(t, s, 1); after.Sequence != before.Sequence+1 {
		t.Fatal("sweep did not commit as a single queue operation")
	}
}
