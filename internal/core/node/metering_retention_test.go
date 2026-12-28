package node

import (
	"fmt"
	"maps"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/connauth"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/transport"
)

func TestEmitTrafficDeltasRetiresOldCounters(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.eventBus = ebus.New()
	defer s.eventBus.Shutdown()
	var reports int
	s.eventBus.Subscribe(ebus.TopicPeerTrafficUpdated, func(batch ebus.PeerTrafficBatch) {
		for _, row := range batch.Peers {
			if row.Address == "p0" && row.BytesSent == 11 {
				reports++
			}
		}
	}, ebus.WithSync())
	registerInboundMeteredConn(t, s, 101, "live:64646", 256, nil)
	for i := 0; i <= 200; i++ {
		addr := domain.PeerAddress(fmt.Sprintf("p%d", i%200))
		s.health = map[domain.PeerAddress]*peerHealth{addr: {Address: addr, BytesSent: 11}}
		s.emitTrafficDeltas()
		s.emitTrafficDeltas()
		if len(s.lastTrafficSnap) != 2 || s.lastTrafficSnap["live:64646"][0] != 256 {
			t.Fatalf("unexpected traffic history at %d: %v", i, s.lastTrafficSnap)
		}
	}
	if reports != 2 {
		t.Fatalf("returning peer reported %d times", reports)
	}
}

func TestEmitTrafficDeltasIncludesQuietConnectionsAndPendingSends(t *testing.T) {
	s := newTestService(t, config.NodeTypeFull)
	s.eventBus = ebus.New()
	defer s.eventBus.Shutdown()
	var batches []ebus.PeerTrafficBatch
	s.eventBus.Subscribe(ebus.TopicPeerTrafficUpdated, func(batch ebus.PeerTrafficBatch) {
		batches = append(batches, batch)
	}, ebus.WithSync())

	registerInboundMeteredConn(t, s, 101, "inbound", 0, nil)
	registerInboundMeteredConn(t, s, 102, "handshake", 12, &connauth.State{})
	s.peerMu.Lock()
	s.peers = []transport.Peer{{Address: "candidate"}}
	s.health = map[domain.PeerAddress]*peerHealth{"idle": {Address: "idle"}}
	s.sessions["fallback"] = &peerSession{}
	s.dialOrigin = map[domain.PeerAddress]domain.PeerAddress{"fallback": "primary"}
	s.peerMu.Unlock()
	s.deliveryMu.Lock()
	s.pending["queued"] = []pendingFrame{{Frame: protocol.Frame{Type: "send_message", ID: "first"}}}
	s.pending["empty"] = nil
	s.deliveryMu.Unlock()
	s.emitTrafficDeltas()

	s.deliveryMu.Lock()
	attempts := s.takePendingLocked("queued", nil)
	s.deliveryMu.Unlock()
	s.emitTrafficDeltas()
	s.deliveryMu.Lock()
	attempts[0].result = pendingSent
	s.settlePendingLocked("queued", attempts, "")
	s.deliveryMu.Unlock()
	s.emitTrafficDeltas()

	if len(batches) != 3 {
		t.Fatalf("got %d quiet batches, want 3", len(batches))
	}
	want := map[domain.PeerAddress]struct{}{
		"candidate": {}, "idle": {}, "fallback": {}, "primary": {},
		"inbound": {}, "handshake": {}, "queued": {},
	}
	for i, batch := range batches {
		if i == 2 {
			delete(want, "queued")
		}
		if batch.CapturedAt.IsZero() || !maps.Equal(batch.Current, want) || len(batch.Peers) != 0 {
			t.Fatalf("batch %d = %+v, want members %v and no attributed traffic", i, batch, want)
		}
	}
}
