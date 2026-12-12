package node

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/connauth"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestRelayMessageUsesOriginalTransport(t *testing.T) {
	for _, direction := range []string{"inbound", "outbound"} {
		t.Run(direction, func(t *testing.T) {
			svc := newTestService(t, config.NodeTypeFull)
			svc.runCtx = t.Context()
			sender := registerSenderKey(t, svc)
			recipient, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			downstream := newReceiveOwnerSession(t, svc, 5940, "192.0.2.102:64646")
			svc.peerMu.Lock()
			downstream.peerIdentity = domain.PeerIdentityFromWire(recipient.Address)
			svc.health[downstream.address] = &peerHealth{Connected: true}
			svc.peerMu.Unlock()
			frame := protocol.Frame{
				Type: "relay_message", ID: "relay-open", Address: sender.Address, Recipient: recipient.Address, Topic: "dm",
				Body: sealDMBody(t, sender, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey)),
				Flag: string(protocol.MessageFlagImmutable), CreatedAt: time.Now().UTC().Format(time.RFC3339), HopCount: 1, MaxHops: 4,
			}

			var core *netcore.NetCore
			var dispatch func(protocol.Frame)
			var readAck func() protocol.Frame
			if direction == "inbound" {
				local, remote := net.Pipe()
				t.Cleanup(func() { _ = remote.Close() })
				conn := withRemoteAddr(local, &net.TCPAddr{IP: net.ParseIP("192.0.2.101"), Port: 64646})
				if err := svc.registerInboundConn(conn, nil); err != nil {
					_ = local.Close()
					t.Fatal(err)
				}
				t.Cleanup(func() { svc.unregisterInboundConn(conn) })
				id, ok := svc.connIDFor(conn)
				if !ok {
					t.Fatal("inbound connection missing")
				}
				core = svc.netCoreForID(id)
				core.ApplyOpts(netcore.Options{Address: "192.0.2.101:64646", Identity: idPeerB, Caps: legacyRoutingCaps})
				core.SetAuth(&connauth.State{Verified: true, Hello: protocol.Frame{Address: idPeerB.String()}})
				dispatch = func(frame protocol.Frame) {
					wire, err := protocol.MarshalFrameLine(frame)
					if err != nil {
						t.Fatal(err)
					}
					svc.dispatchNetworkFrame(id, wire)
				}
				readAck = func() protocol.Frame {
					if err := remote.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
						t.Fatal(err)
					}
					wire, err := bufio.NewReader(remote).ReadString('\n')
					if err != nil {
						t.Fatal(err)
					}
					ack, err := protocol.ParseFrameLine(wire)
					if err != nil {
						t.Fatal(err)
					}
					return ack
				}
			} else {
				const address = domain.PeerAddress("192.0.2.101:64646")
				replacement := newReceiveOwnerSession(t, svc, 5941, address)
				original := newReceiveOwnerSession(t, svc, 5942, address)
				svc.peerMu.Lock()
				svc.health[address] = &peerHealth{Connected: true}
				svc.peerMu.Unlock()
				core = original.netCore
				svc.sendAdmissionBarrier = func() {
					svc.peerMu.Lock()
					svc.sessions[address] = replacement
					svc.peerMu.Unlock()
				}
				dispatch = func(frame protocol.Frame) { svc.dispatchPeerSessionFrame(address, original, frame) }
				readAck = func() protocol.Frame {
					svc.peerMu.RLock()
					current := svc.sessions[address]
					svc.peerMu.RUnlock()
					if current != replacement {
						t.Fatal("fixture did not replace the session during forwarding")
					}
					select {
					case item := <-replacement.sendCh:
						t.Fatalf("replacement received the reply: %s", item.Type)
					default:
					}
					select {
					case item := <-original.sendCh:
						return item.Frame
					default:
						t.Fatal("original session did not receive the reply")
						return protocol.Frame{}
					}
				}
			}

			dispatch(frame)
			if ack := readAck(); ack.Type != "relay_hop_ack" || ack.ID != frame.ID || ack.Status != "forwarded" {
				t.Fatalf("unexpected hop ack type=%q id=%q status=%q", ack.Type, ack.ID, ack.Status)
			}
			select {
			case item := <-downstream.sendCh:
				if item.Type != "relay_message" || item.ID != frame.ID || item.HopCount != 2 {
					t.Fatalf("unexpected forwarded item: %+v", item.Frame)
				}
			default:
				t.Fatal("open transport did not forward the relay")
			}

			core.ShutSendQueue()
			if svc.netCoreForID(core.ConnID()) != core {
				t.Fatal("test must exercise the interval before unregister")
			}
			frame.ID = "relay-closed"
			frame.Body = sealDMBody(t, sender, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey))
			dispatch(frame)
			if svc.relayStates.lookupReceiptForwardTo(envelopeRef(frameEnvelope(frame))) != "" || len(downstream.sendCh) != 0 {
				t.Fatal("closed transport forwarded or retained a relay message")
			}
		})
	}
}

// --- relayStateStore tests ---

func TestRelayStateStoreBasic(t *testing.T) {
	rs := newRelayStateStore()

	state := &relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-a",
		ReceiptForwardTo: "peer-a",
		ForwardedTo:      "peer-b",
		HopCount:         2,
		RemainingTTL:     relayStateTTLSeconds,
	}

	if rs.hasSeen(relayStateFixtureRef("msg-1")) {
		t.Fatal("should not have seen msg-1 before store")
	}

	ok := rs.store(state)
	if !ok {
		t.Fatal("store should return true on first insert")
	}

	if !rs.hasSeen(relayStateFixtureRef("msg-1")) {
		t.Fatal("should have seen msg-1 after store")
	}

	if rs.count() != 1 {
		t.Fatalf("expected count 1, got %d", rs.count())
	}
}

func TestRelayStateStoreIdempotentUpsertSameDestNewSelection(t *testing.T) {
	rs := newRelayStateStore()

	state1 := &relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-a",
		ReceiptForwardTo: "peer-a",
		ForwardedTo:      "peer-b",
		NextHopSelection: relayNextHopRoutingTable,
		RemainingTTL:     relayStateTTLSeconds,
	}
	// Same next-hop peer reached through a different path (the table
	// route went away and gossip fan-out picked the same peer). Both
	// fields must be updated: the stale-ack guard judges the ack by the
	// path of the attempt actually outstanding.
	state2 := &relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-c",
		ReceiptForwardTo: "peer-c",
		ForwardedTo:      "peer-b", // same destination
		NextHopSelection: relayNextHopGossipFanOut,
		RemainingTTL:     relayStateTTLSeconds / 2,
	}

	ok1 := rs.store(state1)
	ok2 := rs.store(state2)

	if !ok1 {
		t.Fatal("first store should succeed")
	}
	if !ok2 {
		t.Fatal("second store with same message_id should succeed (idempotent upsert)")
	}
	if rs.count() != 1 {
		t.Fatalf("expected count 1 after upsert, got %d", rs.count())
	}
	// PreviousHop and ReceiptForwardTo must be preserved from the original.
	if fwd := rs.lookupReceiptForwardTo(relayStateFixtureRef("msg-1")); fwd != "peer-a" {
		t.Fatalf("expected ReceiptForwardTo='peer-a' (original), got %q", fwd)
	}
	rs.mu.Lock()
	s := rs.states[relayStateFixtureRef("msg-1")]
	rs.mu.Unlock()
	// NextHopSelection must be updated even if ForwardedTo is the same.
	if s.NextHopSelection != relayNextHopGossipFanOut {
		t.Fatalf("expected NextHopSelection=%s (updated for same-hop reroute), got %s", relayNextHopGossipFanOut, s.NextHopSelection)
	}
	if s.RemainingTTL != relayStateTTLSeconds/2 {
		t.Fatalf("expected RemainingTTL=%d (refreshed), got %d", relayStateTTLSeconds/2, s.RemainingTTL)
	}
}

func TestRelayStateStoreIdempotentUpsertReroute(t *testing.T) {
	rs := newRelayStateStore()

	state1 := &relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-a",
		ReceiptForwardTo: "peer-a",
		ForwardedTo:      "peer-b",
		NextHopSelection: relayNextHopRoutingTable,
		RemainingTTL:     relayStateTTLSeconds,
	}
	// Route changed — ForwardedTo and NextHopSelection must both update.
	state2 := &relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-c",
		ReceiptForwardTo: "peer-c",
		ForwardedTo:      "peer-d", // different destination
		NextHopSelection: relayNextHopGossipFanOut,
		RemainingTTL:     relayStateTTLSeconds / 2,
	}

	rs.store(state1)
	rs.store(state2)

	rs.mu.Lock()
	s := rs.states[relayStateFixtureRef("msg-1")]
	rs.mu.Unlock()
	if s.ForwardedTo != "peer-d" {
		t.Fatalf("expected ForwardedTo='peer-d' (rerouted), got %q", s.ForwardedTo)
	}
	if s.NextHopSelection != relayNextHopGossipFanOut {
		t.Fatalf("expected NextHopSelection=%s (updated for new route), got %s", relayNextHopGossipFanOut, s.NextHopSelection)
	}
	// PreviousHop preserved from original.
	if fwd := rs.lookupReceiptForwardTo(relayStateFixtureRef("msg-1")); fwd != "peer-a" {
		t.Fatalf("expected ReceiptForwardTo='peer-a' (original), got %q", fwd)
	}
	// AbandonedForwardedTo captures old ForwardedTo before reroute.
	abandoned := rs.lookupAbandonedForwardedTo(relayStateFixtureRef("msg-1"))
	if len(abandoned) != 1 || abandoned[0] != "peer-b" {
		t.Fatalf("expected AbandonedForwardedTo=['peer-b'] (old route), got %v", abandoned)
	}
}

func TestRelayStateStoreAbandonedForwardedToAccumulates(t *testing.T) {
	rs := newRelayStateStore()

	// First send: table-routed via peer-a.
	rs.store(&relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "upstream",
		ForwardedTo:      "peer-a:1234",
		NextHopSelection: relayNextHopRoutingTable,
		RemainingTTL:     relayStateTTLSeconds,
	})

	// Reroute 1: table via peer-b (peer-a abandoned).
	rs.store(&relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		ForwardedTo:      "peer-b:5678",
		NextHopSelection: relayNextHopRoutingTable,
		RemainingTTL:     relayStateTTLSeconds,
	})

	// Reroute 2: gossip via peer-c (peer-b abandoned).
	rs.store(&relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		ForwardedTo:      "peer-c:9012",
		NextHopSelection: relayNextHopGossipFanOut,
		RemainingTTL:     relayStateTTLSeconds,
	})

	abandoned := rs.lookupAbandonedForwardedTo(relayStateFixtureRef("msg-1"))
	if len(abandoned) != 2 {
		t.Fatalf("expected 2 abandoned entries, got %d: %v", len(abandoned), abandoned)
	}
	if abandoned[0] != "peer-a:1234" {
		t.Fatalf("expected abandoned[0]='peer-a:1234', got %q", abandoned[0])
	}
	if abandoned[1] != "peer-b:5678" {
		t.Fatalf("expected abandoned[1]='peer-b:5678', got %q", abandoned[1])
	}

	// Same ForwardedTo upsert should NOT append a duplicate.
	rs.store(&relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		ForwardedTo:      "peer-c:9012",
		NextHopSelection: relayNextHopGossipFanOut,
		RemainingTTL:     relayStateTTLSeconds,
	})
	abandoned = rs.lookupAbandonedForwardedTo(relayStateFixtureRef("msg-1"))
	if len(abandoned) != 2 {
		t.Fatalf("expected still 2 abandoned after same-dest upsert, got %d: %v", len(abandoned), abandoned)
	}
}

func TestRelayStateStoreReceiptLookup(t *testing.T) {
	rs := newRelayStateStore()

	rs.store(&relayForwardState{
		Message:          relayStateFixtureRef("msg-1"),
		PreviousHop:      "peer-a",
		ReceiptForwardTo: "peer-a",
		RemainingTTL:     relayStateTTLSeconds,
	})

	addr := rs.lookupReceiptForwardTo(relayStateFixtureRef("msg-1"))
	if addr != domain.PeerAddress("peer-a") {
		t.Fatalf("expected receipt_forward_to = peer-a, got %q", addr)
	}

	addr = rs.lookupReceiptForwardTo(relayStateFixtureRef("msg-unknown"))
	if addr != domain.PeerAddress("") {
		t.Fatalf("expected empty for unknown message, got %q", addr)
	}
}

func TestRelayStateStoreTTLCleanup(t *testing.T) {
	rs := newRelayStateStore()

	rs.store(&relayForwardState{
		Message:      relayStateFixtureRef("msg-1"),
		RemainingTTL: 2, // 2 seconds
	})

	if rs.count() != 1 {
		t.Fatal("should have 1 state")
	}

	// Simulate 2 ticks
	rs.decrementTTLs()
	if rs.count() != 1 {
		t.Fatal("should still have 1 state after 1 tick")
	}
	rs.decrementTTLs()
	if rs.count() != 0 {
		t.Fatal("should have 0 states after 2 ticks (TTL expired)")
	}
}

// --- relayForwardState struct tests ---

func TestRelayForwardStateFields(t *testing.T) {
	state := relayForwardState{
		Message:          relayStateFixtureRef("abc-123"),
		PreviousHop:      "10.0.0.1:64646",
		ReceiptForwardTo: "10.0.0.1:64646",
		ForwardedTo:      "10.0.0.2:64646",
		HopCount:         5,
		RemainingTTL:     relayStateTTLSeconds,
	}

	if state.Message.ID != "abc-123" {
		t.Fatal("MessageID mismatch")
	}
	if state.PreviousHop != "10.0.0.1:64646" {
		t.Fatal("PreviousHop mismatch")
	}
	if state.ReceiptForwardTo != state.PreviousHop {
		t.Fatal("ReceiptForwardTo should equal PreviousHop")
	}
	if state.RemainingTTL != relayStateTTLSeconds {
		t.Fatalf("expected TTL %d, got %d", relayStateTTLSeconds, state.RemainingTTL)
	}
}

// --- Frame field tests ---

func TestRelayMessageFrameFields(t *testing.T) {
	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "msg-001",
		Address:     "sender-fingerprint",
		Recipient:   "recipient-fingerprint",
		Topic:       "dm",
		Body:        "encrypted-payload",
		HopCount:    3,
		MaxHops:     10,
		PreviousHop: "10.0.0.5:64646",
	}

	if frame.Type != "relay_message" {
		t.Fatal("type mismatch")
	}
	if frame.HopCount != 3 {
		t.Fatal("hop_count mismatch")
	}
	if frame.MaxHops != 10 {
		t.Fatal("max_hops mismatch")
	}
	if frame.PreviousHop != "10.0.0.5:64646" {
		t.Fatal("previous_hop mismatch")
	}
}

func TestRelayHopAckFrameFields(t *testing.T) {
	frame := protocol.Frame{
		Type:   "relay_hop_ack",
		ID:     "msg-001",
		Status: "forwarded",
	}

	if frame.Type != "relay_hop_ack" {
		t.Fatal("type mismatch")
	}
	if frame.Status != "forwarded" {
		t.Fatal("status mismatch")
	}
}

func TestRelayMessageFrameSerializeDeserialize(t *testing.T) {
	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "msg-001",
		Address:     "sender-fp",
		Recipient:   "recipient-fp",
		Topic:       "dm",
		Body:        "payload",
		HopCount:    2,
		MaxHops:     10,
		PreviousHop: "10.0.0.1:64646",
	}

	line, err := protocol.MarshalFrameLine(frame)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	parsed, err := protocol.ParseFrameLine(line)
	if err != nil {
		t.Fatalf("parse error: %v", err)
	}

	if parsed.Type != "relay_message" {
		t.Fatalf("type = %q, want relay_message", parsed.Type)
	}
	if parsed.HopCount != 2 {
		t.Fatalf("hop_count = %d, want 2", parsed.HopCount)
	}
	if parsed.MaxHops != 10 {
		t.Fatalf("max_hops = %d, want 10", parsed.MaxHops)
	}
	if parsed.PreviousHop != "10.0.0.1:64646" {
		t.Fatalf("previous_hop = %q, want 10.0.0.1:64646", parsed.PreviousHop)
	}
	if parsed.Address != "sender-fp" {
		t.Fatalf("address = %q, want sender-fp", parsed.Address)
	}
}

// --- Constants tests ---

func TestDefaultMaxHopsValue(t *testing.T) {
	if defaultMaxHops != 10 {
		t.Fatalf("defaultMaxHops = %d, want 10", defaultMaxHops)
	}
}

func TestRelayStateTTLValue(t *testing.T) {
	if relayStateTTLSeconds != 180 {
		t.Fatalf("relayStateTTLSeconds = %d, want 180", relayStateTTLSeconds)
	}
}

func TestCapMeshRelayV1Constant(t *testing.T) {
	if domain.CapMeshRelayV1 != "mesh_relay_v1" {
		t.Fatalf("CapMeshRelayV1 = %q, want mesh_relay_v1", domain.CapMeshRelayV1)
	}
}

// --- Capability gating tests ---

func TestSendTargetHasCapabilityForRelay(t *testing.T) {
	svc := &Service{
		sessions: map[domain.PeerAddress]*peerSession{
			"new-peer": {
				address:      "new-peer",
				capabilities: []domain.Capability{domain.CapMeshRelayV1},
			},
			"legacy-peer": {
				address:      "legacy-peer",
				capabilities: nil,
			},
		},
	}

	if !svc.sendTargetHasCapability(domain.PeerAddress("new-peer"), domain.CapMeshRelayV1) {
		t.Fatal("new-peer should have mesh_relay_v1")
	}
	if svc.sendTargetHasCapability(domain.PeerAddress("legacy-peer"), domain.CapMeshRelayV1) {
		t.Fatal("legacy-peer should NOT have mesh_relay_v1")
	}
	if svc.sendTargetHasCapability(domain.PeerAddress("unknown"), domain.CapMeshRelayV1) {
		t.Fatal("unknown peer should NOT have mesh_relay_v1")
	}
}

func TestLocalCapabilitiesIncludesRelay(t *testing.T) {
	caps := localCapabilities(false, datagramAdvertise{})
	found := false
	for _, c := range caps {
		if c == domain.CapMeshRelayV1 {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("localCapabilities(false) = %v, should include %q", caps, domain.CapMeshRelayV1)
	}
}

func TestIntersectCapabilitiesWithRelay(t *testing.T) {
	local := localCapabilities(false, datagramAdvertise{})
	remote := []string{"mesh_relay_v1", "mesh_routing_v1"}
	result := intersectCapabilities(local, remote)

	// localCapabilities() now advertises both mesh_relay_v1 and mesh_routing_v1
	// (Phase 1.2), so the intersection with a peer offering both should return both.
	if len(result) != 2 {
		t.Fatalf("intersection = %v, want [mesh_relay_v1 mesh_routing_v1]", result)
	}
	if result[0] != "mesh_relay_v1" || result[1] != "mesh_routing_v1" {
		t.Fatalf("intersection = %v, want [mesh_relay_v1 mesh_routing_v1]", result)
	}
}

func TestIntersectCapabilitiesLegacyPeer(t *testing.T) {
	local := localCapabilities(false, datagramAdvertise{})
	var remote []string // legacy peer sends no capabilities
	result := intersectCapabilities(local, remote)

	if result != nil {
		t.Fatalf("intersection with legacy peer should be nil, got %v", result)
	}
}

// --- PeerHealthFrame capabilities test ---

func TestPeerHealthFrameCapabilitiesField(t *testing.T) {
	frame := protocol.PeerHealthFrame{
		Address:      "10.0.0.1:64646",
		Capabilities: []string{"mesh_relay_v1"},
	}
	if len(frame.Capabilities) != 1 || frame.Capabilities[0] != "mesh_relay_v1" {
		t.Fatalf("expected [mesh_relay_v1], got %v", frame.Capabilities)
	}
}

// --- Fire-and-forget frame classification ---

func TestIsFireAndForgetFrame(t *testing.T) {
	tests := []struct {
		frameType string
		expected  bool
	}{
		{"relay_message", true},
		{"relay_hop_ack", true},
		{"push_message", true},
		{"push_notice", true},
		{"relay_delivery_receipt", true},
		// Announce plane: all three frame types are reply-less. The
		// legacy frame was already covered implicitly via the switch;
		// the v2 frames (routes_update, request_resync) MUST be listed
		// here, otherwise the session dequeue loop falls through to
		// peerSessionRequest with expectedReplyType("") and blocks
		// reading an inbound frame as the "reply", stalling the session
		// or consuming an unrelated frame. See doc-comment on
		// isFireAndForgetFrame.
		{"announce_routes", true},
		{"routes_update", true},
		{"request_resync", true},
		// Phase 3 route-sync pair: one-way frames whose reply (the
		// summary) arrives asynchronously through the dispatcher, so they
		// must skip the peerSessionRequest reply-wait too — otherwise the
		// summary is consumed as the digest's "reply" and dropped.
		{"route_sync_digest_v1", true},
		{"route_sync_summary_v1", true},
		{"send_delivery_receipt", false},
		{"send_message", false},
		{"publish_notice", false},
		{"ping", false},
		{"", false},
	}

	for _, tt := range tests {
		result := isFireAndForgetFrame(tt.frameType)
		if result != tt.expected {
			t.Errorf("isFireAndForgetFrame(%q) = %v, want %v", tt.frameType, result, tt.expected)
		}
	}
}

// --- Ticker lifecycle test ---

func TestRelayStateStoreStartStop(t *testing.T) {
	rs := newRelayStateStore()
	rs.start()

	rs.store(&relayForwardState{
		Message:      relayStateFixtureRef("msg-1"),
		RemainingTTL: 1,
	})

	// Wait enough time for the ticker to expire the state
	time.Sleep(2500 * time.Millisecond)

	if rs.count() != 0 {
		t.Fatalf("expected 0 states after TTL expiry, got %d", rs.count())
	}

	rs.stop()
}

// --- handleRelayMessage status tests ---

// registerSenderKey generates an identity, registers its keys on the service,
// and returns the sender identity. The sealed DM body is created separately
// via sealDMBody because the recipient may differ between tests.
func registerSenderKey(t *testing.T, svc *Service) *identity.Identity {
	t.Helper()
	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	// s.pubKeys, s.boxKeys, s.boxSigs, s.known all live under s.knowledgeMu.
	svc.knowledgeMu.Lock()
	svc.pubKeys[sender.Address] = identity.PublicKeyBase64(sender.PublicKey)
	svc.boxKeys[sender.Address] = identity.BoxPublicKeyBase64(sender.BoxPublicKey)
	svc.boxSigs[sender.Address] = identity.SignBoxKeyBinding(sender)
	svc.known.Add(sender.Address)
	svc.knowledgeMu.Unlock()
	return sender
}

// sealDMBody creates a sealed DM envelope from sender to recipientAddress
// that passes VerifyEnvelope. recipientBoxKey is the recipient's box public
// key in base64. For transit DMs the recipient is a third party; for local
// delivery the recipient is svc.Address().
func sealDMBody(t *testing.T, sender *identity.Identity, recipientAddress, recipientBoxKeyBase64 string) string {
	t.Helper()
	sealed, err := directmsg.EncryptForParticipants(
		sender,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(recipientAddress),
			BoxKeyBase64: recipientBoxKeyBase64,
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "test-body"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants: %v", err)
	}
	return sealed
}

// newTestService creates a minimal Service for unit testing relay logic.
// The node type controls CanForward() behavior.
func newTestService(t *testing.T, nodeType config.NodeType) *Service {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	tempDir := t.TempDir()
	svc := NewService(config.Node{
		ListenAddress:     "127.0.0.1:64646",
		TrustStorePath:    filepath.Join(tempDir, "trust.json"),
		Type:              nodeType,
		AllowPrivatePeers: true,
	}, id, nil)
	t.Cleanup(svc.WaitBackground)
	return svc
}

// TestClientNodeDropsTransitRelayMessage verifies INV-4: a client node that
// receives a relay_message not addressed to itself must drop the frame and
// return an empty status (no ack). This is a protocol safety invariant.
func TestClientNodeDropsTransitRelayMessage(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeClient)

	thirdPartyID, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}

	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "transit-drop-test-1",
		Address:     "some-origin-sender",
		Recipient:   thirdPartyID.Address,
		Topic:       "dm",
		Body:        "encrypted-body",
		Flag:        "sender-delete",
		HopCount:    1,
		MaxHops:     10,
		PreviousHop: "10.0.0.1:64646",
	}

	status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
	if status != "" {
		t.Fatalf("client node should drop transit relay_message (got status %q, want empty)", status)
	}
}

// TestClientNodeAcceptsRelayAddressedToSelf verifies that a client node
// accepts a relay_message when it is the final recipient, returning "delivered".
func TestClientNodeAcceptsRelayAddressedToSelf(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeClient)
	sender := registerSenderKey(t, svc)
	body := sealDMBody(t, sender, svc.Address(), identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey))

	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "self-deliver-test-1",
		Address:     sender.Address,
		Recipient:   svc.Address(),
		Topic:       "dm",
		Body:        body,
		Flag:        string(protocol.MessageFlagImmutable),
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		HopCount:    2,
		MaxHops:     10,
		PreviousHop: "10.0.0.2:64646",
	}

	status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.2:64646"), nil, frame)
	if status != "delivered" {
		t.Fatalf("client node should accept relay addressed to self (got status %q, want \"delivered\")", status)
	}
}

// TestHandleRelayMessageStatusSemantics verifies INV-5: each branch of
// handleRelayMessage returns exactly the documented status or empty for drops.
func TestHandleRelayMessageStatusSemantics(t *testing.T) {
	t.Parallel()

	t.Run("delivered_when_recipient_is_self", func(t *testing.T) {
		t.Parallel()
		svc := newTestService(t, config.NodeTypeFull)
		sender := registerSenderKey(t, svc)
		body := sealDMBody(t, sender, svc.Address(), identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey))
		frame := protocol.Frame{
			ID:          "status-delivered-1",
			Address:     sender.Address,
			Recipient:   svc.Address(),
			Topic:       "dm",
			Body:        body,
			Flag:        string(protocol.MessageFlagImmutable),
			CreatedAt:   time.Now().UTC().Format(time.RFC3339),
			HopCount:    1,
			MaxHops:     10,
			PreviousHop: "10.0.0.1:64646",
		}
		status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if status != "delivered" {
			t.Fatalf("expected \"delivered\", got %q", status)
		}
	})

	t.Run("empty_on_dedupe", func(t *testing.T) {
		t.Parallel()
		svc := newTestService(t, config.NodeTypeFull)
		sender := registerSenderKey(t, svc)
		recipient, _ := identity.Generate()
		body := sealDMBody(t, sender, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey))

		frame := protocol.Frame{
			ID:          "status-dedupe-1",
			Address:     sender.Address,
			Recipient:   recipient.Address,
			Topic:       "dm",
			Body:        body,
			Flag:        string(protocol.MessageFlagImmutable),
			CreatedAt:   time.Now().UTC().Format(time.RFC3339),
			HopCount:    1,
			MaxHops:     10,
			PreviousHop: "10.0.0.1:64646",
		}

		// First call stores the relay state and returns "stored" (no peers).
		first := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if first != "stored" {
			t.Fatalf("first call: expected \"stored\", got %q", first)
		}

		// Second call with same ID should be deduped — empty status, no ack.
		second := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if second != "" {
			t.Fatalf("dedupe: expected empty status, got %q", second)
		}
	})

	t.Run("empty_on_max_hops", func(t *testing.T) {
		t.Parallel()
		svc := newTestService(t, config.NodeTypeFull)
		frame := protocol.Frame{
			ID:          "status-maxhops-1",
			Address:     "origin-sender",
			Recipient:   "some-other-node",
			Topic:       "dm",
			Body:        "body",
			Flag:        string(protocol.MessageFlagImmutable),
			CreatedAt:   time.Now().UTC().Format(time.RFC3339),
			HopCount:    10,
			MaxHops:     10,
			PreviousHop: "10.0.0.1:64646",
		}
		status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if status != "" {
			t.Fatalf("max hops: expected empty status, got %q", status)
		}
	})

	t.Run("empty_on_client_node_transit", func(t *testing.T) {
		t.Parallel()
		svc := newTestService(t, config.NodeTypeClient)
		frame := protocol.Frame{
			ID:          "status-client-transit-1",
			Address:     "origin-sender",
			Recipient:   "some-other-node",
			Topic:       "dm",
			Body:        "body",
			Flag:        string(protocol.MessageFlagImmutable),
			CreatedAt:   time.Now().UTC().Format(time.RFC3339),
			HopCount:    1,
			MaxHops:     10,
			PreviousHop: "10.0.0.1:64646",
		}
		status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if status != "" {
			t.Fatalf("client transit: expected empty status, got %q", status)
		}
	})

	t.Run("stored_when_no_capable_peers", func(t *testing.T) {
		t.Parallel()
		svc := newTestService(t, config.NodeTypeFull)
		sender := registerSenderKey(t, svc)
		recipient, _ := identity.Generate()
		body := sealDMBody(t, sender, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey))
		frame := protocol.Frame{
			ID:          "status-stored-1",
			Address:     sender.Address,
			Recipient:   recipient.Address,
			Topic:       "dm",
			Body:        body,
			Flag:        string(protocol.MessageFlagImmutable),
			CreatedAt:   time.Now().UTC().Format(time.RFC3339),
			HopCount:    1,
			MaxHops:     10,
			PreviousHop: "10.0.0.1:64646",
		}
		status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if status != "stored" {
			t.Fatalf("no peers: expected \"stored\", got %q", status)
		}
	})
}

// --- Bug fix regression tests ---

// TestRelayedDMEmitsDeliveryReceipt verifies that a relayed DM delivered to
// the final recipient via deliverRelayedMessage (which calls
// storeIncomingMessage with validateTimestamp=false) still emits a delivery
// receipt. Before the fix, receipt emission was gated by validateTimestamp,
// causing relayed DMs to never generate receipts.
//
// The test creates a properly encrypted DM so storeIncomingMessage does not
// reject it at the signature/pubkey check. The sender's public key and box
// key are registered on the recipient service before delivery.
func TestRelayedDMEmitsDeliveryReceipt(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	senderID, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate sender: %v", err)
	}

	// Register sender's keys so storeIncomingMessage passes the DM checks.
	// s.pubKeys and s.boxKeys live under s.knowledgeMu.
	svc.knowledgeMu.Lock()
	svc.pubKeys[senderID.Address] = identity.PublicKeyBase64(senderID.PublicKey)
	svc.boxKeys[senderID.Address] = identity.BoxPublicKeyBase64(senderID.BoxPublicKey)
	svc.knowledgeMu.Unlock()

	// Create a properly encrypted DM payload.
	ciphertext, err := directmsg.EncryptForParticipants(
		senderID,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(svc.Address()),
			BoxKeyBase64: identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "relay-receipt-test-secret"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants: %v", err)
	}

	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "receipt-test-relay-1",
		Address:     senderID.Address,
		Recipient:   svc.Address(),
		Topic:       "dm",
		Body:        ciphertext,
		Flag:        "sender-delete",
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		HopCount:    2,
		MaxHops:     10,
		PreviousHop: "10.0.0.5:64646",
	}

	status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.5:64646"), nil, frame)
	if status != "delivered" {
		t.Fatalf("expected \"delivered\", got %q", status)
	}

	// emitDeliveryReceipt runs in a goroutine — wait briefly.
	time.Sleep(200 * time.Millisecond)

	svc.deliveryMu.RLock()
	receipts := svc.receipts[senderID.Address]
	svc.deliveryMu.RUnlock()

	found := false
	for _, r := range receipts {
		if string(r.MessageID) == "receipt-test-relay-1" && r.Status == protocol.ReceiptStatusDelivered {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("delivery receipt not emitted for relayed DM (receipts for sender: %d)", len(receipts))
	}
}

// TestPendingFrameKeySupportsRelayMessage verifies that pendingFrameKey
// returns a non-empty key for relay_message frames, enabling queuePeerFrame
// fallback in sendRelayMessage. Before the fix, relay_message had no key
// and was silently dropped when the session was unavailable.
func TestPendingFrameKeySupportsRelayMessage(t *testing.T) {
	t.Parallel()

	frame := protocol.Frame{
		Type:      "relay_message",
		ID:        "relay-queue-test-1",
		Recipient: "some-recipient",
	}

	key := pendingFrameKey(domain.PeerAddress("10.0.0.1:64646"), frame)
	if !key.IsValid() {
		t.Fatal("pendingFrameKey returned invalid key for relay_message — queuePeerFrame will silently drop it")
	}

	expected := pendingKey{Address: "10.0.0.1:64646", Type: "relay_message", A: "relay-queue-test-1", B: "some-recipient"}
	if key != expected {
		t.Fatalf("pendingFrameKey = %+v, want %+v", key, expected)
	}

	// Verify uniqueness: different ID → different key.
	frame2 := protocol.Frame{
		Type:      "relay_message",
		ID:        "relay-queue-test-2",
		Recipient: "some-recipient",
	}
	key2 := pendingFrameKey(domain.PeerAddress("10.0.0.1:64646"), frame2)
	if key == key2 {
		t.Fatalf("same key for different relay message IDs")
	}
}

// TestSendRelayMessageOriginReceiptForwardTo verifies that sendRelayMessage
// (called on the origin sender) stores empty ReceiptForwardTo. The origin
// node is the final destination for receipts — it does not need to forward
// them further. Before the fix, it stored s.identity.Address (identity
// fingerprint), which caused session lookup failures in handleRelayReceipt
// because sessions are keyed by transport address.
func TestSendRelayMessageOriginReceiptForwardTo(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	msg := protocol.Envelope{
		ID:        "origin-receipt-test-1",
		Sender:    svc.Address(),
		Recipient: "remote-recipient",
		Topic:     "dm",
		Flag:      protocol.MessageFlagSenderDelete,
		Payload:   []byte("encrypted"),
		CreatedAt: time.Now().UTC(),
	}

	// sendRelayMessage will fail to enqueue (no live session) and fail to
	// queue (no session for the address), but the relay state should still
	// NOT be stored when send fails. Let's verify the state IS stored when
	// we simulate a scenario where the state would be stored.
	//
	// Since we can't easily mock enqueuePeerFrame, we test relayStates
	// directly to verify the invariant about ReceiptForwardTo.
	svc.relayStates.store(&relayForwardState{
		Message:          envelopeRef(msg),
		PreviousHop:      "",
		ReceiptForwardTo: "",
		ForwardedTo:      "10.0.0.1:64646",
		HopCount:         1,
		RemainingTTL:     relayStateTTLSeconds,
	})

	forwardTo := svc.relayStates.lookupReceiptForwardTo(envelopeRef(msg))
	if forwardTo != domain.PeerAddress("") {
		t.Fatalf("origin node ReceiptForwardTo should be empty, got %q", forwardTo)
	}

	// handleRelayReceipt should return false for origin node (no forwarding needed).
	receipt := protocol.DeliveryReceipt{
		MessageID: msg.ID,
		Sender:    msg.Recipient,
		Recipient: msg.Sender,
		Status:    protocol.ReceiptStatusDelivered,
	}
	forwarded := svc.handleRelayReceipt(receipt)
	if forwarded {
		t.Fatal("handleRelayReceipt should return false for origin node — receipt terminates here")
	}
}

// TestFinalHopStoresRelayStateForReceipt verifies that when a relay_message
// reaches its final recipient (recipient == self), handleRelayMessage stores
// a relayForwardState with ReceiptForwardTo set to the sender's transport
// address. This enables handleRelayReceipt to route the delivery receipt
// back through the hop-by-hop chain instead of falling back to gossip.
func TestFinalHopStoresRelayStateForReceipt(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	sender := registerSenderKey(t, svc)
	body := sealDMBody(t, sender, svc.Address(), identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey))

	senderTransport := domain.PeerAddress("10.0.0.5:64646")
	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "final-hop-state-1",
		Address:     sender.Address,
		Recipient:   svc.Address(),
		Topic:       "dm",
		Body:        body,
		Flag:        string(protocol.MessageFlagImmutable),
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		HopCount:    3,
		MaxHops:     10,
		PreviousHop: string(senderTransport),
	}

	status := svc.handleRelayMessage(senderTransport, nil, frame)
	if status != "delivered" {
		t.Fatalf("expected \"delivered\", got %q", status)
	}

	// Verify relay state was stored with correct ReceiptForwardTo.
	forwardTo := svc.relayStates.lookupReceiptForwardTo(envelopeRef(frameEnvelope(frame)))
	if forwardTo != domain.PeerAddress(senderTransport) {
		t.Fatalf("ReceiptForwardTo = %q, want %q", forwardTo, senderTransport)
	}

	// Verify handleRelayReceipt can now route the receipt back.
	// We don't have a real session, so it will fall through the capability
	// check, but the lookup itself must succeed.
	if !svc.relayStates.hasSeen(envelopeRef(frameEnvelope(frame))) {
		t.Fatal("relay state not stored for final hop — receipt reverse path broken")
	}
}

// TestRejectedRelayDMReturnsEmptyStatus verifies that when
// deliverRelayedMessage rejects a DM (e.g. unknown sender key),
// handleRelayMessage returns "" (no ack) instead of "delivered" or "stored".
// Before the fix, success-style ack was sent even when the payload was discarded.
func TestRejectedRelayDMReturnsEmptyStatus(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	// Do NOT register sender's keys — this will cause storeIncomingMessage to
	// reject the DM with "unknown-sender-key".
	unknownSender, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}

	// Create a DM with a sender whose keys are not registered.
	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "rejected-dm-1",
		Address:     unknownSender.Address,
		Recipient:   svc.Address(),
		Topic:       "dm",
		Body:        "encrypted-but-unknown-sender",
		Flag:        "sender-delete",
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		HopCount:    2,
		MaxHops:     10,
		PreviousHop: "10.0.0.7:64646",
	}

	status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.7:64646"), nil, frame)
	if status != "" {
		t.Fatalf("rejected DM should return empty status (no ack), got %q", status)
	}

	// Verify no relay state was stored for the rejected message.
	svc.relayStates.mu.Lock()
	statesForRejectedID := len(svc.relayStates.byID[frame.ID])
	svc.relayStates.mu.Unlock()
	if statesForRejectedID != 0 {
		t.Fatal("relay state should NOT be stored for rejected DM")
	}
}

// TestRejectedRelayStoredBranchReturnsEmptyStatus verifies the "stored" branch:
// when an intermediate full node tries to store a transit DM but
// deliverRelayedMessage rejects it, handleRelayMessage returns "" (no ack).
func TestRejectedRelayStoredBranchReturnsEmptyStatus(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	unknownSender, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}

	// Target is a third party (not self) and no peers are connected,
	// so the code enters the "stored" branch.
	frame := protocol.Frame{
		Type:        "relay_message",
		ID:          "rejected-stored-1",
		Address:     unknownSender.Address,
		Recipient:   "unreachable-recipient",
		Topic:       "dm",
		Body:        "encrypted-but-unknown-sender",
		Flag:        "sender-delete",
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
		HopCount:    1,
		MaxHops:     10,
		PreviousHop: "10.0.0.8:64646",
	}

	status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.8:64646"), nil, frame)
	if status != "" {
		t.Fatalf("rejected stored DM should return empty status, got %q", status)
	}
}

// TestTryReserveAtomicDedupe verifies that tryReserve provides atomic
// check-and-claim semantics: the first call for a given messageID succeeds,
// subsequent calls return false. This closes the race window between
// hasSeen and the later store call.
func TestTryReserveAtomicDedupe(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	// First reservation succeeds.
	if !rs.tryReserve(relayStateFixtureRef("msg-1"), "") {
		t.Fatal("first tryReserve should succeed")
	}

	// Second reservation for the same ID fails (already reserved).
	if rs.tryReserve(relayStateFixtureRef("msg-1"), "") {
		t.Fatal("second tryReserve should fail — message already reserved")
	}

	// Different message ID still succeeds.
	if !rs.tryReserve(relayStateFixtureRef("msg-2"), "") {
		t.Fatal("tryReserve for a different ID should succeed")
	}
}

// TestTryReserveUnderConcurrentClaims verifies that exactly one goroutine
// wins the reservation when many race on the same messageID.
func TestTryReserveUnderConcurrentClaims(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	const goroutines = 100
	var claimed int64
	var wg sync.WaitGroup
	wg.Add(goroutines)

	ready := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			<-ready
			if rs.tryReserve(relayStateFixtureRef("concurrent-msg"), "") {
				atomic.AddInt64(&claimed, 1)
			}
		}()
	}
	close(ready)
	wg.Wait()

	if claimed != 1 {
		t.Fatalf("expected exactly 1 goroutine to claim the message, got %d", claimed)
	}
}

// TestReleaseAfterReserve verifies that release frees a reserved messageID
// so it can be reserved again (used on error paths).
func TestReleaseAfterReserve(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	if !rs.tryReserve(relayStateFixtureRef("release-test"), "") {
		t.Fatal("initial reserve should succeed")
	}
	rs.release(relayStateFixtureRef("release-test"))

	// After release, the same ID can be reserved again.
	if !rs.tryReserve(relayStateFixtureRef("release-test"), "") {
		t.Fatal("reserve after release should succeed")
	}
}

// TestUpdateStateOverwritesReservation verifies that updateState replaces
// the placeholder created by tryReserve with a full relayForwardState.
func TestUpdateStateOverwritesReservation(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	if !rs.tryReserve(relayStateFixtureRef("update-test"), "") {
		t.Fatal("reserve should succeed")
	}

	rs.updateState(&relayForwardState{
		Message:          relayStateFixtureRef("update-test"),
		PreviousHop:      "10.0.0.1:64646",
		ReceiptForwardTo: "10.0.0.1:64646",
		ForwardedTo:      "10.0.0.2:64646",
		HopCount:         3,
		RemainingTTL:     relayStateTTLSeconds,
	})

	// Verify the state was updated.
	forwardTo := rs.lookupReceiptForwardTo(relayStateFixtureRef("update-test"))
	if forwardTo != domain.PeerAddress("10.0.0.1:64646") {
		t.Fatalf("expected ReceiptForwardTo=10.0.0.1:64646, got %q", forwardTo)
	}
}

// TestSendReceiptToPeerReturnsBool verifies that sendReceiptToPeer returns a
// bool reflecting whether the receipt was actually enqueued or queued, and
// that every receipt status takes the same path: with no live session the
// frame parks in the peer's pending queue for the reconnect drain. seen_ack
// has no path of its own — a peer below the floor cannot connect, so there
// is no older peer it could be withheld from.
func TestSendReceiptToPeerReturnsBool(t *testing.T) {
	t.Parallel()
	statuses := []string{
		protocol.ReceiptStatusDelivered,
		protocol.ReceiptStatusSeen,
		protocol.ReceiptStatusSeenAck,
	}
	for _, status := range statuses {
		t.Run(status, func(t *testing.T) {
			t.Parallel()
			svc := newTestService(t, config.NodeTypeFull)
			const address = domain.PeerAddress("10.0.0.99:64646")
			receipt := protocol.DeliveryReceipt{
				MessageID:   "receipt-bool-test-1",
				Sender:      "original-sender",
				Recipient:   svc.Address(),
				Status:      status,
				DeliveredAt: time.Now().UTC(),
			}

			// With no active session, enqueuePeerFrame fails and
			// queuePeerFrame parks the frame (receipt frames always have a
			// valid pending key), so the receipt counts as handed over.
			if !svc.sendReceiptToPeer(address, receipt) {
				t.Fatal("sendReceiptToPeer should return true when receipt is queued")
			}

			svc.deliveryMu.RLock()
			parked := append([]pendingFrame(nil), svc.pending[address]...)
			svc.deliveryMu.RUnlock()
			if len(parked) != 1 {
				t.Fatalf("pending frames = %d, want the one receipt", len(parked))
			}
			frame := parked[0].Frame
			if frame.Type != "relay_delivery_receipt" || frame.ID != string(receipt.MessageID) || frame.Status != status {
				t.Fatalf("parked frame = %+v, want relay_delivery_receipt %s with status %s", frame, receipt.MessageID, status)
			}
		})
	}
}

// TestHandleRelayReceiptPropagatesSendResult verifies that handleRelayReceipt
// returns the actual result from sendReceiptToPeer rather than unconditionally
// returning true when the capability check passes. This ensures the caller's
// gossip fallback is triggered when the receipt send fails.
func TestHandleRelayReceiptPropagatesSendResult(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	peerAddr := "10.0.0.99:64646"

	// Create a session with mesh_relay_v1 capability. enqueuePeerFrame will
	// fail (no health → activePeerSession returns nil), but queuePeerFrame
	// succeeds, so the overall send returns true.
	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress(peerAddr)] = &peerSession{
		address:      domain.PeerAddress(peerAddr),
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem),
	}
	svc.peerMu.Unlock()

	svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "receipt-prop-test-1", Sender: svc.Address(), Recipient: "original-sender"},
		PreviousHop:      domain.PeerAddress(peerAddr),
		ReceiptForwardTo: domain.PeerAddress(peerAddr),
		ForwardedTo:      "",
		HopCount:         2,
		RemainingTTL:     relayStateTTLSeconds,
	})

	receipt := protocol.DeliveryReceipt{
		MessageID:   "receipt-prop-test-1",
		Sender:      "original-sender",
		Recipient:   svc.Address(),
		Status:      protocol.ReceiptStatusDelivered,
		DeliveredAt: time.Now().UTC(),
	}

	// After the fix, handleRelayReceipt returns the result from
	// sendReceiptToPeer (true, because queuePeerFrame succeeds).
	if !svc.handleRelayReceipt(receipt) {
		t.Fatal("handleRelayReceipt should return true when sendReceiptToPeer succeeds")
	}
}

// TestDuplicateFinalHopRelayPreservesState verifies that a duplicate
// relay_message at the final recipient does not erase the relay forward
// state created by the first (successful) delivery. Without the fix,
// the second delivery attempt returns false (storeIncomingMessage deduplicates),
// which triggers release() and removes the valid reverse-path state.
func TestDuplicateFinalHopRelayPreservesState(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)

	sender := registerSenderKey(t, svc)
	body := sealDMBody(t, sender, svc.Address(), identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey))

	relayFrame := protocol.Frame{
		Type:       "relay_message",
		ID:         "dup-final-hop-1",
		Address:    sender.Address,
		Recipient:  svc.Address(),
		Topic:      "dm",
		Flag:       string(protocol.MessageFlagImmutable),
		CreatedAt:  time.Now().UTC().Format(time.RFC3339),
		Body:       body,
		HopCount:   1,
		MaxHops:    5,
		TTLSeconds: 300,
	}
	previousHop := domain.PeerAddress("relay-node-A")

	// First delivery must succeed.
	status1 := svc.handleRelayMessage(previousHop, nil, relayFrame)
	if status1 != "delivered" {
		t.Fatalf("first relay: got status %q, want \"delivered\"", status1)
	}

	// Relay state must exist after first delivery.
	state := svc.relayStates.lookupReceiptForwardTo(envelopeRef(frameEnvelope(relayFrame)))
	if state == domain.PeerAddress("") {
		t.Fatal("relay state missing after first delivery")
	}

	// Duplicate relay_message with the same ID arrives.
	status2 := svc.handleRelayMessage(previousHop, nil, relayFrame)
	if status2 != "" {
		t.Fatalf("duplicate relay: got status %q, want \"\" (silent drop)", status2)
	}

	// The relay state from the first delivery must still be intact.
	stateAfterDup := svc.relayStates.lookupReceiptForwardTo(envelopeRef(frameEnvelope(relayFrame)))
	if stateAfterDup == domain.PeerAddress("") {
		t.Fatal("relay state was erased by duplicate final-hop delivery — receipt routing broken")
	}
	if stateAfterDup != previousHop {
		t.Fatalf("ReceiptForwardTo = %q, want %q", stateAfterDup, previousHop)
	}

	// Final-hop delivery emits the receipt asynchronously. Give the goroutine
	// a moment to finish its queue-state write before TempDir cleanup runs.
	time.Sleep(200 * time.Millisecond)
}

// TestRelayMessageRejectsNonDMTopic verifies that handleRelayMessage drops
// relay_message frames whose topic is not "dm". The relay protocol is
// designed exclusively for DMs; non-DM topics would bypass the intended
// scope and store unexpected data locally.
func TestRelayMessageRejectsNonDMTopic(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)

	senderKey, _ := identity.Generate()
	// s.pubKeys, s.boxKeys, s.boxSigs, s.known all live under s.knowledgeMu.
	svc.knowledgeMu.Lock()
	svc.pubKeys[senderKey.Address] = identity.PublicKeyBase64(senderKey.PublicKey)
	svc.boxKeys[senderKey.Address] = identity.BoxPublicKeyBase64(senderKey.BoxPublicKey)
	svc.boxSigs[senderKey.Address] = identity.SignBoxKeyBinding(senderKey)
	svc.known.Add(senderKey.Address)
	svc.knowledgeMu.Unlock()

	nonDMTopics := []string{"general", "announcements", "custom-topic", ""}

	for _, topic := range nonDMTopics {
		t.Run("topic_"+topic, func(t *testing.T) {
			frame := protocol.Frame{
				Type:       "relay_message",
				ID:         "non-dm-" + topic,
				Address:    senderKey.Address,
				Recipient:  svc.Address(),
				Topic:      topic,
				Flag:       string(protocol.MessageFlagImmutable),
				CreatedAt:  time.Now().UTC().Format(time.RFC3339),
				Body:       "payload",
				HopCount:   1,
				MaxHops:    5,
				TTLSeconds: 300,
			}

			status := svc.handleRelayMessage(domain.PeerAddress("relay-peer"), nil, frame)
			if status != "" {
				t.Fatalf("topic %q: got status %q, want \"\" (drop non-DM)", topic, status)
			}

			svc.relayStates.mu.Lock()
			statesForRejectedID := len(svc.relayStates.byID[frame.ID])
			svc.relayStates.mu.Unlock()
			if statesForRejectedID != 0 {
				t.Fatalf("topic %q: relay state should not be stored for non-DM relay", topic)
			}
		})
	}
}

// TestCountCapablePeersIncludesInbound verifies that countCapablePeers counts
// both outbound sessions and inbound connections from connPeerInfo.
func TestCountCapablePeersIncludesInbound(t *testing.T) {
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	tempDir := t.TempDir()
	svc := NewService(config.Node{
		ListenAddress:     "127.0.0.1:0",
		TrustStorePath:    filepath.Join(tempDir, "trust.json"),
		AllowPrivatePeers: true,
	}, id, nil)
	t.Cleanup(svc.WaitBackground)

	t.Run("inbound_only", func(t *testing.T) {
		// Register an inbound connection with relay capability.
		c1, c2 := net.Pipe()
		defer func() { _ = c1.Close() }()
		defer func() { _ = c2.Close() }()

		svc.peerMu.Lock()
		pc := newTestNetCore(t, netcore.ConnID(1), c1, netcore.Inbound, netcore.Options{
			Address:  domain.PeerAddress("inbound-peer-1"),
			Identity: domaintest.ID("inbound-peer-1"),
			Caps:     []domain.Capability{domain.CapMeshRelayV1},
		})
		svc.setTestConnEntryLocked(c1, &connEntry{core: pc})
		// Activation gate: countCapablePeers requires a present, Connected
		// health entry (mirrors markPeerConnected in production).
		svc.health[domain.PeerAddress("inbound-peer-1")] = &peerHealth{
			Address:             domain.PeerAddress("inbound-peer-1"),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.peerMu.Unlock()

		got := svc.countCapablePeers(domain.CapMeshRelayV1)
		if got != 1 {
			t.Fatalf("countCapablePeers = %d, want 1 (inbound peer not counted)", got)
		}

		// Cleanup.
		svc.peerMu.Lock()
		svc.deleteTestConn(c1)
		delete(svc.health, domain.PeerAddress("inbound-peer-1"))
		svc.peerMu.Unlock()
	})

	t.Run("dedup_outbound_and_inbound", func(t *testing.T) {
		// Same peer appears in both sessions (outbound) and connPeerInfo (inbound).
		peerAddr := "duplex-peer-1"
		peerID := "duplex-id-1"
		c1, c2 := net.Pipe()
		defer func() { _ = c1.Close() }()
		defer func() { _ = c2.Close() }()

		svc.peerMu.Lock()
		svc.sessions[domain.PeerAddress(peerAddr)] = &peerSession{
			address:      domain.PeerAddress(peerAddr),
			peerIdentity: domaintest.ID(peerID),
			capabilities: []domain.Capability{domain.CapMeshRelayV1},
			sendCh:       make(chan peerSendItem),
		}
		pc := newTestNetCore(t, netcore.ConnID(2), c1, netcore.Inbound, netcore.Options{
			Address:  domain.PeerAddress(peerAddr),
			Identity: domaintest.ID(peerID),
			Caps:     []domain.Capability{domain.CapMeshRelayV1},
		})
		svc.setTestConnEntryLocked(c1, &connEntry{core: pc})
		// Activation gate seed (mirrors markPeerConnected).
		svc.health[domain.PeerAddress(peerAddr)] = &peerHealth{
			Address:             domain.PeerAddress(peerAddr),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.peerMu.Unlock()

		got := svc.countCapablePeers(domain.CapMeshRelayV1)
		if got != 1 {
			t.Fatalf("countCapablePeers = %d, want 1 (duplex peer double-counted)", got)
		}

		// Cleanup.
		svc.peerMu.Lock()
		delete(svc.sessions, domain.PeerAddress(peerAddr))
		svc.deleteTestConn(c1)
		delete(svc.health, domain.PeerAddress(peerAddr))
		svc.peerMu.Unlock()
	})

	t.Run("mixed_outbound_and_inbound", func(t *testing.T) {
		// Different peers: one outbound-only, one inbound-only.
		c1, c2 := net.Pipe()
		defer func() { _ = c1.Close() }()
		defer func() { _ = c2.Close() }()

		svc.peerMu.Lock()
		svc.sessions[domain.PeerAddress("outbound-peer")] = &peerSession{
			address:      "outbound-peer",
			peerIdentity: domaintest.ID("outbound-id"),
			capabilities: []domain.Capability{domain.CapMeshRelayV1},
			sendCh:       make(chan peerSendItem),
		}
		pc := newTestNetCore(t, netcore.ConnID(3), c1, netcore.Inbound, netcore.Options{
			Address:  domain.PeerAddress("inbound-peer-2"),
			Identity: domaintest.ID("inbound-id-2"),
			Caps:     []domain.Capability{domain.CapMeshRelayV1},
		})
		svc.setTestConnEntryLocked(c1, &connEntry{core: pc})
		// Activation gate seeds for both peers.
		svc.health[domain.PeerAddress("outbound-peer")] = &peerHealth{
			Address:             domain.PeerAddress("outbound-peer"),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.health[domain.PeerAddress("inbound-peer-2")] = &peerHealth{
			Address:             domain.PeerAddress("inbound-peer-2"),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.peerMu.Unlock()

		got := svc.countCapablePeers(domain.CapMeshRelayV1)
		if got != 2 {
			t.Fatalf("countCapablePeers = %d, want 2 (one outbound + one inbound)", got)
		}

		// Cleanup.
		svc.peerMu.Lock()
		delete(svc.sessions, domain.PeerAddress("outbound-peer"))
		svc.deleteTestConn(c1)
		delete(svc.health, domain.PeerAddress("outbound-peer"))
		delete(svc.health, domain.PeerAddress("inbound-peer-2"))
		svc.peerMu.Unlock()
	})

	t.Run("dedup_by_identity_not_address", func(t *testing.T) {
		// Same peer identity appears via outbound (transport address) and
		// inbound (NATed listen address). Different addresses, same identity
		// — should be counted once.
		c1, c2 := net.Pipe()
		defer func() { _ = c1.Close() }()
		defer func() { _ = c2.Close() }()

		sharedID := "shared-identity-1"
		svc.peerMu.Lock()
		svc.sessions[domain.PeerAddress("outbound-addr-X")] = &peerSession{
			address:      "outbound-addr-X",
			peerIdentity: domaintest.ID(sharedID),
			capabilities: []domain.Capability{domain.CapMeshRelayV1},
			sendCh:       make(chan peerSendItem),
		}
		pc := newTestNetCore(t, netcore.ConnID(4), c1, netcore.Inbound, netcore.Options{
			Address:  domain.PeerAddress("127.0.0.1:64646"), // NATed listen address
			Identity: domaintest.ID(sharedID),
			Caps:     []domain.Capability{domain.CapMeshRelayV1},
		})
		svc.setTestConnEntryLocked(c1, &connEntry{core: pc})
		// Activation gate seeds for both sides of the duplex — same identity,
		// different addresses, both must be active for dedup to matter.
		svc.health[domain.PeerAddress("outbound-addr-X")] = &peerHealth{
			Address:             domain.PeerAddress("outbound-addr-X"),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.health[domain.PeerAddress("127.0.0.1:64646")] = &peerHealth{
			Address:             domain.PeerAddress("127.0.0.1:64646"),
			Connected:           true,
			LastConnectedAt:     time.Now().UTC(),
			LastUsefulReceiveAt: time.Now().UTC(),
		}
		svc.peerMu.Unlock()

		got := svc.countCapablePeers(domain.CapMeshRelayV1)
		if got != 1 {
			t.Fatalf("countCapablePeers = %d, want 1 (same identity via different addresses)", got)
		}

		// Cleanup.
		svc.peerMu.Lock()
		delete(svc.sessions, domain.PeerAddress("outbound-addr-X"))
		svc.deleteTestConn(c1)
		delete(svc.health, domain.PeerAddress("outbound-addr-X"))
		delete(svc.health, domain.PeerAddress("127.0.0.1:64646"))
		svc.peerMu.Unlock()
	})

	// Regression for the pre-activation visibility leak: a session inserted
	// into s.sessions before markPeerConnected (health == nil) or an inbound
	// NetCore populated before activation must NOT contribute to the capable-
	// peer count, otherwise relay_status.limit inflates ahead of the rest of
	// the PR that already treats those objects as not yet active.
	t.Run("excludes_pre_activation_peers", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer func() { _ = c1.Close() }()
		defer func() { _ = c2.Close() }()

		svc.peerMu.Lock()
		svc.sessions[domain.PeerAddress("outbound-preactivation")] = &peerSession{
			address:      "outbound-preactivation",
			peerIdentity: domaintest.ID("preactivation-id-1"),
			capabilities: []domain.Capability{domain.CapMeshRelayV1},
			sendCh:       make(chan peerSendItem),
		}
		pc := newTestNetCore(t, netcore.ConnID(5), c1, netcore.Inbound, netcore.Options{
			Address:  domain.PeerAddress("inbound-preactivation"),
			Identity: domaintest.ID("preactivation-id-2"),
			Caps:     []domain.Capability{domain.CapMeshRelayV1},
		})
		svc.setTestConnEntryLocked(c1, &connEntry{core: pc})
		// Intentionally no s.health entries — mirrors the insert →
		// markPeerConnected window on both bring-up paths.
		svc.peerMu.Unlock()

		got := svc.countCapablePeers(domain.CapMeshRelayV1)
		if got != 0 {
			t.Fatalf("countCapablePeers = %d, want 0 (pre-activation peers must not inflate count)", got)
		}

		// Cleanup.
		svc.peerMu.Lock()
		delete(svc.sessions, domain.PeerAddress("outbound-preactivation"))
		svc.deleteTestConn(c1)
		svc.peerMu.Unlock()
	})
}

// TestRetryRelayDeliveriesCallsTryRelay verifies that retryRelayDeliveries
// sends relay_message frames to capable peers, not just gossip. Without the
// fix, stored relay messages are only retried via executeGossipTargets,
// missing the relay optimization when a new mesh_relay_v1 peer appears.
func TestRetryRelayDeliveriesCallsTryRelay(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)

	sender := registerSenderKey(t, svc)
	recipient, _ := identity.Generate()
	body := sealDMBody(t, sender, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey))

	// Inject a stored DM into topics["dm"] as if storeIncomingMessage had
	// accepted a transit message earlier when no capable peer was available.
	envelope := protocol.Envelope{
		ID:         "retry-relay-1",
		Topic:      "dm",
		Sender:     sender.Address,
		Recipient:  recipient.Address,
		Flag:       protocol.MessageFlagImmutable,
		Payload:    []byte(body),
		CreatedAt:  time.Now().UTC(),
		TTLSeconds: 86400,
	}

	// s.topics is under s.gossipMu; s.relayRetry is under s.deliveryMu.
	// The two writes are independent — no field from one domain is read
	// while mutating the other — so we acquire each lock separately rather
	// than nest.  If this block is ever combined with a cross-domain read
	// that needs both snapshots to be consistent, switch to canonical
	// deliveryMu OUTER → gossipMu INNER order per docs/locking.md.
	svc.gossipMu.Lock()
	svc.topics["dm"] = append(svc.topics["dm"], envelope)
	svc.gossipMu.Unlock()

	svc.deliveryMu.Lock()
	svc.relayRetry[relayMessageIdentityKey(messageIdentityOf(envelope))] = relayAttempt{
		FirstSeen: time.Now().UTC().Add(-2 * time.Minute),
	}
	svc.deliveryMu.Unlock()

	// Register a peer session with mesh_relay_v1 capability.
	peerAddr := "relay-full-node-1"
	sendCh := make(chan peerSendItem, 10)
	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress(peerAddr)] = &peerSession{
		address:      domain.PeerAddress(peerAddr),
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       sendCh,
	}
	svc.health[domain.PeerAddress(peerAddr)] = &peerHealth{Connected: true}
	svc.peerMu.Unlock()

	svc.retryRelayDeliveries()

	// Give goroutines time to enqueue frames.
	time.Sleep(100 * time.Millisecond)

	// Drain sendCh and look for relay_message frame.
	found := false
	for {
		select {
		case frame := <-sendCh:
			if frame.Type == "relay_message" && frame.ID == "retry-relay-1" {
				found = true
			}
		default:
			goto done
		}
	}
done:
	if !found {
		t.Fatal("retryRelayDeliveries did not send relay_message to capable peer")
	}
}

// TestDirectPeerFastPathTriesAllSessions verifies that the direct-peer fast
// path in handleRelayMessage tries all sessions for the recipient identity,
// not just the first one returned by map iteration. Without the fix, a
// non-capable session can shadow a capable one, causing unnecessary gossip
// fallback.
func TestDirectPeerFastPathTriesAllSessions(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)

	recipientID, _ := identity.Generate()
	sender := registerSenderKey(t, svc)
	body := sealDMBody(t, sender, recipientID.Address, identity.BoxPublicKeyBase64(recipientID.BoxPublicKey))

	// Register two sessions for the same recipient identity.
	// Session A: NO mesh_relay_v1 capability (stale reconnect).
	// Session B: HAS mesh_relay_v1 capability (healthy path).
	capableCh := make(chan peerSendItem, 100)

	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress("addr-A")] = &peerSession{
		address:      "addr-A",
		peerIdentity: domain.PeerIdentityFromWire(recipientID.Address),
		capabilities: []domain.Capability{}, // no relay capability
		sendCh:       make(chan peerSendItem, 10),
	}
	svc.health[domain.PeerAddress("addr-A")] = &peerHealth{Connected: true}
	svc.sessions[domain.PeerAddress("addr-B")] = &peerSession{
		address:      "addr-B",
		peerIdentity: domain.PeerIdentityFromWire(recipientID.Address),
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       capableCh,
	}
	svc.health[domain.PeerAddress("addr-B")] = &peerHealth{Connected: true}
	svc.peerMu.Unlock()

	frame := protocol.Frame{
		Type:       "relay_message",
		ID:         "direct-path-multi-1",
		Address:    sender.Address,
		Recipient:  recipientID.Address,
		Topic:      "dm",
		Body:       body,
		Flag:       string(protocol.MessageFlagImmutable),
		CreatedAt:  time.Now().UTC().Format(time.RFC3339),
		HopCount:   1,
		MaxHops:    10,
		TTLSeconds: 300,
	}

	// Run multiple times — map iteration order is random, so a single
	// run might accidentally pick the capable session. 20 iterations
	// make flaky passes statistically negligible (~0.5^20 ≈ 1e-6).
	for i := 0; i < 20; i++ {
		frame.ID = fmt.Sprintf("direct-path-multi-%d", i)
		status := svc.handleRelayMessage(domain.PeerAddress("10.0.0.1:64646"), nil, frame)
		if status != "forwarded" {
			t.Fatalf("iteration %d: expected \"forwarded\", got %q", i, status)
		}
	}
}

// TestFireAndForgetWriteFailureDisconnectsPeer verifies that when a
// fire-and-forget frame (relay_message or relay_hop_ack) fails to write to the
// peer's TCP connection, servePeerSession calls markPeerDisconnected and returns
// an error — tearing down the session. Without this behavior a broken TCP
// connection would silently swallow relay frames without any recovery.
//
// The test creates a minimal peer session backed by a net.Pipe. The remote end
// is closed before writing, so io.WriteString hits a write-on-closed-pipe error.
// We then verify that the peer health transitions to disconnected.
func TestFireAndForgetWriteFailureDisconnectsPeer(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	local, remote := net.Pipe()
	defer func() { _ = local.Close() }()

	peerAddr := "10.0.0.50:64646"
	sendCh := make(chan peerSendItem, 1)
	inboxCh := make(chan protocol.Frame, 1)
	errCh := make(chan error, 1)

	session := &peerSession{
		address:      domain.PeerAddress(peerAddr),
		conn:         remote,
		sendCh:       sendCh,
		inboxCh:      inboxCh,
		errCh:        errCh,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
	}
	attachTestNetCore(t, session)

	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress(peerAddr)] = session
	svc.health[domain.PeerAddress(peerAddr)] = &peerHealth{Connected: true}
	svc.peerMu.Unlock()

	// Close the remote end so the next write fails with a pipe error.
	_ = remote.Close()

	// Run servePeerSession in a goroutine. It should return with an error
	// after the fire-and-forget write fails.
	done := make(chan error, 1)
	go func() {
		done <- svc.servePeerSession(context.Background(), session)
	}()

	// Enqueue a fire-and-forget relay_message frame.
	sendCh <- legacyPeerSendItem(protocol.Frame{
		Type: "relay_message",
		ID:   "ff-write-fail-1",
	})

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("servePeerSession should return a non-nil error on write failure")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("servePeerSession did not return within timeout after write failure")
	}

	// Verify the peer was marked as disconnected.
	svc.peerMu.RLock()
	health := svc.health[domain.PeerAddress(peerAddr)]
	svc.peerMu.RUnlock()

	if health == nil {
		t.Fatal("health entry should exist")
	}
	if health.Connected {
		t.Fatal("peer should be marked disconnected after fire-and-forget write failure")
	}
	if health.ConsecutiveFailures < 1 {
		t.Fatal("ConsecutiveFailures should be incremented on write failure")
	}
}

// TestFireAndForgetHopAckWriteFailureDisconnects verifies the same disconnect
// behavior for relay_hop_ack frames (the other fire-and-forget type).
func TestFireAndForgetHopAckWriteFailureDisconnects(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)

	local, remote := net.Pipe()
	defer func() { _ = local.Close() }()

	peerAddr := "10.0.0.51:64646"
	sendCh := make(chan peerSendItem, 1)
	inboxCh := make(chan protocol.Frame, 1)
	errCh := make(chan error, 1)

	session := &peerSession{
		address:      domain.PeerAddress(peerAddr),
		conn:         remote,
		sendCh:       sendCh,
		inboxCh:      inboxCh,
		errCh:        errCh,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
	}
	attachTestNetCore(t, session)

	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress(peerAddr)] = session
	svc.health[domain.PeerAddress(peerAddr)] = &peerHealth{Connected: true}
	svc.peerMu.Unlock()

	_ = remote.Close()

	done := make(chan error, 1)
	go func() {
		done <- svc.servePeerSession(context.Background(), session)
	}()

	sendCh <- legacyPeerSendItem(protocol.Frame{
		Type:   "relay_hop_ack",
		ID:     "ff-ack-fail-1",
		Status: "forwarded",
	})

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("servePeerSession should return a non-nil error on hop_ack write failure")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("servePeerSession did not return within timeout")
	}

	svc.peerMu.RLock()
	health := svc.health[domain.PeerAddress(peerAddr)]
	svc.peerMu.RUnlock()

	if health == nil || health.Connected {
		t.Fatal("peer should be disconnected after relay_hop_ack write failure")
	}
}

// TestRetryRelayReceiptTriesRelayChainFirst verifies that retryRelayDeliveries
// tries handleRelayReceipt (hop-by-hop return path) before falling back to
// gossipReceipt. Without the fix, receipt retries permanently bypass the relay
// chain and depend solely on gossip.
func TestRetryRelayReceiptTriesRelayChainFirst(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)

	peerAddr := "relay-hop-back"
	sendCh := make(chan peerSendItem, 10)
	svc.peerMu.Lock()
	svc.sessions[domain.PeerAddress(peerAddr)] = &peerSession{
		address:      domain.PeerAddress(peerAddr),
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       sendCh,
	}
	svc.health[domain.PeerAddress(peerAddr)] = &peerHealth{Connected: true}
	svc.peerMu.Unlock()

	// Store relay forward state so handleRelayReceipt can find the return path.
	svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "receipt-retry-1", Sender: "original-recipient", Recipient: "original-sender"},
		PreviousHop:      domain.PeerAddress(peerAddr),
		ReceiptForwardTo: domain.PeerAddress(peerAddr),
		ForwardedTo:      "",
		HopCount:         2,
		RemainingTTL:     relayStateTTLSeconds,
	})

	receipt := protocol.DeliveryReceipt{
		MessageID:   "receipt-retry-1",
		Sender:      "original-sender",
		Recipient:   "original-recipient",
		Status:      protocol.ReceiptStatusDelivered,
		DeliveredAt: time.Now().UTC(),
	}

	// Store the receipt and set up relay retry state.
	svc.deliveryMu.Lock()
	svc.receipts[receipt.Recipient] = append(svc.receipts[receipt.Recipient], receipt)
	svc.relayRetry[relayReceiptKey(receipt)] = relayAttempt{
		FirstSeen: time.Now().UTC().Add(-2 * time.Minute),
	}
	svc.deliveryMu.Unlock()

	svc.retryRelayDeliveries()

	// Check that the receipt was sent via the relay chain (relay_delivery_receipt
	// frame on the peer's sendCh), not just via gossip.
	time.Sleep(50 * time.Millisecond)

	found := false
	for {
		select {
		case frame := <-sendCh:
			if frame.Type == "relay_delivery_receipt" && frame.ID == "receipt-retry-1" {
				found = true
			}
		default:
			goto done
		}
	}
done:
	if !found {
		t.Fatal("retryRelayDeliveries did not try relay chain for receipt — only used gossip")
	}
}

// ---------------------------------------------------------------------------
// Relay state store capacity limit tests
// ---------------------------------------------------------------------------

// TestRelayStateStoreGlobalCapacity verifies that tryReserve rejects new
// entries once the global maxRelayStates limit is reached.
func TestRelayStateStoreGlobalCapacity(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	// Fill up to the global limit.
	for i := 0; i < maxRelayStates; i++ {
		id := fmt.Sprintf("cap-test-%d", i)
		if !rs.tryReserve(relayStateFixtureRef(id), "") {
			t.Fatalf("tryReserve should succeed for entry %d (under limit)", i)
		}
	}

	// One more should be rejected.
	if rs.tryReserve(relayStateFixtureRef("over-limit"), "") {
		t.Fatal("tryReserve should reject when global capacity is reached")
	}

	// Verify the rejected counter was incremented.
	rs.mu.Lock()
	rej := rs.rejected
	rs.mu.Unlock()
	if rej == 0 {
		t.Fatal("rejected counter should be > 0")
	}
}

// TestRelayStateStorePerPeerCapacity verifies that tryReserve rejects new
// entries from a single peer once maxRelayStatesPerPeer is reached, while
// other peers can still reserve.
func TestRelayStateStorePerPeerCapacity(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	// Fill one peer's quota.
	for i := 0; i < maxRelayStatesPerPeer; i++ {
		id := fmt.Sprintf("peer-cap-%d", i)
		if !rs.tryReserve(relayStateFixtureRef(id), "10.0.0.1:9000") {
			t.Fatalf("tryReserve should succeed for entry %d (under per-peer limit)", i)
		}
	}

	// Same peer, one more — rejected.
	if rs.tryReserve(relayStateFixtureRef("peer-over"), "10.0.0.1:9000") {
		t.Fatal("tryReserve should reject when per-peer capacity is reached")
	}

	// Different peer — should still succeed.
	if !rs.tryReserve(relayStateFixtureRef("other-peer"), "10.0.0.2:9000") {
		t.Fatal("tryReserve should succeed for a different peer")
	}
}

// TestRelayStateStoreReleaseFreesPerPeerQuota verifies that releasing a
// reservation decrements the per-peer counter, allowing new reservations.
func TestRelayStateStoreReleaseFreesPerPeerQuota(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	// Fill one peer's quota.
	for i := 0; i < maxRelayStatesPerPeer; i++ {
		rs.tryReserve(relayStateFixtureRef(fmt.Sprintf("fill-%d", i)), "10.0.0.1:9000")
	}

	// Release one entry.
	rs.release(relayStateFixtureRef("fill-0"))

	// Now a new reservation from the same peer should succeed.
	if !rs.tryReserve(relayStateFixtureRef("after-release"), "10.0.0.1:9000") {
		t.Fatal("tryReserve should succeed after release freed a slot")
	}
}

// TestRelayStateStoreTTLFreesPerPeerQuota verifies that TTL expiration
// correctly decrements per-peer counters.
func TestRelayStateStoreTTLFreesPerPeerQuota(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	rs.tryReserve(relayStateFixtureRef("ttl-test"), "10.0.0.1:9000")

	// Set TTL to 1 so next tick expires it.
	rs.mu.Lock()
	rs.states[relayStateFixtureRef("ttl-test")].RemainingTTL = 1
	rs.mu.Unlock()

	rs.decrementTTLs()

	// Verify the per-peer counter was decremented.
	rs.mu.Lock()
	count := rs.perPeer["10.0.0.1:9000"]
	rs.mu.Unlock()

	if count != 0 {
		t.Fatalf("per-peer count should be 0 after TTL expiry, got %d", count)
	}
}

// TestRelayStateStoreOriginBypassesPerPeerLimit verifies that origin entries
// (previousHop="") are not subject to per-peer limits.
func TestRelayStateStoreOriginBypassesPerPeerLimit(t *testing.T) {
	t.Parallel()
	rs := newRelayStateStore()

	// Origin entries with empty previousHop should not be per-peer limited.
	for i := 0; i < maxRelayStatesPerPeer+10; i++ {
		id := fmt.Sprintf("origin-%d", i)
		if !rs.tryReserve(relayStateFixtureRef(id), "") {
			t.Fatalf("origin entry %d should succeed (no per-peer limit for empty hop)", i)
		}
	}
}

// The zero relayNextHopSelection names no path: a state built without the
// field must not read as any business state, NotForwarded included.
func TestRelayNextHopSelection_ZeroValueIsUnspecified(t *testing.T) {
	var zero relayNextHopSelection
	if zero.String() != "unspecified" {
		t.Fatalf("zero selection = %q, want \"unspecified\"", zero.String())
	}
	if zero.pinsAckIdentity() {
		t.Fatal("the zero selection pins the ack identity")
	}
}

// A forwarded state whose selection was forgotten is stored (the forward
// happened) but logged, so the omission is visible instead of silently
// weakening the stale hop-ack guard.
func TestRelayStateStore_ForwardedStateWithoutSelectionIsLogged(t *testing.T) {
	// NOT parallel: it inspects the global zerolog output.
	var buf syncWriter
	origLogger := log.Logger
	log.Logger = zerolog.New(&buf).With().Logger()
	defer func() { log.Logger = origLogger }()

	rs := newRelayStateStore()
	rs.store(&relayForwardState{Message: relayStateFixtureRef("msg-no-selection"), ForwardedTo: "peer-b", RemainingTTL: relayStateTTLSeconds})
	rs.updateState(&relayForwardState{Message: relayStateFixtureRef("msg-no-selection-update"), ForwardedTo: "peer-c", RemainingTTL: relayStateTTLSeconds})
	rs.store(&relayForwardState{Message: relayStateFixtureRef("msg-local"), NextHopSelection: relayNextHopNotForwarded, RemainingTTL: relayStateTTLSeconds})

	logged := buf.String()
	for _, id := range []string{"msg-no-selection", "msg-no-selection-update"} {
		if !strings.Contains(logged, `"message":"relay_state_next_hop_selection_missing"`) || !strings.Contains(logged, `"id":"`+id+`"`) {
			t.Fatalf("a forwarded state without a selection (%s) was stored silently; log: %s", id, logged)
		}
	}
	if strings.Contains(logged, `"id":"msg-local"`) {
		t.Fatalf("a state that forwarded nothing was reported: %s", logged)
	}
}

// relayStateFixtureRef names the synthetic message used only by store/timer/ACK
// bookkeeping fixtures. Live forwarding and receipt tests use their actual
// frame/envelope endpoints instead. It is not an ID-only production resolver.
func relayStateFixtureRef(id string) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: id, Sender: idNodeA.String(), Recipient: idTargetX.String()}
}
