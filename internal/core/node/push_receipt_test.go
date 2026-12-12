package node

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
)

// drainPipe creates a net.Pipe and starts a goroutine that drains reads on
// the remote end so that writes to the returned conn never block.  The
// remote end is closed automatically when the test finishes.
func drainPipe(t *testing.T) net.Conn {
	t.Helper()
	conn, remote := net.Pipe()
	t.Cleanup(func() {
		_ = conn.Close()
		_ = remote.Close()
	})
	go func() { _, _ = io.Copy(io.Discard, remote) }()
	return conn
}

// initMaps initialises the Service maps that tests constructing a bare
// &Service{} (bypassing NewService) rely on. Kept in sync with the
// production NewService defaults for the fields it covers.
func (s *Service) initMaps() {
	// Match the production NewService default: keep runCtx non-nil so that
	// code paths deriving ctx from s.runCtx (sender-key recovery etc.)
	// do not panic in tests that construct &Service{} directly.
	if s.runCtx == nil {
		s.runCtx = context.Background()
	}
	s.topics = make(map[string][]protocol.Envelope)
	s.seen = newRotatingBloomDedup(bloomDedupBits, bloomDedupHashes, bloomDedupRotation, nil)
	s.seenReceipts = newRotatingHashDedup(receiptDedupRotation, maxReceiptDedupEntries, nil)
	s.known = newBoundedKnownIdentities(maxKnownIdentities)
	s.sessions = make(map[domain.PeerAddress]*peerSession)
	s.subs = make(map[string]map[string]*subscriber)
	s.receipts = make(map[string][]protocol.DeliveryReceipt)
	s.conns = make(map[netcore.ConnID]*connEntry)
	s.connIDByNetConn = make(map[net.Conn]netcore.ConnID)
	s.pending = make(map[domain.PeerAddress][]pendingFrame)
	s.pendingKeys = make(map[pendingKey]struct{})
	s.relayRetry = make(map[string]relayAttempt)
	s.outbound = make(map[messageIdentity]outboundDelivery)
	s.awaitingDelivered = make(map[messageIdentity]*deliveryRetryEntry)
	s.sentDMIDs = newBoundedKnownIdentities(maxSentDMIDs)
	s.awaitingSeenAck = make(map[messageIdentity]*seenAckRetryEntry)
	s.upstream = make(map[domain.PeerAddress]struct{})
	s.health = make(map[domain.PeerAddress]*peerHealth)
	s.peerTypes = make(map[domain.PeerAddress]domain.NodeType)
	s.peerIDs = make(addressIdentities)
	s.peerVersions = make(map[domain.PeerAddress]string)
	s.peerBuilds = make(map[domain.PeerAddress]int)
	s.pubKeys = make(map[string]string)
	s.boxKeys = make(map[string]string)
	s.boxSigs = make(map[string]string)
	s.bans = make(map[string]banEntry)
	s.events = make(map[chan protocol.LocalChangeEvent]struct{})
	s.inboundHealthRefs = make(map[domain.PeerAddress]int)
	s.dialOrigin = make(map[domain.PeerAddress]domain.PeerAddress)
	s.persistedMeta = make(map[domain.PeerAddress]*peerEntry)
	s.observedAddrs = make(map[domain.PeerIdentity]string)
	s.reachableGroups = make(map[domain.NetGroup]struct{})
	s.relayStates = newRelayStateStore()
}

// TestHandleInboundPushMessageNilItem verifies that handleInboundPushMessage
// silently returns when frame.Item is nil.
func TestHandleInboundPushMessageNilItem(t *testing.T) {
	svc := &Service{}
	svc.initMaps()

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	// Must not panic.
	svc.handleInboundPushMessage(mustConnIDForTest(svc, conn), protocol.Frame{
		Type: "push_message",
		Item: nil,
	})
}

// TestHandleInboundPushDeliveryReceiptNilReceipt verifies that
// handleInboundPushDeliveryReceipt silently returns when frame.Receipt is nil.
func TestHandleInboundPushDeliveryReceiptNilReceipt(t *testing.T) {
	svc := &Service{}
	svc.initMaps()

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	// Must not panic.
	svc.handleInboundPushDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:    "push_delivery_receipt",
		Receipt: nil,
	})
}

// TestPushDeliveryReceiptRejectsUnrelatedRecipient verifies that
// handleInboundPushDeliveryReceipt drops a receipt whose Recipient does
// not match the local identity and has no active subscriber. This prevents
// an authenticated peer from spoofing delivery state for foreign conversations.
func TestPushDeliveryReceiptRejectsUnrelatedRecipient(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "local-identity-aaa"}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	receiptFrame := protocol.ReceiptFrame{
		MessageID:   "msg-1",
		Sender:      "foreign-sender",
		Recipient:   "foreign-recipient",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	svc.handleInboundPushDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:    "push_delivery_receipt",
		Receipt: &receiptFrame,
	})

	svc.deliveryMu.RLock()
	count := len(svc.receipts["foreign-recipient"])
	svc.deliveryMu.RUnlock()
	if count != 0 {
		t.Fatalf("receipt with unrelated Recipient should not be stored, got %d", count)
	}
}

func signedDeliveredForLocalMessage(t *testing.T, svc *Service, messageID protocol.MessageID) protocol.DeliveryReceipt {
	t.Helper()
	author, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate receipt author: %v", err)
	}
	ref := deliveryMessageRef(svc.ownMessageIdentity(messageID, author.Address))
	svc.sentDMIDs.Add(ref.Key())
	receipt := protocol.DeliveryReceipt{
		MessageID:       messageID,
		Sender:          author.Address,
		Recipient:       svc.Address(),
		Status:          protocol.ReceiptStatusDelivered,
		DeliveredAt:     time.Now().UTC().Truncate(time.Second),
		SignerPublicKey: identity.PublicKeyBase64(author.PublicKey),
	}
	receipt.Signature, err = protocol.SignDeliveryReceipt(domain.NetworkID(networkName), ref, receipt, author)
	if err != nil {
		t.Fatalf("sign delivered receipt: %v", err)
	}
	return receipt
}

// TestPushDeliveryReceiptAcceptsOwnIdentity verifies that
// handleInboundPushDeliveryReceipt stores a receipt whose Recipient matches
// the local node identity.
func TestPushDeliveryReceiptAcceptsOwnIdentity(t *testing.T) {
	t.Parallel()

	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}

	svc := &Service{}
	svc.initMaps()
	svc.identity = id

	conn := drainPipe(t)

	receipt := receiptFrame(signedDeliveredForLocalMessage(t, svc, "msg-2"))
	svc.handleInboundPushDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:    "push_delivery_receipt",
		Receipt: &receipt,
	})

	svc.deliveryMu.RLock()
	count := len(svc.receipts[id.Address])
	svc.deliveryMu.RUnlock()
	if count != 1 {
		t.Fatalf("receipt for own identity should be stored, got %d", count)
	}
}

// TestPushDeliveryReceiptAcceptsActiveSubscriber verifies that a full-node
// relay accepts a receipt whose Recipient matches an active subscriber
// identity, even if it differs from the local node identity.
func TestPushDeliveryReceiptAcceptsActiveSubscriber(t *testing.T) {
	t.Parallel()

	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}

	svc := &Service{}
	svc.initMaps()
	svc.identity = id

	// The subscriber must own a registered connection. Storing the receipt
	// pushes it to the recipient's subscribers in the background, and a
	// subscriber whose connection is not registered is removed by that push
	// — taking the recipient's whole backlog with it, the documented
	// "recipient went offline" path. A connection-less subscriber is a state
	// production never builds (registerHelloRoute only subscribes a live
	// connection), so with one the assertion below would be checking the
	// offline drop, not the admission.
	clientID := "client-identity-bbb"
	_ = attachPushObserver(t, svc, clientID, netcore.ConnID(9301))

	conn := drainPipe(t)

	receiptFrame := protocol.ReceiptFrame{
		MessageID:   "msg-3",
		Sender:      "some-sender",
		Recipient:   clientID,
		Status:      "seen",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	svc.handleInboundPushDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:    "push_delivery_receipt",
		Receipt: &receiptFrame,
	})
	// Read the settled state: the background push to the subscriber has run.
	svc.WaitBackground()

	svc.deliveryMu.RLock()
	count := len(svc.receipts[clientID])
	svc.deliveryMu.RUnlock()
	if count != 1 {
		t.Fatalf("receipt for active subscriber should be stored, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// relay_delivery_receipt identity binding tests
// ---------------------------------------------------------------------------

// TestRelayDeliveryReceiptGossipsFallbackForUnrelatedRecipient verifies that
// handleInboundRelayDeliveryReceipt falls back to gossip for a receipt whose
// Recipient does not match the local identity, has no active subscriber, and
// has no relay forwarding state. The receipt is not stored locally but is
// broadcast via gossipReceipt to routing targets — consistent with the
// relay contract in retryRelayDeliveries.
func TestRelayDeliveryReceiptGossipsFallbackForUnrelatedRecipient(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "local-identity-aaa"}

	// Seed a gossip target peer so routingTargetsForRecipient returns
	// a non-empty list and gossipReceipt has somewhere to send.
	gossipTarget := domain.PeerAddress("gossip-target-peer:64646")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	svc.handleInboundRelayDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-relay-1",
		Address:     "foreign-sender",
		Recipient:   "foreign-recipient",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	})

	// Receipt must NOT be stored locally.
	// s.bans is under s.peerMu; s.receipts is under s.deliveryMu. Take
	// s.peerMu OUTER and s.deliveryMu INNER per canonical lock order.
	svc.peerMu.RLock()
	svc.deliveryMu.RLock()
	count := len(svc.receipts["foreign-recipient"])
	banCount := len(svc.bans)
	svc.deliveryMu.RUnlock()
	svc.peerMu.RUnlock()
	if count != 0 {
		t.Fatalf("relay receipt with unrelated Recipient should not be stored, got %d", count)
	}
	// No ban scoring — transit receipts are legitimate traffic, not abuse.
	if banCount != 0 {
		t.Fatalf("transit receipt must not populate blacklist, got %d ban entries", banCount)
	}

	// Verify that gossipReceipt actually forwarded the receipt to the
	// routing target. gossipReceipt runs in a goroutine and spawns
	// another goroutine per target, so use a short deadline.
	select {
	case gossipped := <-svc.sessions[gossipTarget].sendCh:
		if gossipped.Type != "relay_delivery_receipt" {
			t.Fatalf("gossipped frame type = %q, want relay_delivery_receipt", gossipped.Type)
		}
		if gossipped.ID != "msg-relay-1" {
			t.Fatalf("gossipped frame ID = %q, want msg-relay-1", gossipped.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gossip fallback did not deliver receipt to routing target within timeout")
	}
}

// TestRelayDeliveryReceiptForwardsTransitReceipt verifies that
// handleInboundRelayDeliveryReceipt forwards a non-local receipt
// along the relay chain when relay forwarding state exists for the
// message ID. The receipt must not be stored locally and must not
// trigger ban scoring.
func TestRelayDeliveryReceiptForwardsTransitReceipt(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "transit-node-aaa"}

	// Seed relay state: receipt for "msg-transit-1" should be forwarded
	// to "original-sender-bbb".
	forwardTarget := domain.PeerAddress("original-sender-bbb")
	if !svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "msg-transit-1", Sender: "remote-recipient-ccc", Recipient: "some-sender"},
		ReceiptForwardTo: forwardTarget,
		RemainingTTL:     5,
	}) {
		t.Fatal("fixture: exact reverse-path relay state was not stored")
	}

	// Create a session for the forward target with mesh_relay_v1
	// capability and a buffered sendCh so enqueuePeerFrame succeeds.
	svc.sessions[forwardTarget] = &peerSession{
		address:      forwardTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 1),
		authOK:       true,
	}
	// activePeerSession requires Connected health with a recent pong
	// to avoid peerStateStalled — seed a minimal health entry.
	svc.health[forwardTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	svc.handleInboundRelayDeliveryReceipt(mustConnIDForTest(svc, conn), protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-transit-1",
		Address:     "some-sender",
		Recipient:   "remote-recipient-ccc",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	})

	// Receipt must NOT be stored locally — this node is only a transit hop.
	// s.bans is under s.peerMu; s.receipts is under s.deliveryMu. Take
	// s.peerMu OUTER and s.deliveryMu INNER per canonical lock order.
	svc.peerMu.RLock()
	svc.deliveryMu.RLock()
	localCount := len(svc.receipts["remote-recipient-ccc"])
	transitBanCount := len(svc.bans)
	svc.deliveryMu.RUnlock()
	svc.peerMu.RUnlock()
	if localCount != 0 {
		t.Fatalf("transit receipt should not be stored locally, got %d", localCount)
	}
	// No ban scoring — forwarded transit receipts are legitimate traffic.
	if transitBanCount != 0 {
		t.Fatalf("transit forwarding must not populate blacklist, got %d ban entries", transitBanCount)
	}

	// Verify the receipt was forwarded via the session sendCh.
	select {
	case forwarded := <-svc.sessions[forwardTarget].sendCh:
		if forwarded.Type != "relay_delivery_receipt" {
			t.Fatalf("forwarded frame type = %q, want relay_delivery_receipt", forwarded.Type)
		}
		if forwarded.ID != "msg-transit-1" {
			t.Fatalf("forwarded frame ID = %q, want msg-transit-1", forwarded.ID)
		}
	default:
		t.Fatal("receipt was not forwarded to the relay chain target")
	}
}

// TestSessionRelayDeliveryReceiptForwardsTransitReceipt verifies that
// dispatchPeerSessionFrame forwards a non-local relay_delivery_receipt
// along the relay chain when relay state exists. This is the primary
// production path — authenticated peers exchange frames via sessions,
// not raw inbound TCP.
func TestSessionRelayDeliveryReceiptForwardsTransitReceipt(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "transit-session-node"}

	// Seed relay state: receipt for "msg-sess-transit-1" should be
	// forwarded to "original-sender-sess".
	forwardTarget := domain.PeerAddress("original-sender-sess")
	if !svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "msg-sess-transit-1", Sender: "remote-recipient-ddd", Recipient: "some-sender"},
		ReceiptForwardTo: forwardTarget,
		RemainingTTL:     5,
	}) {
		t.Fatal("fixture: exact reverse-path relay state was not stored")
	}

	// Create a session for the forward target with mesh_relay_v1 and
	// a buffered sendCh so enqueuePeerFrame succeeds.
	svc.sessions[forwardTarget] = &peerSession{
		address:      forwardTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 1),
		authOK:       true,
	}
	svc.health[forwardTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	// Simulate the sending peer (where the receipt arrives from).
	senderAddr := domain.PeerAddress("relay-hop-peer")
	senderSession := &peerSession{
		receive: routing.NewAnnounceReceiveState(nil),
		address: senderAddr,
		sendCh:  make(chan peerSendItem, 1),
		authOK:  true,
	}

	svc.dispatchPeerSessionFrame(senderAddr, senderSession, protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-sess-transit-1",
		Address:     "some-sender",
		Recipient:   "remote-recipient-ddd",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	})

	// Receipt must NOT be stored locally.
	// s.bans is under s.peerMu; s.receipts is under s.deliveryMu. Take
	// s.peerMu OUTER and s.deliveryMu INNER per canonical lock order.
	svc.peerMu.RLock()
	svc.deliveryMu.RLock()
	localCount := len(svc.receipts["remote-recipient-ddd"])
	sessBanCount := len(svc.bans)
	svc.deliveryMu.RUnlock()
	svc.peerMu.RUnlock()
	if localCount != 0 {
		t.Fatalf("transit receipt via session should not be stored locally, got %d", localCount)
	}
	if sessBanCount != 0 {
		t.Fatalf("session transit forwarding must not populate blacklist, got %d ban entries", sessBanCount)
	}

	// Verify the receipt was forwarded to the relay chain target.
	select {
	case forwarded := <-svc.sessions[forwardTarget].sendCh:
		if forwarded.Type != "relay_delivery_receipt" {
			t.Fatalf("forwarded frame type = %q, want relay_delivery_receipt", forwarded.Type)
		}
		if forwarded.ID != "msg-sess-transit-1" {
			t.Fatalf("forwarded frame ID = %q, want msg-sess-transit-1", forwarded.ID)
		}
	default:
		t.Fatal("session-path receipt was not forwarded to the relay chain target")
	}
}

// TestSessionRelayDeliveryReceiptGossipsFallbackForUnknown verifies that
// dispatchPeerSessionFrame falls back to gossip for a relay_delivery_receipt
// with no local relevance and no relay forwarding state. The receipt is not
// stored locally but is broadcast via gossipReceipt to routing targets.
func TestSessionRelayDeliveryReceiptGossipsFallbackForUnknown(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "session-node-local"}

	// Seed a gossip target peer for routingTargetsForRecipient.
	gossipTarget := domain.PeerAddress("gossip-target-sess:64646")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	senderAddr := domain.PeerAddress("some-peer")
	senderSession := &peerSession{
		receive: routing.NewAnnounceReceiveState(nil),
		address: senderAddr,
		sendCh:  make(chan peerSendItem, 1),
		authOK:  true,
	}

	svc.dispatchPeerSessionFrame(senderAddr, senderSession, protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-unknown-1",
		Address:     "foreign-sender",
		Recipient:   "foreign-recipient",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	})

	// Receipt must NOT be stored locally.
	// s.bans is under s.peerMu; s.receipts is under s.deliveryMu. Take
	// s.peerMu OUTER and s.deliveryMu INNER per canonical lock order.
	svc.peerMu.RLock()
	svc.deliveryMu.RLock()
	count := len(svc.receipts["foreign-recipient"])
	sessGossipBanCount := len(svc.bans)
	svc.deliveryMu.RUnlock()
	svc.peerMu.RUnlock()
	if count != 0 {
		t.Fatalf("unknown receipt via session should not be stored, got %d", count)
	}
	if sessGossipBanCount != 0 {
		t.Fatalf("session gossip fallback must not populate blacklist, got %d ban entries", sessGossipBanCount)
	}

	// Verify gossip fallback delivered the receipt to the routing target.
	select {
	case gossipped := <-svc.sessions[gossipTarget].sendCh:
		if gossipped.Type != "relay_delivery_receipt" {
			t.Fatalf("gossipped frame type = %q, want relay_delivery_receipt", gossipped.Type)
		}
		if gossipped.ID != "msg-unknown-1" {
			t.Fatalf("gossipped frame ID = %q, want msg-unknown-1", gossipped.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session-path gossip fallback did not deliver receipt to routing target within timeout")
	}
}

// ---------------------------------------------------------------------------
// Transit receipt deduplication tests
// ---------------------------------------------------------------------------

// TestRelayDeliveryReceiptDedupeGossipInbound verifies that a duplicate
// transit receipt arriving on the inbound TCP path is silently dropped
// instead of being re-gossiped. The first call must gossip; the second
// identical call must produce no additional frame on the gossip target.
func TestRelayDeliveryReceiptDedupeGossipInbound(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "dedupe-inbound-local"}

	gossipTarget := domain.PeerAddress("dedupe-gossip-target:7777")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 8),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-dedupe-gossip-1",
		Address:     "some-sender",
		Recipient:   "foreign-recipient-zzz",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	connID := mustConnIDForTest(svc, conn)

	// First call — must gossip.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	select {
	case got := <-svc.sessions[gossipTarget].sendCh:
		if got.ID != "msg-dedupe-gossip-1" {
			t.Fatalf("first gossip frame ID = %q, want msg-dedupe-gossip-1", got.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first call did not gossip receipt to routing target within timeout")
	}

	// Second call with identical receipt — must be suppressed.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	select {
	case extra := <-svc.sessions[gossipTarget].sendCh:
		t.Fatalf("duplicate transit receipt was re-gossiped: got frame ID=%q", extra.ID)
	case <-time.After(200 * time.Millisecond):
		// Expected: no frame within a reasonable window.
	}
}

// TestRelayDeliveryReceiptDedupeForwardInbound verifies that a duplicate
// transit receipt arriving on the inbound TCP path is not re-forwarded via
// the relay chain. The first call must forward; the second must be dropped.
func TestRelayDeliveryReceiptDedupeForwardInbound(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "dedupe-forward-local"}

	forwardTarget := domain.PeerAddress("dedupe-forward-target")
	if !svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "msg-dedupe-fwd-1", Sender: "remote-recipient-yyy", Recipient: "some-sender"},
		ReceiptForwardTo: forwardTarget,
		RemainingTTL:     5,
	}) {
		t.Fatal("fixture: exact reverse-path relay state was not stored")
	}
	svc.sessions[forwardTarget] = &peerSession{
		address:      forwardTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[forwardTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-dedupe-fwd-1",
		Address:     "some-sender",
		Recipient:   "remote-recipient-yyy",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	connID := mustConnIDForTest(svc, conn)

	// First call — must forward via relay chain.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	select {
	case got := <-svc.sessions[forwardTarget].sendCh:
		if got.ID != "msg-dedupe-fwd-1" {
			t.Fatalf("first forwarded frame ID = %q, want msg-dedupe-fwd-1", got.ID)
		}
	default:
		t.Fatal("first call did not forward receipt via relay chain")
	}

	// Second call with identical receipt — must be suppressed by dedupe.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	select {
	case extra := <-svc.sessions[forwardTarget].sendCh:
		t.Fatalf("duplicate transit receipt was re-forwarded: got frame ID=%q", extra.ID)
	default:
		// Expected: no frame — dedupe suppressed the duplicate.
	}
}

// TestSessionRelayDeliveryReceiptDedupeGossip verifies that a duplicate
// transit receipt arriving on the session path is silently dropped instead
// of being re-gossiped. Mirrors TestRelayDeliveryReceiptDedupeGossipInbound
// for the dispatchPeerSessionFrame entry point.
func TestSessionRelayDeliveryReceiptDedupeGossip(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "dedupe-sess-gossip-local"}

	gossipTarget := domain.PeerAddress("dedupe-sess-gossip-target:8888")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 8),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	senderAddr := domain.PeerAddress("dedupe-sender-peer")
	senderSession := &peerSession{
		receive: routing.NewAnnounceReceiveState(nil),
		address: senderAddr,
		sendCh:  make(chan peerSendItem, 1),
		authOK:  true,
	}

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-dedupe-sess-gossip-1",
		Address:     "some-sender",
		Recipient:   "foreign-recipient-xxx",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	// First call — must gossip.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	select {
	case got := <-svc.sessions[gossipTarget].sendCh:
		if got.ID != "msg-dedupe-sess-gossip-1" {
			t.Fatalf("first gossip frame ID = %q, want msg-dedupe-sess-gossip-1", got.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first call did not gossip receipt to routing target within timeout")
	}

	// Second call — must be suppressed.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	select {
	case extra := <-svc.sessions[gossipTarget].sendCh:
		t.Fatalf("duplicate transit receipt was re-gossiped via session: got frame ID=%q", extra.ID)
	case <-time.After(200 * time.Millisecond):
		// Expected: no frame.
	}
}

// TestSessionRelayDeliveryReceiptDedupeForward verifies that a duplicate
// transit receipt arriving on the session path is not re-forwarded via
// the relay chain. Mirrors TestRelayDeliveryReceiptDedupeForwardInbound
// for the dispatchPeerSessionFrame entry point.
func TestSessionRelayDeliveryReceiptDedupeForward(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "dedupe-sess-fwd-local"}

	forwardTarget := domain.PeerAddress("dedupe-sess-fwd-target")
	if !svc.relayStates.store(&relayForwardState{
		Message:          domain.MessageRef{Topic: "dm", ID: "msg-dedupe-sess-fwd-1", Sender: "remote-recipient-www", Recipient: "some-sender"},
		ReceiptForwardTo: forwardTarget,
		RemainingTTL:     5,
	}) {
		t.Fatal("fixture: exact reverse-path relay state was not stored")
	}
	svc.sessions[forwardTarget] = &peerSession{
		address:      forwardTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[forwardTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	senderAddr := domain.PeerAddress("dedupe-sess-sender")
	senderSession := &peerSession{
		receive: routing.NewAnnounceReceiveState(nil),
		address: senderAddr,
		sendCh:  make(chan peerSendItem, 1),
		authOK:  true,
	}

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-dedupe-sess-fwd-1",
		Address:     "some-sender",
		Recipient:   "remote-recipient-www",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	// First call — must forward via relay chain.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	select {
	case got := <-svc.sessions[forwardTarget].sendCh:
		if got.ID != "msg-dedupe-sess-fwd-1" {
			t.Fatalf("first forwarded frame ID = %q, want msg-dedupe-sess-fwd-1", got.ID)
		}
	default:
		t.Fatal("first call did not forward receipt via relay chain (session)")
	}

	// Second call — must be suppressed by dedupe.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	select {
	case extra := <-svc.sessions[forwardTarget].sendCh:
		t.Fatalf("duplicate transit receipt was re-forwarded via session: got frame ID=%q", extra.ID)
	default:
		// Expected: no frame.
	}
}

// ---------------------------------------------------------------------------
// Transit receipt dedupe recovery tests
// ---------------------------------------------------------------------------

// TestRelayDeliveryReceiptRetryAfterNoTargetsInbound verifies that a transit
// receipt is NOT permanently suppressed when the first arrival finds no routing
// targets. Scenario: receipt arrives → no relay path, no gossip targets → NOT
// marked as seen → gossip target appears → same receipt arrives again → gossip
// succeeds. This prevents one-shot loss of transiently unroutable receipts.
func TestRelayDeliveryReceiptRetryAfterNoTargetsInbound(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "recovery-inbound-local"}

	conn, _ := net.Pipe()
	defer func() { _ = conn.Close() }()

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-recovery-1",
		Address:     "some-sender",
		Recipient:   "foreign-recipient-recovery",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	connID := mustConnIDForTest(svc, conn)

	// First call — no relay state, no gossip targets. Receipt must NOT be
	// marked as seen so it can be retried.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	// Verify: receipt not stored locally and not marked in seenReceipts.
	svc.deliveryMu.RLock()
	key := identityFromRelayFrame(frame).dedupKey()
	markedAfterFirst := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if markedAfterFirst {
		t.Fatal("receipt must NOT be marked as seen when no targets exist on first arrival")
	}

	// Now simulate route recovery: add a gossip target peer.
	gossipTarget := domain.PeerAddress("recovery-gossip-target:7777")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	// Second call — same receipt, now with targets. Must be gossiped.
	svc.handleInboundRelayDeliveryReceipt(connID, frame)

	select {
	case got := <-svc.sessions[gossipTarget].sendCh:
		if got.ID != "msg-recovery-1" {
			t.Fatalf("recovered gossip frame ID = %q, want msg-recovery-1", got.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receipt was not gossiped after route recovery — one-shot loss detected")
	}

	// Verify: now marked as seen after successful gossip.
	// gossipTransitReceipt is synchronous, so the mark is immediate.
	svc.deliveryMu.RLock()
	markedAfterSecond := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if !markedAfterSecond {
		t.Fatal("receipt must be marked as seen after successful gossip delivery")
	}
}

// TestSessionRelayDeliveryReceiptRetryAfterNoTargets mirrors the inbound
// recovery test for the session path (dispatchPeerSessionFrame).
func TestSessionRelayDeliveryReceiptRetryAfterNoTargets(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "recovery-session-local"}

	senderAddr := domain.PeerAddress("recovery-sender-peer")
	senderSession := &peerSession{
		receive: routing.NewAnnounceReceiveState(nil),
		address: senderAddr,
		sendCh:  make(chan peerSendItem, 1),
		authOK:  true,
	}

	frame := protocol.Frame{
		Type:        "relay_delivery_receipt",
		ID:          "msg-recovery-sess-1",
		Address:     "some-sender",
		Recipient:   "foreign-recipient-sess-recovery",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	}

	// First call — no relay state, no gossip targets.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	// dispatchPeerSessionFrame pre-marks the receipt as seen (to suppress
	// rapid-fire duplicates) and then launches gossipTransitReceipt as a
	// goroutine. When no routing targets exist the goroutine calls
	// unmarkTransitReceiptSeen, but this happens asynchronously. Poll
	// until the goroutine completes the unmark.
	key := identityFromRelayFrame(frame).dedupKey()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		svc.deliveryMu.RLock()
		marked := svc.seenReceipts.Has(key)
		svc.deliveryMu.RUnlock()
		if !marked {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	svc.deliveryMu.RLock()
	markedAfterFirst := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if markedAfterFirst {
		t.Fatal("receipt must NOT be marked as seen when no targets exist (session)")
	}

	// Simulate route recovery.
	gossipTarget := domain.PeerAddress("recovery-sess-gossip-target:8888")
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       make(chan peerSendItem, 4),
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}

	// Second call — same receipt, targets available.
	svc.dispatchPeerSessionFrame(senderAddr, senderSession, frame)

	select {
	case got := <-svc.sessions[gossipTarget].sendCh:
		if got.ID != "msg-recovery-sess-1" {
			t.Fatalf("recovered gossip frame ID = %q, want msg-recovery-sess-1", got.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("receipt was not gossiped after route recovery (session) — one-shot loss detected")
	}

	// Verify: marked as seen after success.
	// The pre-mark in dispatchPeerSessionFrame marks the receipt before
	// the goroutine runs; gossipTransitReceipt only unmarks on failure.
	svc.deliveryMu.RLock()
	markedAfterSecond := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if !markedAfterSecond {
		t.Fatal("receipt must be marked as seen after successful gossip delivery (session)")
	}
}

// TestRelayDeliveryReceiptRetryAfterAllSendsFail verifies that
// gossipTransitReceipt does NOT permanently suppress a transit receipt when
// routing targets exist but every sendReceiptToPeer call fails (all sendCh
// channels full, pending queues saturated). The receipt must remain eligible
// for retry on a future call after capacity recovers.
//
// gossipTransitReceipt is the shared helper invoked by both
// handleInboundRelayDeliveryReceipt and dispatchPeerSessionFrame, so a
// single direct-call test covers the retry/dedupe logic for both paths.
// Dispatcher wiring (handler → gossipTransitReceipt) is independently
// pinned by TestRelayDeliveryReceiptGossipsFallbackForUnrelatedRecipient
// (inbound) and TestSessionRelayDeliveryReceiptGossipsFallbackForUnknown
// (session).
//
// Direct invocation makes all assertions fully synchronous — no sleeps or
// timing assumptions.
func TestRelayDeliveryReceiptRetryAfterAllSendsFail(t *testing.T) {
	t.Parallel()

	svc := &Service{}
	svc.initMaps()
	svc.identity = &identity.Identity{Address: "sendfail-inbound-local"}

	// Create a gossip target with a sendCh of capacity 1, pre-filled so
	// the next non-blocking send fails. Also saturate the GLOBAL pending
	// ceiling so queuePeerFrame's fallback also fails (see below).
	gossipTarget := domain.PeerAddress("sendfail-gossip-target:9999")
	fullCh := make(chan peerSendItem, 1)
	fullCh <- legacyPeerSendItem(protocol.Frame{Type: "filler"})
	svc.sessions[gossipTarget] = &peerSession{
		address:      gossipTarget,
		capabilities: []domain.Capability{domain.CapMeshRelayV1},
		sendCh:       fullCh,
		authOK:       true,
	}
	svc.health[gossipTarget] = &peerHealth{
		Connected:  true,
		LastPongAt: time.Now().UTC(),
	}
	// Saturate the GLOBAL pending ceiling so queuePeerFrame also returns
	// false. The per-peer queue is a RING that evicts its OLDEST frame instead
	// of rejecting a new one (see capPendingRingLocked), so filling a single
	// peer's queue no longer forces a queue failure — only the absolute
	// aggregate backstop (maxPendingFramesTotal) still hard-rejects. The filler
	// keys live on an UNRELATED peer so the gossipTarget ring eviction inside
	// queuePeerFrame cannot drop the global count back below the ceiling.
	svc.deliveryMu.Lock()
	for i := 0; i < maxPendingFramesTotal; i++ {
		svc.pendingKeys[pendingKey{
			Address: "ceiling-filler:1",
			Type:    "relay_message",
			A:       fmt.Sprintf("ceil-%d", i),
		}] = struct{}{}
	}
	svc.deliveryMu.Unlock()

	receipt := protocol.DeliveryReceipt{
		MessageID:   "msg-sendfail-1",
		Sender:      "some-sender",
		Recipient:   "foreign-recipient-sendfail",
		Status:      "delivered",
		DeliveredAt: time.Now().UTC(),
	}

	// Pre-mark before gossip (matches production caller contract).
	// All sends fail → gossipTransitReceipt unmarks → receipt eligible for retry.
	svc.markTransitReceiptSeen(receipt)
	svc.gossipTransitReceipt(receipt)

	svc.deliveryMu.RLock()
	key := receiptKeyOf(receipt)
	markedAfterFail := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if markedAfterFail {
		t.Fatal("receipt must NOT be marked as seen when all sends failed")
	}

	// Simulate recovery: drain the filler frame to free sendCh capacity, and
	// clear the global pending backlog so the aggregate ceiling no longer
	// rejects (the session path will be taken first now that sendCh has room).
	<-svc.sessions[gossipTarget].sendCh
	svc.deliveryMu.Lock()
	clear(svc.pendingKeys)
	svc.deliveryMu.Unlock()

	// Retry — pre-mark again, capacity recovered. Must deliver and stay marked.
	svc.markTransitReceiptSeen(receipt)
	svc.gossipTransitReceipt(receipt)

	select {
	case got := <-svc.sessions[gossipTarget].sendCh:
		if got.ID != "msg-sendfail-1" {
			t.Fatalf("recovered gossip frame ID = %q, want msg-sendfail-1", got.ID)
		}
	default:
		t.Fatal("receipt was not gossiped after send recovery — one-shot loss detected")
	}

	// Verify: now marked as seen after successful delivery.
	svc.deliveryMu.RLock()
	markedAfterSuccess := svc.seenReceipts.Has(key)
	svc.deliveryMu.RUnlock()
	if !markedAfterSuccess {
		t.Fatal("receipt must be marked as seen after successful send")
	}
}

// TestRelayDeliveryReceiptAcceptsOwnIdentity verifies that
// handleInboundRelayDeliveryReceipt stores a relay receipt whose
// Recipient matches the local node identity.
func TestRelayDeliveryReceiptAcceptsOwnIdentity(t *testing.T) {
	t.Parallel()

	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}

	svc := &Service{}
	svc.initMaps()
	svc.identity = id

	conn := drainPipe(t)
	receipt := signedDeliveredForLocalMessage(t, svc, "msg-relay-2")
	svc.handleInboundRelayDeliveryReceipt(mustConnIDForTest(svc, conn), relayReceiptFrame(receipt))

	svc.deliveryMu.RLock()
	count := len(svc.receipts[id.Address])
	svc.deliveryMu.RUnlock()
	if count != 1 {
		t.Fatalf("relay receipt for own identity should be stored, got %d", count)
	}
}

// TestRelayDeliveryReceiptAcceptsActiveSubscriber verifies that a full-node
// relay accepts a relay receipt whose Recipient matches an active subscriber.
func TestRelayDeliveryReceiptAcceptsActiveSubscriber(t *testing.T) {
	t.Parallel()

	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}

	svc := &Service{}
	svc.initMaps()
	svc.identity = id

	// A subscriber on a registered connection, as registerHelloRoute builds
	// it: the background push that storing triggers must find the
	// connection, or it removes the subscriber and reclaims the backlog
	// this test is about.
	clientID := "client-identity-ccc"
	_ = attachPushObserver(t, svc, clientID, netcore.ConnID(9302))

	receipt := protocol.DeliveryReceipt{
		MessageID:   "msg-relay-3",
		Sender:      "some-sender",
		Recipient:   clientID,
		Status:      "seen",
		DeliveredAt: time.Now().UTC(),
	}

	// The gate the handler routes on.
	if !svc.hasSubscriber(clientID) {
		t.Fatal("fixture: the subscriber must be visible to the handler's gate")
	}
	// And what the fast path does with it, both as the call reports it and
	// as the backlog holds it once the background push has settled.
	outcome := svc.storeDeliveryReceipt(t.Context(), receipt)
	if !outcome.stored {
		t.Fatal("relay receipt for active subscriber should be stored")
	}
	if outcome.count != 1 {
		t.Fatalf("receipt count = %d, want 1", outcome.count)
	}
	svc.WaitBackground()

	svc.deliveryMu.RLock()
	count := len(svc.receipts[clientID])
	svc.deliveryMu.RUnlock()
	if count != 1 {
		t.Fatalf("settled backlog for active subscriber = %d, want 1", count)
	}
}
