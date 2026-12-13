package node

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/connauth"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
	"github.com/piratecash/corsa/internal/core/sessionv2/sessionv2test"
)

type requestMarkerKey struct{}

// contextRecordingStore is a MessageStore mock that keeps the context of every
// call, so a test can ask whose context the store work ran under.
func contextRecordingStore(t *testing.T) (*MockMessageStore, func() []context.Context) {
	t.Helper()
	var mu sync.Mutex
	var seen []context.Context
	record := func(ctx context.Context) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, ctx)
	}
	store := NewMockMessageStore(t)
	store.EXPECT().StoreMessage(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ protocol.Envelope, _ StoreMode) StoreResult {
			record(ctx)
			return StoreInserted
		},
	).Maybe()
	store.EXPECT().UpdateDeliveryStatus(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ protocol.DeliveryReceipt) bool {
			record(ctx)
			return true
		},
	).Maybe()
	store.EXPECT().ReceiptSignaturePolicy(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
			record(ctx)
			return domain.ReceiptSignatureUnsigned, nil
		},
	).Maybe()
	return store, func() []context.Context {
		mu.Lock()
		defer mu.Unlock()
		return append([]context.Context(nil), seen...)
	}
}

// TestGlobalPublicationStoresUnderTheCallersContext: a publication the caller
// asked for is written under the caller's context, so the caller's
// cancellation and deadline reach the database instead of stopping at the
// node.
func TestGlobalPublicationStoresUnderTheCallersContext(t *testing.T) {
	svc := newTestService(t, config.NodeTypeClient)
	store, seen := contextRecordingStore(t)
	svc.RegisterMessageStore(store)

	ctx := context.WithValue(t.Context(), requestMarkerKey{}, "publication")
	if _, err := svc.PublishGlobalMessage(ctx, domain.OutgoingGlobalMessage{Body: "under the caller"}); err != nil {
		t.Fatalf("PublishGlobalMessage: %v", err)
	}
	calls := seen()
	if len(calls) == 0 {
		t.Fatal("the publication never reached the store")
	}
	for i, got := range calls {
		if got.Value(requestMarkerKey{}) != "publication" {
			t.Fatalf("store call %d ran under a context that is not the caller's", i)
		}
	}
}

// TestLocalReceiptStoresUnderTheServiceLifecycle: HandleLocalFrame carries no
// context, so the store work a local frame starts belongs to the Service
// lifecycle — the context Run cancels on shutdown — and not to a context
// nobody cancels.
func TestLocalReceiptStoresUnderTheServiceLifecycle(t *testing.T) {
	svc := newTestService(t, config.NodeTypeClient)
	store, seen := contextRecordingStore(t)
	svc.RegisterMessageStore(store)

	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	peer, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	reply := svc.HandleLocalFrame(protocol.Frame{
		Type: "send_delivery_receipt", ID: string(id), Address: svc.identity.Address, Recipient: peer.Address,
		Status: protocol.ReceiptStatusDelivered, DeliveredAt: time.Now().UTC().Format(time.RFC3339),
	})
	if reply.Type == "error" {
		t.Fatalf("send_delivery_receipt = %s", reply.Code)
	}
	calls := seen()
	if len(calls) == 0 {
		t.Fatal("the local receipt never reached the store")
	}
	for i, got := range calls {
		if got != svc.runCtx {
			t.Fatalf("store call %d ran under a context that is not the Service lifecycle", i)
		}
	}
}

// TestMeshInboundStoresUnderTheServiceLifecycle: a message pushed by a peer is
// owned by no request, so its store work runs under runCtx — the context Run
// cancels on shutdown.
func TestMeshInboundStoresUnderTheServiceLifecycle(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)
	store, seen := contextRecordingStore(t)
	svc.RegisterMessageStore(store)
	sender := registerSenderKey(t, svc)
	peerConn, _ := net.Pipe()
	t.Cleanup(func() { _ = peerConn.Close() })
	core := newTestNetCore(t, netcore.ConnID(1), peerConn, netcore.Inbound, netcore.Options{
		Address: domain.PeerAddress("inbound-peer-1"), Identity: domain.PeerIdentityFromWire(sender.Address),
	})
	svc.peerMu.Lock()
	svc.setTestConnEntryLocked(peerConn, &connEntry{core: core})
	svc.peerMu.Unlock()

	svc.handleInboundPushMessage(mustConnIDForTest(svc, peerConn), protocol.Frame{
		Type: "push_message", Topic: "dm",
		Item: &protocol.MessageFrame{
			ID: "mesh-inbound-1", Sender: sender.Address, Recipient: svc.Address(),
			Flag: string(protocol.MessageFlagAnyDelete), CreatedAt: time.Now().UTC().Format(time.RFC3339),
			Body: sealDMBody(t, sender, svc.identity.Address, identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey)),
		},
	})
	assertStoreCallsUnder(t, seen(), svc.runCtx, "the pushed message")
}

// TestOwnDMPortStoresUnderTheCallersContext: the provenance port is a request
// path — its store work belongs to the caller, so the caller's cancellation
// reaches the store instead of the Service lifecycle replacing it.
func TestOwnDMPortStoresUnderTheCallersContext(t *testing.T) {
	cfg := configtest.WithTempDataDirs(t, config.Node{ListenAddress: freeAddress(t), Type: domain.NodeTypeFull})
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	svc, port := NewInactiveOwnDMProvenanceCandidate(cfg, id, nil)
	store, seen := contextRecordingStore(t)
	svc.RegisterMessageStore(store)

	ctx := context.WithValue(t.Context(), requestMarkerKey{}, "own dm")
	if _, _, err := port.Submit(ctx, ownDMEnvelopeForContextTest(t, svc)); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	calls := seen()
	if len(calls) == 0 {
		t.Fatal("the own DM never reached the store")
	}
	for i, got := range calls {
		if got.Value(requestMarkerKey{}) != "own dm" {
			t.Fatalf("store call %d ran under a context that is not the caller's", i)
		}
	}
}

// lifecycleHonouringStore answers as the real adapter does for a context that
// had ended before the call: nothing written, deferred.
type lifecycleHonouringStore struct {
	noUnsignedReceiptLimit
	mu     sync.Mutex
	stored []protocol.MessageID
}

func (l *lifecycleHonouringStore) StoreMessage(ctx context.Context, envelope protocol.Envelope, _ StoreMode) StoreResult {
	if ctx.Err() != nil {
		return StoreDeferred
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stored = append(l.stored, envelope.ID)
	return StoreInserted
}

func (*lifecycleHonouringStore) UpdateDeliveryStatus(ctx context.Context, _ protocol.DeliveryReceipt) bool {
	return ctx.Err() == nil
}

func (*lifecycleHonouringStore) ReceiptSignaturePolicy(ctx context.Context, _ domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return domain.ReceiptSignatureUnsigned, nil
}

func (l *lifecycleHonouringStore) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.stored)
}

// TestStoppedLifecycleLeavesMessagesWithTheirSenders: once runCtx has ended,
// a store call that begins writes nothing and says so. A peer's message is not
// acknowledged, so the peer keeps it; a local send is refused, so the client
// keeps it. Neither is reported as kept by a node that kept nothing.
func TestStoppedLifecycleLeavesMessagesWithTheirSenders(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)
	store := &lifecycleHonouringStore{}
	svc.RegisterMessageStore(store)
	sender := registerSenderKey(t, svc)
	svc.runCancel()

	const inbound = protocol.MessageID("after-shutdown-1")
	stored, _, errCode := svc.storeIncomingMessage(svc.runCtx, incomingMessage{
		ID: inbound, Topic: "dm", Sender: sender.Address, Recipient: svc.Address(),
		Flag: protocol.MessageFlagAnyDelete, CreatedAt: time.Now().UTC(),
		Body: sealDMBody(t, sender, svc.identity.Address, identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey)),
	}, true)
	if shouldAckOnStoreResult(stored, errCode) {
		t.Errorf("a peer's message was acknowledged by a node that stored nothing (stored %v, code %q)", stored, errCode)
	}
	if backlogHas(svc, inbound) {
		t.Error("a message the store deferred entered the runtime backlog")
	}

	envelope := ownDMEnvelopeForContextTest(t, svc)
	reply := svc.HandleLocalFrame(ownDMFrame(envelope))
	if reply.Type != "error" {
		t.Errorf("a local send after shutdown answered %q; the client must keep the message", reply.Type)
	}
	if store.count() != 0 {
		t.Fatalf("the store wrote %d messages under an ended lifecycle", store.count())
	}
}

func assertStoreCallsUnder(t *testing.T, calls []context.Context, want context.Context, what string) {
	t.Helper()
	if len(calls) == 0 {
		t.Fatalf("%s never reached the store", what)
	}
	for i, got := range calls {
		if got != want {
			t.Fatalf("store call %d for %s ran under a context that is not the Service lifecycle", i, what)
		}
	}
}

// ownDMEnvelopeForContextTest is a DM this node authors to a fresh recipient.
func ownDMEnvelopeForContextTest(t *testing.T, svc *Service) protocol.Envelope {
	t.Helper()
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	return protocol.Envelope{
		ID: id, Topic: "dm", Sender: svc.identity.Address, Recipient: recipient.Address,
		Flag: protocol.MessageFlagAnyDelete, CreatedAt: time.Now().UTC(), TTLSeconds: 300,
		Payload: []byte(sealDMBody(t, svc.identity, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey))),
	}
}

// dmv2ContextStore records the context of every MessageStore and dm-v2 store
// call. Its answers steer each path to the store call under test and then end
// it: the dm-v2 insert fails, an outgoing write is a duplicate, every stored
// message asks for a signed receipt.
type dmv2ContextStore struct {
	noUnsignedReceiptLimit
	mu   sync.Mutex
	seen []context.Context
}

func (d *dmv2ContextStore) record(ctx context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen = append(d.seen, ctx)
}

func (d *dmv2ContextStore) calls() []context.Context {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]context.Context(nil), d.seen...)
}

func (d *dmv2ContextStore) StoreMessage(ctx context.Context, _ protocol.Envelope, _ StoreMode) StoreResult {
	d.record(ctx)
	return StoreDuplicate
}

func (d *dmv2ContextStore) UpdateDeliveryStatus(ctx context.Context, _ protocol.DeliveryReceipt) bool {
	d.record(ctx)
	return false
}

func (d *dmv2ContextStore) ReceiptSignaturePolicy(ctx context.Context, _ domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	d.record(ctx)
	return domain.ReceiptSignatureStrict, nil
}

func (d *dmv2ContextStore) StoreDirectDMV2ForReceipt(ctx context.Context, _ protocol.Envelope, _, _ string) (DirectDMV2ReceiptOutcome, error) {
	d.record(ctx)
	return 0, errors.New("dm-v2 insert refused by the test store")
}

func (d *dmv2ContextStore) StoredDirectDMV2Outgoing(ctx context.Context, _ domain.MessageRef, _ string) (string, bool, error) {
	d.record(ctx)
	return "", false, nil
}

func newDMV2ContextService(t *testing.T) (*Service, *dmv2ContextStore) {
	t.Helper()
	svc := newTestService(t, config.NodeTypeFull)
	store := &dmv2ContextStore{}
	svc.RegisterMessageStore(store)
	svc.directDMV2ListenerTest = true
	return svc, store
}

// sealDMV2ForContextTest is a dm-v2 frame item from author to recipient.
func sealDMV2ForContextTest(t *testing.T, author *identity.Identity, recipient *identity.Identity) protocol.MessageFrame {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Truncate(time.Second)
	const ttl = 300
	meta := directmsg.V2Metadata{
		V2Binding: directmsg.V2Binding{
			Network: networkName, ID: string(id), Topic: "dm", Flag: string(protocol.MessageFlagAnyDelete),
			Sender: author.Address, Recipient: recipient.Address,
		},
		CreatedAt: created.Unix(), ExpiresAt: created.Unix() + ttl,
	}
	body, err := directmsg.SealV2(author, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, meta, directmsg.PlainMessage{Body: "dm-v2 under the lifecycle"})
	if err != nil {
		t.Fatal(err)
	}
	return protocol.MessageFrame{
		ID: string(id), Sender: author.Address, Recipient: recipient.Address, Flag: string(protocol.MessageFlagAnyDelete),
		CreatedAt: created.Format(time.RFC3339), TTLSeconds: ttl, Body: body,
	}
}

// TestDirectDMV2StoresUnderTheServiceLifecycle: every dm-v2 store path is
// mesh or local-frame work that no request owns, so each runs under runCtx.
func TestDirectDMV2StoresUnderTheServiceLifecycle(t *testing.T) {
	t.Run("listener receive", func(t *testing.T) {
		svc, store := newDMV2ContextService(t)
		peer, owner := sessionv2test.NewProvenPeer(t)
		conn := newNoIOConn(t, &net.TCPAddr{IP: net.ParseIP("10.0.0.31"), Port: 40031})
		core := newTestNetCore(t, netcore.ConnID(91), conn, netcore.Inbound, netcore.Options{
			Address: domain.PeerAddress("10.0.0.31:64646"), Identity: peer.Identity, Caps: []domain.Capability{domain.CapDirectDMV2},
		})
		core.SetAuth(connauth.ProvenBySessionV2(protocol.Frame{
			Address: peer.Identity.String(), PubKey: identity.PublicKeyBase64(owner.PublicKey),
		}, sessionv2test.Proof(t, peer)))
		svc.peerMu.Lock()
		svc.setTestConnEntryLocked(conn, &connEntry{core: core, receive: routing.NewAnnounceReceiveState(nil)})
		svc.peerMu.Unlock()

		item := sealDMV2ForContextTest(t, owner, svc.identity)
		svc.handleInboundPushMessage(mustConnIDForTest(svc, conn), protocol.Frame{Type: "push_message", Topic: "dm", Item: &item})
		assertStoreCallsUnder(t, store.calls(), svc.runCtx, "StoreDirectDMV2ForReceipt")
	})

	t.Run("local outgoing", func(t *testing.T) {
		svc, store := newDMV2ContextService(t)
		recipient, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		item := sealDMV2ForContextTest(t, svc.identity, recipient)
		reply := svc.HandleLocalFrame(protocol.Frame{
			Type: "send_message", Topic: "dm", ID: item.ID, Address: item.Sender, Recipient: item.Recipient,
			Flag: item.Flag, CreatedAt: item.CreatedAt, TTLSeconds: item.TTLSeconds, Body: item.Body,
		})
		if reply.Code != protocol.ErrCodeStoreFailed {
			t.Fatalf("send_message = %s/%s, want the duplicate check to have run", reply.Type, reply.Code)
		}
		assertStoreCallsUnder(t, store.calls(), svc.runCtx, "StoredDirectDMV2Outgoing")
	})

	seen := func(t *testing.T, svc *Service, from string) protocol.Frame {
		t.Helper()
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		item := receiptFrame(protocol.DeliveryReceipt{
			MessageID: id, Sender: from, Recipient: svc.identity.Address,
			Status: protocol.ReceiptStatusSeen, DeliveredAt: time.Now().UTC(),
		})
		return protocol.Frame{Type: "push_delivery_receipt", Recipient: svc.identity.Address, Receipt: &item}
	}

	t.Run("listener seen", func(t *testing.T) {
		svc, store := newDMV2ContextService(t)
		peer, _ := sessionv2test.NewProvenPeer(t)
		connID := legacyInboundConn(t, svc, netcore.ConnID(92), &net.TCPAddr{IP: net.ParseIP("10.0.0.32"), Port: 40032}, peer.Identity)
		svc.handleInboundPushDeliveryReceipt(connID, seen(t, svc, peer.Identity.String()))
		assertStoreCallsUnder(t, store.calls(), svc.runCtx, "the listener's seen receipt")
	})

	t.Run("dialer seen", func(t *testing.T) {
		svc, store := newDMV2ContextService(t)
		peer, _ := sessionv2test.NewProvenPeer(t)
		session := legacyOutboundSession(legacyAttackerAddress, peer.Identity)
		svc.dispatchPeerSessionFrame(session.address, session, seen(t, svc, peer.Identity.String()))
		assertStoreCallsUnder(t, store.calls(), svc.runCtx, "the dialer's seen receipt")
	})
}
