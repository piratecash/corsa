package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// dm_router_terminal_status_test.go is the author's side of the terminal
// statuses an authenticated signal sets (docs/protocol/layered-encryption.md,
// "Terminal status"): layer_rejected settles one message, a decrypt_failed
// without an outer-layer outcome settles every layered message to the
// contact and marks it downgraded. Each settled message has its delivery
// stopped before the settlement is announced, and nothing puts it on the
// wire again — not the delivery retry, not the queue, not decrypt recovery.

// terminalEvents is what a settlement announced, in order, together with the
// stops the node was asked for: a stop must come before its announcement.
type terminalEvents struct {
	mu    sync.Mutex
	steps []string
}

func (e *terminalEvents) add(step string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.steps = append(e.steps, step)
}

func (e *terminalEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.steps...)
}

// observeTerminalStatus replaces the router's node with a mock that records
// every stop, and records every message.undeliverable the router publishes.
func observeTerminalStatus(t *testing.T, router *DMRouter) (*terminalEvents, *MockOutgoingDeliveryStopper) {
	t.Helper()
	events := &terminalEvents{}
	stopper := NewMockOutgoingDeliveryStopper(t)
	router.deliveryStopper = stopper
	delivered := make(chan struct{}, 64)
	router.eventBus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) {
		events.add("event:" + event.Ref.ID + ":" + event.Reason.String())
		delivered <- struct{}{}
	})
	t.Cleanup(func() { router.eventBus.Shutdown() })
	return events, stopper
}

func expectStops(stopper *MockOutgoingDeliveryStopper, events *terminalEvents, reason domain.UndeliverableReason, refs ...domain.MessageRef) {
	for _, ref := range refs {
		stopper.EXPECT().StopOutgoingDelivery(mock.Anything, ref, reason).RunAndReturn(
			func(_ context.Context, ref domain.MessageRef, reason domain.UndeliverableReason) (node.StopOutgoingDeliveryResult, error) {
				events.add("stop:" + ref.ID + ":" + reason.String())
				return node.StopOutgoingDeliveryResult{RetryStopped: true}, nil
			}).Once()
	}
}

// waitForSteps waits until the bus has handed over every announcement.
func waitForSteps(t *testing.T, events *terminalEvents, want []string) {
	t.Helper()
	waitUntil(t, "the settlement's stops and announcements", func() bool { return len(events.list()) >= len(want) })
	got := events.list()
	if len(got) != len(want) {
		t.Fatalf("steps = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("steps = %v, want %v", got, want)
		}
	}
}

func ownRefForTest(author, recipient *identity.Identity, id string) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: id, Sender: author.Address, Recipient: recipient.Address}
}

func rowForTest(t *testing.T, store *chatlog.Store, ref domain.MessageRef) chatlog.Entry {
	t.Helper()
	entry, found, err := store.EntryByRef(context.Background(), ref)
	if err != nil || !found {
		t.Fatalf("read %s: found=%v err=%v", ref.ID, found, err)
	}
	return entry
}

func requireTerminal(t *testing.T, store *chatlog.Store, ref domain.MessageRef, want domain.UndeliverableReason) {
	t.Helper()
	entry := rowForTest(t, store, ref)
	reason, named, err := chatlog.UndeliverableReasonFromMetadata(entry.Metadata)
	if entry.DeliveryStatus != domain.DeliveryStatusUndeliverable || err != nil || !named || reason != want {
		t.Fatalf("%s = %s, reason %v (%v, %v); want undeliverable(%s)", ref.ID, entry.DeliveryStatus, reason, named, err, want)
	}
}

func requireStatus(t *testing.T, store *chatlog.Store, ref domain.MessageRef, want domain.DeliveryStatus) {
	t.Helper()
	if got := rowForTest(t, store, ref).DeliveryStatus; got != want {
		t.Fatalf("%s = %s, want %s", ref.ID, got, want)
	}
}

// TestLayerRejectedSettlesTheMessageAndStopsItsDelivery: an accepted
// layer_rejected settles its message undeliverable(layer_rejected), stops
// its delivery and only then announces it, and the bubble shows it. The
// notice repeated — the recipient renotices every retry it saw — changes
// nothing more.
func TestLayerRejectedSettlesTheMessageAndStopsItsDelivery(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	ref := ownRefForTest(f.author, f.recipient, f.layeredID)
	expectStops(stopper, events, domain.UndeliverableLayerRejected, ref)
	recipient := domain.PeerIdentityFromWire(f.recipient.Address)
	f.router.cache.Load(recipient, []DirectMessage{{ID: f.layeredID, Sender: domain.PeerIdentityFromWire(f.author.Address), Recipient: recipient, ReceiptStatus: string(domain.DeliveryStatusSent)}}, 0)

	f.router.handleInboundLayerRejected(recipient, layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))

	requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableLayerRejected)
	waitForSteps(t, events, []string{"stop:" + f.layeredID + ":layer_rejected", "event:" + f.layeredID + ":layer_rejected"})
	if shown := f.router.cache.Messages(); len(shown) != 1 || shown[0].ReceiptStatus != string(domain.DeliveryStatusUndeliverable) {
		t.Fatalf("bubble = %+v, want undeliverable", shown)
	}

	f.router.handleInboundLayerRejected(recipient, layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))
	time.Sleep(50 * time.Millisecond)
	if got := events.list(); len(got) != 2 {
		t.Fatalf("a repeated notice did more: %v", got)
	}
	requireStatus(t, f.client.chatLog, ownRefForTest(f.author, f.recipient, f.classicID), domain.DeliveryStatusSent)
}

// TestForeignLayerRejectedChangesNothing is §14 "A foreign layer_rejected":
// a notice from a node that is not the message's recipient, or naming
// another envelope under the id, is refused with a warning and settles,
// stops and announces nothing.
func TestForeignLayerRejectedChangesNothing(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	events, _ := observeTerminalStatus(t, f.router)
	foreignFP := f.layeredFP
	foreignFP[0] ^= 0xFF
	for name, sender := range map[string]domain.PeerIdentity{
		"from a stranger":        domain.PeerIdentityFromWire(f.stranger.Address),
		"from the recipient":     domain.PeerIdentityFromWire(f.recipient.Address),
		"from the author itself": domain.PeerIdentityFromWire(f.author.Address),
	} {
		fp := f.layeredFP
		if name == "from the recipient" {
			fp = foreignFP
		}
		f.router.handleInboundLayerRejected(sender, layerRejectedPayloadForTest(t, f.layeredID, fp))
	}
	time.Sleep(50 * time.Millisecond)
	requireStatus(t, f.client.chatLog, ownRefForTest(f.author, f.recipient, f.layeredID), domain.DeliveryStatusSent)
	if got := events.list(); len(got) != 0 {
		t.Fatalf("a foreign notice settled something: %v", got)
	}
	if accepted, refused := layerRejectionCountsForTest(f.router); accepted != 0 || refused != 3 {
		t.Fatalf("accepted %d, refused %d; want every foreign notice refused", accepted, refused)
	}
}

// TestLostLayerRejectedIsSettledByTheRenotice is §14 "A lost layer_rejected":
// until a notice arrives the message stays sent and its delivery is not
// stopped, so the author's retries keep reaching the recipient, which
// renotices each of them. The first notice that arrives settles it.
func TestLostLayerRejectedIsSettledByTheRenotice(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	ref := ownRefForTest(f.author, f.recipient, f.layeredID)

	// The first notice is lost on the way: nothing arrives. The message is
	// still one the node reseeds its retries from after a restart.
	requireStatus(t, f.client.chatLog, ref, domain.DeliveryStatusSent)
	if !undeliveredOutgoingHas(t, f.client, ref) {
		t.Fatal("a message waiting for its notice is not retried")
	}

	expectStops(stopper, events, domain.UndeliverableLayerRejected, ref)
	f.router.handleInboundLayerRejected(domain.PeerIdentityFromWire(f.recipient.Address), layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))

	requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableLayerRejected)
	waitForSteps(t, events, []string{"stop:" + f.layeredID + ":layer_rejected", "event:" + f.layeredID + ":layer_rejected"})
}

func undeliveredOutgoingHas(t *testing.T, client *DesktopClient, ref domain.MessageRef) bool {
	t.Helper()
	rows, err := client.store.UndeliveredOutgoing()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if string(row.Envelope.ID) == ref.ID && row.Envelope.Recipient == ref.Recipient {
			return true
		}
	}
	return false
}

// TestNoFrameAfterTheTerminalStatus is §14 "After a terminal status" on the
// author's three paths that could put a message on the wire again: the
// node's delivery retry is stopped by the settlement itself; the durable
// retry the node reseeds after a restart no longer finds the row; and decrypt
// recovery neither admits a re-send of it nor sends one already queued.
func TestNoFrameAfterTheTerminalStatus(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	ref := ownRefForTest(f.author, f.recipient, f.layeredID)
	expectStops(stopper, events, domain.UndeliverableLayerRejected, ref)
	f.router.handleInboundLayerRejected(domain.PeerIdentityFromWire(f.recipient.Address), layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))
	waitForSteps(t, events, []string{"stop:" + f.layeredID + ":layer_rejected", "event:" + f.layeredID + ":layer_rejected"})

	// The queue the node reseeds its retries from after a restart.
	if undeliveredOutgoingHas(t, f.client, ref) {
		t.Fatal("a settled message is retried after a restart")
	}

	// Decrypt recovery: a notice that would otherwise be answered with a
	// re-send under the layer is not, and a re-send queued before the
	// settlement retires without a send.
	outerOpened, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(f.layeredID), LayerOutcome: domain.LayerOpenOuterOpened})
	if err != nil {
		t.Fatal(err)
	}
	f.router.handleInboundDecryptFailed(f.recipient.Address, outerOpened)
	if _, intact, err := f.client.chatLog.ResendIntentByRoot(context.Background(), f.layeredID); err != nil || intact {
		t.Fatalf("a settled message was admitted for a re-send: intact=%v err=%v", intact, err)
	}
	replacementID := testUUID(0xF7)
	admitTestResendIntent(t, f.client.chatLog, chatlog.ResendIntent{
		Root: f.layeredID, OriginalID: f.layeredID, Peer: f.recipient.Address, ReplacementID: replacementID, CreatedAt: time.Now().UTC(),
	})
	root := f.router.recovery.resendRef(f.recipient.Address, f.layeredID)
	f.router.recovery.mu.Lock()
	f.router.recovery.pendingResends[root] = recoveryResend{originalID: f.layeredID, peer: f.recipient.Address, replacementID: replacementID}
	f.router.recovery.proofs[recoveryProofKey{peer: f.recipient.Address, scope: f.layeredID}] = recoveryProofRequest{resolutionID: "r-settled", granted: true}
	f.router.recovery.mu.Unlock()
	f.router.recovery.tryResend(root)
	if _, found, err := f.client.chatLog.EntryByRef(context.Background(), ownRefForTest(f.author, f.recipient, replacementID)); err != nil || found {
		t.Fatalf("a re-send of a settled message was made: found=%v err=%v", found, err)
	}
	if _, intact, err := f.client.chatLog.ResendIntentByRoot(context.Background(), f.layeredID); err != nil || intact {
		t.Fatalf("the queued re-send of a settled message survived: intact=%v err=%v", intact, err)
	}
	requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableLayerRejected)
}

// rollbackFixture is alice with messages to bob, whose layer she knows:
// two layered messages still sent, one bob confirmed, one classic one sent
// before he had the layer, and one layered message to somebody else.
type rollbackFixture struct {
	router                                    *DMRouter
	client                                    *DesktopClient
	alice, bob, carol                         *identity.Identity
	sentA, sentB, confirmed, classic, toCarol domain.MessageRef
}

func newRollbackFixture(t *testing.T) rollbackFixture {
	t.Helper()
	router, client, alice := newRecoveryRouter(t)
	bob, carol := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	importContactForTest(t, client, bob)
	importContactForTest(t, client, carol)
	knowContactLayer(t, client, bob)
	f := rollbackFixture{router: router, client: client, alice: alice, bob: bob, carol: carol,
		sentA: ownRefForTest(alice, bob, testUUID(0xA1)), sentB: ownRefForTest(alice, bob, testUUID(0xA2)),
		confirmed: ownRefForTest(alice, bob, testUUID(0xA3)), classic: ownRefForTest(alice, bob, testUUID(0xA4)),
		toCarol: ownRefForTest(alice, carol, testUUID(0xA5))}
	self := domain.PeerIdentityFromWire(alice.Address)
	layered, err := chatlog.AppendReceiptSignatureMetadata("", domain.ReceiptSignatureLayeredStrict)
	if err != nil {
		t.Fatal(err)
	}
	classicPolicy, err := chatlog.AppendReceiptSignatureMetadata("", domain.ReceiptSignatureNegotiated)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-time.Hour)
	for i, row := range []struct {
		ref      domain.MessageRef
		to       *identity.Identity
		metadata string
	}{
		{f.sentA, bob, layered}, {f.sentB, bob, layered}, {f.confirmed, bob, layered},
		{f.classic, bob, classicPolicy}, {f.toCarol, carol, layered},
	} {
		body := sealLayeredForServiceTest(t, alice, row.to, identity.BoxPublicKeyBase64(row.to.BoxPublicKey), row.ref.ID, "message")
		if err := client.chatLog.Append(context.Background(), "dm", self, chatlog.Entry{
			ID: row.ref.ID, Sender: alice.Address, Recipient: row.to.Address, Body: body,
			CreatedAt: at.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano), Metadata: row.metadata,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.chatLog.UpdateStatusRef(context.Background(), f.confirmed, domain.DeliveryStatusDelivered); err != nil {
		t.Fatal(err)
	}
	return f
}

func oldBuildDecryptFailedForTest(id domain.MessageRef) string {
	// A build that predates the outer layer states no outcome at all.
	return `{"message_id":"` + id.ID + `"}`
}

// TestBobRollsBackWithSeveralMessagesSent is §14 "Bob rolls back, N ≥ 2": an
// authenticated decrypt_failed without an outer-layer outcome about one of
// alice's layered messages settles every layered message to bob still sent
// undeliverable(unreadable_by_recipient), stops each one's delivery before
// announcing it, and marks bob downgraded. The message bob confirmed keeps
// its status; a classic message and a message to somebody else are left
// alone. A repeat of the notice changes nothing more.
func TestBobRollsBackWithSeveralMessagesSent(t *testing.T) {
	t.Parallel()
	f := newRollbackFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	expectStops(stopper, events, domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)

	f.router.handleInboundDecryptFailed(f.bob.Address, oldBuildDecryptFailedForTest(f.sentA))

	for _, ref := range []domain.MessageRef{f.sentA, f.sentB} {
		requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableUnreadableByRecipient)
	}
	requireStatus(t, f.client.chatLog, f.confirmed, domain.DeliveryStatusDelivered)
	requireStatus(t, f.client.chatLog, f.classic, domain.DeliveryStatusSent)
	requireStatus(t, f.client.chatLog, f.toCarol, domain.DeliveryStatusSent)
	waitUntil(t, "both settlements announced", func() bool { return len(events.list()) >= 4 })
	requireEachStopBeforeItsEvent(t, events.list(), domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)

	stored, err := f.client.layerRequirements.Load(context.Background(), clientLayerKey(t, f.client, domain.PeerIdentityFromWire(f.bob.Address)))
	if err != nil {
		t.Fatal(err)
	}
	if _, downgraded := stored.Downgraded.Get(); !downgraded {
		t.Fatalf("bob is not marked downgraded: %+v", stored)
	}
	if _, required := stored.Standing.Required(); !required {
		t.Fatalf("the downgrade released the requirement: %+v", stored.Standing)
	}

	f.router.handleInboundDecryptFailed(f.bob.Address, oldBuildDecryptFailedForTest(f.sentB))
	time.Sleep(50 * time.Millisecond)
	if got := events.list(); len(got) != 4 {
		t.Fatalf("a repeated notice did more: %v", got)
	}
}

func requireEachStopBeforeItsEvent(t *testing.T, steps []string, reason domain.UndeliverableReason, refs ...domain.MessageRef) {
	t.Helper()
	position := make(map[string]int, len(steps))
	for i, step := range steps {
		position[step] = i
	}
	for _, ref := range refs {
		stop, stopped := position["stop:"+ref.ID+":"+reason.String()]
		event, announced := position["event:"+ref.ID+":"+reason.String()]
		if !stopped || !announced || stop > event {
			t.Fatalf("steps %v: %s must be stopped, then announced", steps, ref.ID)
		}
	}
}

// TestLateUnreadableNoticeAboutAConfirmedMessage: a decrypt_failed without
// an outer-layer outcome about a message bob already confirmed does not
// lower its status — it only marks the row — while the layered messages
// still sent are settled and bob is marked downgraded as for any such notice.
func TestLateUnreadableNoticeAboutAConfirmedMessage(t *testing.T) {
	t.Parallel()
	f := newRollbackFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	expectStops(stopper, events, domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)

	f.router.handleInboundDecryptFailed(f.bob.Address, oldBuildDecryptFailedForTest(f.confirmed))

	confirmed := rowForTest(t, f.client.chatLog, f.confirmed)
	if confirmed.DeliveryStatus != domain.DeliveryStatusDelivered {
		t.Fatalf("a late notice lowered a confirmed message to %s", confirmed.DeliveryStatus)
	}
	if reported, err := chatlog.UnreadableReportedFromMetadata(confirmed.Metadata); err != nil || !reported {
		t.Fatalf("the confirmed message carries no mark of the late notice: %v, %v", reported, err)
	}
	for _, ref := range []domain.MessageRef{f.sentA, f.sentB} {
		requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableUnreadableByRecipient)
	}
	waitUntil(t, "both settlements announced", func() bool { return len(events.list()) >= 4 })
}

// TestNextMessageAfterTheRollbackFollowsThePolicy: once bob is downgraded,
// the next message to him is not sealed under the layer he cannot read: it
// is held under either policy, and only prefer_layered offers sending it
// without the layer.
func TestNextMessageAfterTheRollbackFollowsThePolicy(t *testing.T) {
	t.Parallel()
	f := newRollbackFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	expectStops(stopper, events, domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)
	f.router.handleInboundDecryptFailed(f.bob.Address, oldBuildDecryptFailedForTest(f.sentA))
	waitUntil(t, "both settlements announced", func() bool { return len(events.list()) >= 4 })

	bob := domain.PeerIdentityFromWire(f.bob.Address)
	stored, err := f.client.layerRequirements.Load(context.Background(), clientLayerKey(t, f.client, bob))
	if err != nil {
		t.Fatal(err)
	}
	for policy, classicOffered := range map[domain.DMProtectionPolicy]bool{
		domain.DMProtectionPreferLayered:  true,
		domain.DMProtectionRequireLayered: false,
	} {
		decision, err := decideProtection(stored, protectionSignals{now: time.Now().UTC(), keyChannel: layerKeyChannelAvailable}, policy)
		if err != nil {
			t.Fatal(err)
		}
		reason, held := decision.hold.Get()
		if decision.action != protectionHold || !held || reason != holdContactDowngraded || decision.classicOffered != classicOffered {
			t.Fatalf("%s: decision = %+v; want held as downgraded, classic offered %v", policy, decision, classicOffered)
		}
	}

	sent, err := f.client.SendDirectMessage(context.Background(), bob, domain.OutgoingDM{Body: "after the rollback"})
	if err != nil {
		t.Fatalf("send after the rollback: %v", err)
	}
	if sent.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("the next message went out as %s; want it held", sent.ReceiptStatus)
	}
}

// TestUnreadableNoticeAboutAnotherOutcomeSettlesNothing: only the outcome a
// build without the layer states — none — is the contact downgrading. A
// notice stating that the outer layer was not even there (not_layered) about
// a layered message settles nothing and marks nothing.
func TestUnreadableNoticeAboutAnotherOutcomeSettlesNothing(t *testing.T) {
	t.Parallel()
	f := newRollbackFixture(t)
	events, _ := observeTerminalStatus(t, f.router)
	notice, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(f.sentA.ID), LayerOutcome: domain.LayerOpenNotLayered})
	if err != nil {
		t.Fatal(err)
	}
	f.router.handleInboundDecryptFailed(f.bob.Address, notice)
	time.Sleep(50 * time.Millisecond)
	requireStatus(t, f.client.chatLog, f.sentA, domain.DeliveryStatusSent)
	if got := events.list(); len(got) != 0 {
		t.Fatalf("settled: %v", got)
	}
	stored, err := f.client.layerRequirements.Load(context.Background(), clientLayerKey(t, f.client, domain.PeerIdentityFromWire(f.bob.Address)))
	if err != nil {
		t.Fatal(err)
	}
	if stored.Downgraded.Present() {
		t.Fatal("bob was marked downgraded by a notice that is not about the layer")
	}
}

// TestBobRollsBackOverTheWire is the rollback as two running nodes see it:
// alice has two layered messages to bob still sent; bob's build no longer
// reads the layer and answers with the decrypt_failed such a build sends —
// no outer-layer outcome — over the wire. Alice's node hands it up, her
// router settles both messages undeliverable(unreadable_by_recipient) with
// her real node stopping their delivery, announces them on the node's bus,
// and marks bob downgraded; the restart reseed no longer finds them.
func TestBobRollsBackOverTheWire(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	addressB := freeLoopbackAddress(t)
	b := startLayerClientNode(t, addressB)
	a := startLayerClientNode(t, freeLoopbackAddress(t), addressB)
	importContact(t, a.DesktopClient, b.id)
	importContact(t, b.DesktopClient, a.id)
	knowContactLayer(t, a.DesktopClient, b.id)
	waitForSession(t, a, b.Address())

	alice := newRouterForTest(t, a.DesktopClient, DMRouterOpts{EventBus: a.bus})
	announced := make(chan ebus.MessageUndeliverable, 8)
	a.bus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) { announced <- event })

	layered, err := chatlog.AppendReceiptSignatureMetadata("", domain.ReceiptSignatureLayeredStrict)
	if err != nil {
		t.Fatal(err)
	}
	refs := []domain.MessageRef{ownRefForTest(a.id, b.id, testUUID(0xB1)), ownRefForTest(a.id, b.id, testUUID(0xB2))}
	for i, ref := range refs {
		body := sealLayeredForServiceTest(t, a.id, b.id, identity.BoxPublicKeyBase64(b.id.BoxPublicKey), ref.ID, "before the rollback")
		if err := a.chatLog.Append(ctx, "dm", a.Address(), chatlog.Entry{
			ID: ref.ID, Sender: a.id.Address, Recipient: b.id.Address, Body: body, Metadata: layered,
			CreatedAt: time.Now().UTC().Add(time.Duration(i-10) * time.Second).Format(time.RFC3339Nano),
		}); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := b.dm.SendControlMessage(ctx, a.Address(), domain.DMCommandDecryptFailed, oldBuildDecryptFailedForTest(refs[0])); err != nil {
		t.Fatalf("bob's notice: %v", err)
	}
	alice.onControlMessage(awaitControlDM(t, a))

	for _, ref := range refs {
		requireTerminal(t, a.chatLog, ref, domain.UndeliverableUnreadableByRecipient)
		if undeliveredOutgoingHas(t, a.DesktopClient, ref) {
			t.Fatalf("%s is still reseeded for delivery", ref.ID)
		}
	}
	seen := map[string]bool{}
	for len(seen) < len(refs) {
		select {
		case event := <-announced:
			if event.Reason != domain.UndeliverableUnreadableByRecipient {
				t.Fatalf("announced %+v", event)
			}
			seen[event.Ref.ID] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("announced only %v", seen)
		}
	}
	stored, err := a.layerRequirements.Load(ctx, clientLayerKey(t, a.DesktopClient, b.Address()))
	if err != nil {
		t.Fatal(err)
	}
	if !stored.Downgraded.Present() {
		t.Fatalf("bob is not marked downgraded: %+v", stored)
	}
}

// TestLateSignedReceiptReachesTheBubble: a message settled
// undeliverable(no_signed_receipt) is the one terminal status a signed
// receipt can still end; the store moves it to delivered, and the bubble,
// which a receipt alone never moves out of undeliverable, follows the store.
// A confirming receipt the store refused leaves the bubble undeliverable.
func TestLateSignedReceiptReachesTheBubble(t *testing.T) {
	c := newStoredConversation(t)
	me := domain.PeerIdentityFromWire(c.me.Address)
	appendIncomingSealed(t, c.client, c.me, c.sender, "restored", c.at(0), domain.DeliveryStatusDelivered)
	appendIncomingSealed(t, c.client, c.me, c.sender, "still-settled", c.at(1), domain.DeliveryStatusSent)
	if _, err := c.client.chatLog.MarkUndeliverable(context.Background(), domain.MessageRef{Topic: "dm", ID: "still-settled", Sender: c.me.Address, Recipient: c.sender.Address},
		domain.DeliveryStatusSent, domain.UndeliverableLayerRejected); err != nil {
		t.Fatal(err)
	}
	shown := func(id string, minute int) DirectMessage {
		return DirectMessage{ID: id, Sender: me, Recipient: c.peer, Body: id, Timestamp: c.at(minute), ReceiptStatus: string(domain.DeliveryStatusUndeliverable)}
	}
	c.openWith(shown("restored", 0), shown("still-settled", 1))

	for _, id := range []string{"restored", "still-settled"} {
		c.r.onReceiptUpdate(protocol.LocalChangeEvent{
			Type: protocol.LocalChangeReceiptUpdate, MessageID: id,
			Sender: c.sender.Address, Recipient: c.me.Address,
			Status: string(domain.DeliveryStatusDelivered), DeliveredAt: c.at(5),
		})
	}
	bubble := func(id string) string {
		for _, msg := range c.r.cache.Messages() {
			if msg.ID == id {
				return msg.ReceiptStatus
			}
		}
		return "missing"
	}
	if !pollCondition(3*time.Second, func() bool { return bubble("restored") == string(domain.DeliveryStatusDelivered) }) {
		t.Fatalf("the restored message still shows %q", bubble("restored"))
	}
	settle(t, c.r)
	if got := bubble("still-settled"); got != string(domain.DeliveryStatusUndeliverable) {
		t.Fatalf("a refused receipt moved the bubble to %q", got)
	}
}

// TestFailedStopStillAnnouncesTheSettlement: the status is stored before the
// stop, so a stop the node fails is logged and the settlement is still
// announced — the row is the truth, and it no longer feeds the node's retries
// after a restart.
func TestFailedStopStillAnnouncesTheSettlement(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	ref := ownRefForTest(f.author, f.recipient, f.layeredID)
	stopper.EXPECT().StopOutgoingDelivery(mock.Anything, ref, domain.UndeliverableLayerRejected).
		Return(node.StopOutgoingDeliveryResult{}, errors.New("node refused the stop")).Once()

	f.router.handleInboundLayerRejected(domain.PeerIdentityFromWire(f.recipient.Address), layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))

	requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableLayerRejected)
	waitForSteps(t, events, []string{"event:" + f.layeredID + ":layer_rejected"})
	if undeliveredOutgoingHas(t, f.client, ref) {
		t.Fatal("a settled message is retried after a restart")
	}
}
