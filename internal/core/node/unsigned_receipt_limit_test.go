package node

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// unsigned_receipt_limit_test.go pins the node's half of the limit on
// unsigned receipts (no_signed_receipt): where an unsigned delivered for a
// layered message is refused by its policy, the node reports it to the store
// with the delivery clock's time, and once the store answers that the limit
// settled the message, the node stops its delivery and only then announces
// it. The limit itself — what counts and when it is reached — is the domain
// tally's and the chatlog's, tested there; the store here plays it on the
// same tally, so the node sees the answers the real store gives.

// fakeDeliveryClock is a delivery clock a test moves by hand.
type fakeDeliveryClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeDeliveryClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeDeliveryClock) set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = at
}

// unsignedLimitFixture is a node holding one of its own layered messages for
// delivery, with a store that answers the limit on the domain tally.
type limitReceiptStore struct {
	*MockMessageStore
	body string
}

func (s limitReceiptStore) LayeredReceiptBody(context.Context, domain.MessageRef) (string, error) {
	return s.body, nil
}

type unsignedLimitFixture struct {
	svc       *Service
	bus       *ebus.Bus
	clock     *fakeDeliveryClock
	recipient *identity.Identity
	ref       domain.MessageRef
	store     *MockMessageStore

	mu       sync.Mutex
	tally    domain.UnsignedDeliveredTally
	settled  bool
	reported []time.Time
}

func newUnsignedLimitFixture(t *testing.T) *unsignedLimitFixture {
	t.Helper()
	id := mustGenerateIdentity(t)
	bus := ebus.New()
	svc := NewService(config.Node{
		ListenAddress:     "127.0.0.1:64646",
		TrustStorePath:    filepath.Join(t.TempDir(), "trust.json"),
		Type:              config.NodeTypeFull,
		AllowPrivatePeers: true,
	}, id, bus)
	t.Cleanup(svc.WaitBackground)

	f := &unsignedLimitFixture{
		svc:       svc,
		bus:       bus,
		clock:     &fakeDeliveryClock{now: time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)},
		recipient: mustGenerateIdentity(t),
		tally:     domain.NewUnsignedDeliveredTally(),
	}
	svc.deliveryClock = f.clock.Now

	messageID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	f.ref = domain.MessageRef{Topic: "dm", ID: string(messageID), Sender: svc.Address(), Recipient: f.recipient.Address}
	createdAt := f.clock.Now()
	envelope := protocol.Envelope{
		ID: messageID, Topic: "dm", Sender: f.ref.Sender, Recipient: f.ref.Recipient, CreatedAt: createdAt,
		ReceiptSignature: domain.ReceiptSignatureLayeredStrict,
		Payload:          []byte(sealLayeredDMForTest(t, svc.identity, f.recipient, f.ref, "pending delivery", createdAt)),
	}
	svc.deliveryMu.Lock()
	svc.registerAwaitingDeliveredLocked(envelope, createdAt, false)
	svc.deliveryMu.Unlock()

	f.store = NewMockMessageStore(t)
	f.store.EXPECT().ReceiptSignaturePolicy(mock.Anything, f.ref).Return(domain.ReceiptSignatureLayeredStrict, nil).Maybe()
	f.store.EXPECT().RecordUnsignedDelivered(mock.Anything, f.ref, mock.Anything).RunAndReturn(f.recordUnsignedDelivered).Maybe()
	svc.RegisterMessageStore(limitReceiptStore{f.store, string(envelope.Payload)})
	return f
}

// recordUnsignedDelivered answers the way MessageStoreAdapter does: a row no
// longer sent is not counted; at the limit the row is settled once.
func (f *unsignedLimitFixture) recordUnsignedDelivered(_ context.Context, _ domain.MessageRef, at time.Time) (UnsignedDeliveredVerdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reported = append(f.reported, at)
	if f.settled {
		return UnsignedDeliveredNotApplicable, nil
	}
	next, counted := f.tally.Record(at)
	f.tally = next
	switch {
	case next.LimitReached(at):
		f.settled = true
		return UnsignedDeliveredSettled, nil
	case counted:
		return UnsignedDeliveredCounted, nil
	default:
		return UnsignedDeliveredNotCounted, nil
	}
}

func (f *unsignedLimitFixture) reportedAt() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.reported...)
}

func (f *unsignedLimitFixture) stillAwaiting() bool {
	f.svc.deliveryMu.RLock()
	defer f.svc.deliveryMu.RUnlock()
	_, awaiting := f.svc.awaitingDelivered[f.svc.ownMessageIdentity(protocol.MessageID(f.ref.ID), f.ref.Recipient)]
	return awaiting
}

// receiveUnsignedDelivered delivers one unsigned delivered from the
// recipient over its own proved session, at the given moment.
func (f *unsignedLimitFixture) receiveUnsignedDelivered(t *testing.T, at time.Time) receiptOutcome {
	t.Helper()
	f.clock.set(at)
	return f.svc.storeDeliveryReceiptFrom(t.Context(), unsignedDeliveredForTest(f.ref, at), nil, provedLegacyDirectForTest)
}

// TestUnsignedDeliveredLimitStopsDeliveryAndThenAnnounces: three counted
// unsigned delivered receipts, at least ten minutes apart and the first a
// day before, settle the message; the delivery stops, and the event comes
// after the stop. A burst within ten minutes counts once, and every receipt
// stays refused: none confirms the message.
func TestUnsignedDeliveredLimitStopsDeliveryAndThenAnnounces(t *testing.T) {
	t.Parallel()
	f := newUnsignedLimitFixture(t)

	announced := make(chan ebus.MessageUndeliverable, 4)
	awaitingAtAnnouncement := make(chan bool, 4)
	f.bus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) {
		awaitingAtAnnouncement <- f.stillAwaiting()
		announced <- event
	})

	first := f.clock.Now()
	steps := []struct {
		at      time.Time
		settles bool
	}{
		{at: first},
		{at: first.Add(time.Minute)},     // a burst: not counted
		{at: first.Add(5 * time.Minute)}, // still the burst
		{at: first.Add(12 * time.Hour)},
		{at: first.Add(23*time.Hour + 50*time.Minute)}, // third counted, a day not yet over
		{at: first.Add(24 * time.Hour), settles: true},
	}
	for i, step := range steps {
		outcome := f.receiveUnsignedDelivered(t, step.at)
		if outcome.stored || outcome.ackable {
			t.Fatalf("step %d: an unsigned delivered confirmed a layered message: %+v", i, outcome)
		}
		if step.settles {
			break
		}
		if !f.stillAwaiting() {
			t.Fatalf("step %d: the delivery stopped before the limit", i)
		}
		select {
		case event := <-announced:
			t.Fatalf("step %d: announced before the limit: %+v", i, event)
		default:
		}
	}

	select {
	case event := <-announced:
		if event.Ref != f.ref || event.Reason != domain.UndeliverableNoSignedReceipt {
			t.Fatalf("announced %+v, want %s settled no_signed_receipt", event, f.ref.ID)
		}
		if <-awaitingAtAnnouncement {
			t.Fatal("the event was published before the delivery stopped")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the settled message was never announced")
	}
	if f.stillAwaiting() {
		t.Fatal("the delivery of the settled message did not stop")
	}

	reported := f.reportedAt()
	if len(reported) != len(steps) {
		t.Fatalf("%d receipts reported to the store, want %d", len(reported), len(steps))
	}
	for i, step := range steps {
		if !reported[i].Equal(step.at) {
			t.Fatalf("receipt %d reported at %s, want the delivery clock's %s", i, reported[i], step.at)
		}
	}

	// A later unsigned receipt finds the row settled: nothing stops twice and
	// nothing is announced again.
	f.receiveUnsignedDelivered(t, first.Add(25*time.Hour))
	select {
	case event := <-announced:
		t.Fatalf("announced twice: %+v", event)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestUnsignedDeliveredLimitIsOnlyForLayeredMessages: a strict message
// refuses an unsigned delivered even over the recipient's proved session,
// but it has no such limit — its retry budget is the only end — and the
// store is not asked: the strict mock fails on any call it was not told to
// expect.
func TestUnsignedDeliveredLimitIsOnlyForLayeredMessages(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient := mustGenerateIdentity(t)
	messageID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(messageID), Sender: svc.Address(), Recipient: recipient.Address}
	store := NewMockMessageStore(t)
	store.EXPECT().ReceiptSignaturePolicy(mock.Anything, ref).Return(domain.ReceiptSignatureStrict, nil)
	svc.RegisterMessageStore(store)
	svc.deliveryMu.Lock()
	svc.sentDMIDs.Add(ref.Key())
	svc.deliveryMu.Unlock()
	if outcome := svc.storeDeliveryReceiptFrom(t.Context(), unsignedDeliveredForTest(ref, time.Now().UTC()), nil, provedLegacyDirectForTest); outcome.stored {
		t.Fatal("an unsigned receipt confirmed a strict message")
	}
}

// TestUnsignedSeenIsNotCountedTowardsTheLimit: the limit counts delivered
// receipts — the answer of a node that stored the message unread.
func TestUnsignedSeenIsNotCountedTowardsTheLimit(t *testing.T) {
	t.Parallel()
	f := newUnsignedLimitFixture(t)
	seen := unsignedDeliveredForTest(f.ref, f.clock.Now())
	seen.Status = protocol.ReceiptStatusSeen
	if outcome := f.svc.storeDeliveryReceiptFrom(t.Context(), seen, nil, provedLegacyDirectForTest); outcome.stored {
		t.Fatal("an unsigned seen confirmed a layered message")
	}
	if reported := f.reportedAt(); len(reported) != 0 {
		t.Fatalf("an unsigned seen was reported to the limit %d times", len(reported))
	}
}

// TestUnprovedUnsignedDeliveredIsNotCounted pins the default chosen for
// what counts: only an unsigned delivered over the recipient's own proved
// session. One without such a session — refused before the policy check, or
// relayed by another node — is anybody's word, and counting it would let a
// stranger settle the message.
func TestUnprovedUnsignedDeliveredIsNotCounted(t *testing.T) {
	t.Parallel()
	f := newUnsignedLimitFixture(t)
	deliveries := map[string]func(protocol.DeliveryReceipt) receiptOutcome{
		"no proved session": func(receipt protocol.DeliveryReceipt) receiptOutcome {
			return f.svc.storePeerDeliveryReceipt(t.Context(), receipt, nil)
		},
		"relayed": func(receipt protocol.DeliveryReceipt) receiptOutcome {
			return f.svc.storeDeliveryReceipt(t.Context(), receipt)
		},
	}
	for name, deliver := range deliveries {
		if outcome := deliver(unsignedDeliveredForTest(f.ref, f.clock.Now())); outcome.stored {
			t.Fatalf("%s: an unproved unsigned receipt confirmed a layered message", name)
		}
	}
	if reported := f.reportedAt(); len(reported) != 0 {
		t.Fatalf("an unproved unsigned receipt was reported to the limit %d times", len(reported))
	}
}

// TestLateSignedReceiptReachesTheStoreAfterTheLimit: a message settled
// no_signed_receipt still takes a signed delivered from its recipient — the
// one way out of that terminal status, which the store applies — and the
// receipt is announced like any other.
func TestLateSignedReceiptReachesTheStoreAfterTheLimit(t *testing.T) {
	t.Parallel()
	f := newUnsignedLimitFixture(t)
	first := f.clock.Now()
	for _, at := range []time.Time{first, first.Add(12 * time.Hour), first.Add(24 * time.Hour)} {
		f.receiveUnsignedDelivered(t, at)
	}
	if f.stillAwaiting() {
		t.Fatal("precondition: the message must be settled and its delivery stopped")
	}

	updated := make(chan protocol.DeliveryReceipt, 1)
	f.store.EXPECT().UpdateDeliveryStatus(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, receipt protocol.DeliveryReceipt) bool {
		updated <- receipt
		return true
	}).Once()
	announced := make(chan protocol.LocalChangeEvent, 1)
	f.bus.Subscribe(ebus.TopicReceiptUpdated, func(event protocol.LocalChangeEvent) { announced <- event })

	signed := unsignedDeliveredForTest(f.ref, first.Add(30*time.Hour).Truncate(time.Second))
	id, _ := confirmedMessageOf(signed)
	fp, err := f.svc.receiptEnvelope(t.Context(), f.ref, domain.ReceiptSignatureLayeredStrict)
	if err != nil {
		t.Fatal(err)
	}
	signed.EnvelopeFingerprint = fp.fingerprint
	signed.Signature, err = protocol.SignDeliveryReceipt(domain.NetworkID(networkName), deliveryMessageRef(id), signed, f.recipient)
	if err != nil {
		t.Fatalf("sign the late receipt: %v", err)
	}
	signed.EnvelopeFingerprint = domain.EnvelopeFingerprint{} // only the signature travels
	signed.SignerPublicKey = identity.PublicKeyBase64(f.recipient.PublicKey)
	if outcome := f.svc.storeDeliveryReceipt(t.Context(), signed); !outcome.stored || !outcome.ackable {
		t.Fatalf("the late signed receipt was not accepted: %+v", outcome)
	}
	select {
	case receipt := <-updated:
		if receipt.Signature == "" || receipt.Status != protocol.ReceiptStatusDelivered {
			t.Fatalf("the store was handed %+v, want the signed delivered", receipt)
		}
	default:
		t.Fatal("the late signed receipt never reached the store")
	}
	select {
	case event := <-announced:
		if event.MessageID != f.ref.ID || event.Status != protocol.ReceiptStatusDelivered {
			t.Fatalf("announced %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the late signed receipt was never announced")
	}
}

// noUnsignedReceiptLimit is embedded by the hand-written MessageStore
// fixtures of tests that never reach the limit: a fixture asked anyway
// answers that the message is not one the limit applies to.
type noUnsignedReceiptLimit struct{}

func (noUnsignedReceiptLimit) RecordUnsignedDelivered(context.Context, domain.MessageRef, time.Time) (UnsignedDeliveredVerdict, error) {
	return UnsignedDeliveredNotApplicable, nil
}
