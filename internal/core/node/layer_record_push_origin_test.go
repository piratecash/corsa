package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
)

// layer_record_push_origin_test.go covers the origin VerifiedRecord states
// for a record the contact pushed itself (docs/protocol/layered-encryption.md,
// "Contact layer requirement"): push_identity over the contact's own session
// is the contact's live answer, so the stored record is stated as answered
// live at the moment of the push — and only while it is that pushed record.
// A record from any other holder states no live answer.

// pushTestHandler is the node's push_identity handler at a fixed moment.
func pushTestHandler(svc *Service, at *time.Time) *pushIdentityHandler {
	return &pushIdentityHandler{
		svc: svc, network: testRecordStoreNetwork,
		clock:          func() time.Time { return *at },
		lastAcceptedAt: map[pushSessionKey]time.Time{},
		violationAt:    map[pushSessionKey]time.Time{},
	}
}

func pushOwnRecord(t *testing.T, handler *pushIdentityHandler, svc *Service, owner *identity.Identity, seq domain.IdentityRecordSeq) {
	t.Helper()
	// Each push gets its own rate-limit slot; the limiter is covered on its
	// own.
	handler.lastAcceptedAt = map[pushSessionKey]time.Time{}
	record, _ := issueTestRecord(t, owner, seq, true)
	delivery, payload := newPushDelivery(t, svc, owner, domain.PeerIdentityFromWire(owner.Address), record)
	if result := handler.Handle(context.Background(), delivery, payload); result.Outcome() != datagram.HandlerAccepted {
		t.Fatalf("push of seq %d: %s", seq, result.Outcome())
	}
}

func TestVerifiedRecordStatesThePushOverTheContactsOwnSession(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, true)
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	pushedAt := time.Unix(1_800_000_000, 0).UTC()
	handler := pushTestHandler(svc, &pushedAt)

	pushOwnRecord(t, handler, svc, contact, 2)
	view, found := svc.VerifiedRecord(testRecordStoreNetwork, peer)
	if !found || view.Seq != 2 {
		t.Fatalf("the pushed record is not stored: %+v, %v", view, found)
	}
	if !view.LiveAnswer.Valid() || !view.LiveAnswer.Time().Equal(pushedAt) {
		t.Fatalf("the contact's own push is stated as %v, want answered live at %v", view.LiveAnswer, pushedAt)
	}

	// The same record pushed again — every new session pushes it — moves
	// the moment of the live answer.
	pushedAt = pushedAt.Add(time.Hour)
	pushOwnRecord(t, handler, svc, contact, 2)
	if view, _ := svc.VerifiedRecord(testRecordStoreNetwork, peer); !view.LiveAnswer.Valid() || !view.LiveAnswer.Time().Equal(pushedAt) {
		t.Fatalf("a repeated push is stated as %v, want answered live at %v", view.LiveAnswer, pushedAt)
	}

	// A newer record from another holder replaces the pushed one; the
	// stored record is then not the contact's own statement.
	relayed, relayedBody := issueTestRecord(t, contact, 3, true)
	if _, err := svc.importVerifiedIdentityRecord(testRecordStoreNetwork, relayed, relayedBody); err != nil {
		t.Fatal(err)
	}
	if view, _ := svc.VerifiedRecord(testRecordStoreNetwork, peer); view.Seq != 3 || view.LiveAnswer.Valid() {
		t.Fatalf("a record from another holder = %+v, want seq 3 with no live answer", view)
	}

	// An older push does not replace the stored record, and does not make
	// the stored record live either.
	pushOwnRecord(t, handler, svc, contact, 2)
	if view, _ := svc.VerifiedRecord(testRecordStoreNetwork, peer); view.Seq != 3 || view.LiveAnswer.Valid() {
		t.Fatalf("after a stale push = %+v, want seq 3 with no live answer", view)
	}
}

// TestPushOfAContactsRecordIsAnnounced: the service learns that a contact
// pushed its record from the bus, and reads what it says from VerifiedRecord;
// a push the trust store refused as stale is not announced.
func TestPushOfAContactsRecordIsAnnounced(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, true)
	bus := ebus.New()
	t.Cleanup(bus.Shutdown)
	svc.eventBus = bus
	pushed := make(chan domain.PeerIdentity, 4)
	bus.Subscribe(ebus.TopicIdentityRecordPushed, func(peer domain.PeerIdentity) { pushed <- peer })
	contact := mustGenerateIdentity(t)
	at := time.Unix(1_800_000_000, 0).UTC()
	handler := pushTestHandler(svc, &at)

	pushOwnRecord(t, handler, svc, contact, 2)
	select {
	case peer := <-pushed:
		if peer != domain.PeerIdentityFromWire(contact.Address) {
			t.Fatalf("announced %s", peer)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the push was not announced")
	}

	pushOwnRecord(t, handler, svc, contact, 1)
	select {
	case peer := <-pushed:
		t.Fatalf("a stale push was announced for %s", peer)
	case <-time.After(200 * time.Millisecond):
	}
}
