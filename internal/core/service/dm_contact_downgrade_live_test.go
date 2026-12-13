package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_contact_downgrade_live_test.go is the contact's rollback concluded from
// its live answer (docs/protocol/layered-encryption.md, "Contact layer
// requirement" and "Terminal status"): a record of the contact's own node
// without the layer, at a seq above the requirement's — the answer to a
// lookup, or its push over its own session — marks the contact downgraded
// and settles every layered message to it still sent
// undeliverable(unreadable_by_recipient), on the same path a decrypt_failed
// without an outer-layer outcome takes.

// liveRecordWithoutLayer is the contact's own record without the layer,
// answered live at at.
func liveRecordWithoutLayer(peer domain.PeerIdentity, seq domain.IdentityRecordSeq, at time.Time) domain.VerifiedRecordView {
	return domain.VerifiedRecordView{
		Peer:       peer,
		Seq:        seq,
		LayerKeys:  domain.AbsentRecordLayerKeys(),
		StoredAt:   at,
		LiveAnswer: domain.TimeOf(at),
	}
}

// TestPushedRecordWithoutTheLayerHoldsTheNextMessage: the node holds bob's
// own pushed record without the layer, above the seq his requirement was set
// at. The next message is not sealed under the layer he can no longer read:
// it is held as "contact downgraded", and the downgrade is stored.
func TestPushedRecordWithoutTheLayerHoldsTheNextMessage(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	h.nodeHoldsRecord(h.bobsOldBuildRecord(8))

	sealed, err := h.seal(t.Context(), "after the rollback")
	requirePending(t, sealed, err)
	stored := h.stored(t)
	if downgradedAt, downgraded := stored.Downgraded.Get(); !downgraded || downgradedAt != 8 {
		t.Fatalf("stored downgrade = %v, want at seq 8", stored.Downgraded)
	}
	if _, required := stored.Standing.Required(); !required {
		t.Fatal("the downgrade released the requirement")
	}
	decision, err := decideProtection(stored, protectionSignals{now: h.clock.Now(), keyChannel: layerKeyChannelAvailable}, domain.DMProtectionPreferLayered)
	if err != nil {
		t.Fatal(err)
	}
	requireDecision(t, decision, expectedDecision{action: protectionHold, hold: holdFor(holdContactDowngraded), lookup: lookupNone, classicOffered: true})
}

// TestRecordsThatAreNoRollbackKeepTheLayer: only the contact's own live
// statement, fresh and above the requirement's seq, is a rollback. A
// record of another holder, a push older than a day and a push older than
// the requirement leave the message under both layers.
//
// Characterization: green before the change as well — the gate read no
// stored record of a required contact then; it guards that the new read
// counts nothing else.
func TestRecordsThatAreNoRollbackKeepTheLayer(t *testing.T) {
	t.Parallel()
	for name, record := range map[string]func(h *protectionHarness) domain.VerifiedRecordView{
		"another holder's record": func(h *protectionHarness) domain.VerifiedRecordView {
			view := h.bobsOldBuildRecord(8)
			view.LiveAnswer = domain.OptionalTime{}
			return view
		},
		"a push older than a day": func(h *protectionHarness) domain.VerifiedRecordView {
			return liveRecordWithoutLayer(h.bobPeer(), 8, h.clock.Now().Add(-25*time.Hour))
		},
		"a push below the requirement": func(h *protectionHarness) domain.VerifiedRecordView {
			return h.bobsOldBuildRecord(6)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
			h.requireBobsKnown(t)
			h.nodeHoldsRecord(record(h)).Maybe()

			sealed, err := h.seal(t.Context(), "still two layers")
			if err != nil {
				t.Fatalf("seal: %v", err)
			}
			requireLayered(t, sealed.protection)
			if h.stored(t).Downgraded.Present() {
				t.Fatal("bob was marked downgraded")
			}
		})
	}
}

// startedRollbackRouter is the rollback fixture with its router running, so
// its loops act on what the client rings.
func startedRollbackRouter(t *testing.T) (rollbackFixture, *terminalEvents, *MockOutgoingDeliveryStopper) {
	t.Helper()
	f := newRollbackFixture(t)
	events, stopper := observeTerminalStatus(t, f.router)
	f.router.Start()
	t.Cleanup(func() {
		f.router.StopLoops(2 * time.Second)
		f.router.ShutdownDrain(2 * time.Second)
	})
	return f, events, stopper
}

// TestLiveRollbackSettlesTheLayeredMessagesSent is §14 "Bob rolls back,
// N ≥ 2" concluded from bob's live answer rather than his notice: his own
// record without the layer, above the requirement's seq, as the gate's
// lookup stores it. Every layered message to bob still sent is settled
// undeliverable(unreadable_by_recipient), each stopped before it is
// announced; the message he confirmed, a classic one and a message to
// carol are left alone; nothing reseeds or re-sends a settled message. An
// older copy of his record with the layer does not lift the downgrade, and
// a day without an answer does not either.
func TestLiveRollbackSettlesTheLayeredMessagesSent(t *testing.T) {
	t.Parallel()
	f, events, stopper := startedRollbackRouter(t)
	expectStops(stopper, events, domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)
	gate, err := f.client.protectionGate()
	if err != nil {
		t.Fatal(err)
	}
	bob := domain.PeerIdentityFromWire(f.bob.Address)
	key := clientLayerKey(t, f.client, bob)

	if _, err := gate.resolution.recorder.ApplyVerifiedRecord(context.Background(), key, liveRecordWithoutLayer(bob, 2, time.Now().UTC())); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, "both settlements announced", func() bool { return len(events.list()) >= 4 })
	requireEachStopBeforeItsEvent(t, events.list(), domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)
	for _, ref := range []domain.MessageRef{f.sentA, f.sentB} {
		requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableUnreadableByRecipient)
		if undeliveredOutgoingHas(t, f.client, ref) {
			t.Fatalf("%s is still reseeded for delivery", ref.ID)
		}
	}
	requireStatus(t, f.client.chatLog, f.confirmed, domain.DeliveryStatusDelivered)
	requireStatus(t, f.client.chatLog, f.classic, domain.DeliveryStatusSent)
	requireStatus(t, f.client.chatLog, f.toCarol, domain.DeliveryStatusSent)

	// Decrypt recovery admits no re-send of a settled message.
	outerOpened, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(f.sentA.ID), LayerOutcome: domain.LayerOpenOuterOpened})
	if err != nil {
		t.Fatal(err)
	}
	f.router.handleInboundDecryptFailed(f.bob.Address, outerOpened)
	if _, intact, err := f.client.chatLog.ResendIntentByRoot(context.Background(), f.sentA.ID); err != nil || intact {
		t.Fatalf("a settled message was admitted for a re-send: intact=%v err=%v", intact, err)
	}

	// An older copy of bob's record that still lists the layer.
	if _, err := gate.resolution.recorder.ApplyVerifiedRecord(context.Background(), key, bobsLayerRecordForTest(t, f, 1)); err != nil {
		t.Fatal(err)
	}
	stored, err := f.client.layerRequirements.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if downgradedAt, downgraded := stored.Downgraded.Get(); !downgraded || downgradedAt != 2 {
		t.Fatalf("stored downgrade = %v, want at seq 2", stored.Downgraded)
	}
	decision, err := decideProtection(stored, protectionSignals{now: time.Now().UTC().Add(25 * time.Hour), keyChannel: layerKeyChannelAvailable}, domain.DMProtectionPreferLayered)
	if err != nil {
		t.Fatal(err)
	}
	if reason, held := decision.hold.Get(); decision.action != protectionHold || !held || reason != holdContactDowngraded || !decision.classicOffered {
		t.Fatalf("a day later the decision is %+v; want held as downgraded, classic offered", decision)
	}

	time.Sleep(50 * time.Millisecond)
	if got := events.list(); len(got) != 4 {
		t.Fatalf("more was settled: %v", got)
	}
}

// TestContactsPushSettlesWithoutASend: bob is already stored downgraded
// and two layered messages to him are still sent; his push of his own
// record wakes the settlement — the author does not have to write again.
func TestContactsPushSettlesWithoutASend(t *testing.T) {
	t.Parallel()
	f, events, stopper := startedRollbackRouter(t)
	expectStops(stopper, events, domain.UndeliverableUnreadableByRecipient, f.sentA, f.sentB)
	bob := domain.PeerIdentityFromWire(f.bob.Address)
	// A recorder that tells nobody: the downgrade is stored without waking
	// the router, as by an earlier run.
	if _, err := clientLayerRecorder(f.client).ApplyVerifiedRecord(context.Background(), clientLayerKey(t, f.client, bob), liveRecordWithoutLayer(bob, 2, time.Now().UTC())); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := events.list(); len(got) != 0 {
		t.Fatalf("settled before the push: %v", got)
	}

	ebus.PublishIdentityRecordPushed(f.router.eventBus, bob)

	waitUntil(t, "both settlements announced", func() bool { return len(events.list()) >= 4 })
	for _, ref := range []domain.MessageRef{f.sentA, f.sentB} {
		requireTerminal(t, f.client.chatLog, ref, domain.UndeliverableUnreadableByRecipient)
	}
	requireStatus(t, f.client.chatLog, f.confirmed, domain.DeliveryStatusDelivered)
}

// bobsLayerRecordForTest is bob's record listing his layer key at seq.
func bobsLayerRecordForTest(t *testing.T, f rollbackFixture, seq domain.IdentityRecordSeq) domain.VerifiedRecordView {
	t.Helper()
	key := layerKeyOfForTest(t, f.bob)
	return domain.VerifiedRecordView{
		Peer:      domain.PeerIdentityFromWire(f.bob.Address),
		Seq:       seq,
		LayerKeys: domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{announcementOfKey(key)}, nil),
		StoredAt:  time.Now().UTC(),
	}
}
