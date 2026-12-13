package service

import (
	"context"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_protection_view_test.go pins what the author is shown about a
// contact's protection and its queue (docs/protocol/layered-encryption.md,
// "What the interface shows"): the contact's state as stored, and for each
// waiting message why it waits and whether it may be sent without the
// layer by the author's choice.

func queuedUnder(t *testing.T, id string, policy domain.DMProtectionPolicy, kinds ...domain.LayerKind) queuedMessage {
	t.Helper()
	snapshot, err := domain.NewPendingDMDecision(policy, kinds...)
	if err != nil {
		t.Fatal(err)
	}
	return queuedMessage{id: domain.MessageID(id), snapshot: domain.Some(snapshot)}
}

func TestContactViewOfARequiredContactWithoutItsKey(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), h.key, h.bobsRecord(t, 7)); err != nil {
		t.Fatal(err)
	}
	view, err := h.protection.contactProtection(t.Context(), h.bobPeer(), []queuedMessage{
		queuedUnder(t, "head", domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768),
		queuedUnder(t, "second", domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768),
	})
	if err != nil {
		t.Fatal(err)
	}
	if seq, required := view.RequiredSince.Get(); !required || seq != 7 {
		t.Fatalf("required since = %v, %v; want record 7", seq, required)
	}
	if !view.KeyVerified || view.Downgraded || view.ClassicUntilKeys || view.KeyConflicts != 0 {
		t.Fatalf("view = %+v", view)
	}
	requireQueued(t, view, "head", domain.LayerWaitAwaitingKey, true)
	requireQueued(t, view, "second", domain.LayerWaitBehindEarlierMessage, true)
}

func TestContactViewOfADowngradedContact(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), h.key, h.bobsOldBuildRecord(8)); err != nil {
		t.Fatal(err)
	}
	view, err := h.protection.contactProtection(t.Context(), h.bobPeer(), []queuedMessage{
		queuedUnder(t, "head", domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !view.Downgraded || !view.KeyVerified {
		t.Fatalf("view = %+v; want downgraded with its verified key", view)
	}
	requireQueued(t, view, "head", domain.LayerWaitContactDowngraded, true)
}

// A message composed under require_layered is never offered the choice, and
// waits for the policy's sake once the contact turns out to have no layer.
func TestContactViewUnderRequireOffersNothing(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionRequireLayered)
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), h.key, h.bobsOldBuildRecord(3)); err != nil {
		t.Fatal(err)
	}
	view, err := h.protection.contactProtection(t.Context(), h.bobPeer(), []queuedMessage{
		queuedUnder(t, "head", domain.DMProtectionRequireLayered),
	})
	if err != nil {
		t.Fatal(err)
	}
	if view.WithoutLayerAllowed() {
		t.Fatal("require_layered allows sending without the layer")
	}
	requireQueued(t, view, "head", domain.LayerWaitPolicyRequiresLayer, false)
}

// A contact nothing is known about: the head waits for its answer.
func TestContactViewOfAnUnknownContact(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	view, err := h.protection.contactProtection(t.Context(), h.bobPeer(), []queuedMessage{
		queuedUnder(t, "head", domain.DMProtectionPreferLayered),
	})
	if err != nil {
		t.Fatal(err)
	}
	if view.RequiredSince.Present() {
		t.Fatal("an unknown contact reads as required")
	}
	requireQueued(t, view, "head", domain.LayerWaitLayerUnknown, true)
}

func requireQueued(t *testing.T, view ContactProtectionView, id string, reason domain.LayerWaitReason, offered bool) {
	t.Helper()
	queued, found := view.Queued(domain.MessageID(id))
	if !found {
		t.Fatalf("%s is not in the queue view %+v", id, view.Queue)
	}
	if got, present := queued.Wait.Get(); !present || got != reason {
		t.Fatalf("%s waits for %v (%v), want %v", id, got, present, reason)
	}
	if queued.WithoutLayerOffered != offered {
		t.Fatalf("%s offered = %v, want %v", id, queued.WithoutLayerOffered, offered)
	}
}
