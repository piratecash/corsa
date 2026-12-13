package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_protection_classic_mark_test.go runs the user's mark "classic until it
// has keys" through the gate (docs/protocol/layered-encryption.md, "Choosing
// the protection", row 5): a marked contact nothing is known about is sent
// classic at once instead of being looked up and held, the mark is the
// user's explicit action and nothing sets it by itself, and the first
// record with the contact's keys ends it.

// noStoredRecordOfBob makes the node hold no record of bob.
func (h *protectionHarness) noStoredRecordOfBob() {
	h.resolver.EXPECT().VerifiedRecord(layerNoticeNetwork, h.bobPeer()).Return(domain.VerifiedRecordView{}, false).Maybe()
}

func TestMarkedContactIsSentClassicWithoutALookup(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.noStoredRecordOfBob()
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	// The mock fails the test on any EnsureLayerKey: a marked contact is not
	// looked up.
	sealed, err := h.seal(t.Context(), "classic until bob has keys")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireClassic(t, sealed.protection)
	requireClassic(t, h.readAsBob(t, sealed, "classic until bob has keys"))
}

// Under require_layered the mark changes nothing: the author's policy never
// sends classic.
func TestMarkedContactUnderRequireLayeredIsHeld(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionRequireLayered)
	h.noStoredRecordOfBob()
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	sealed, err := h.seal(t.Context(), "policy requires the layer")
	requirePending(t, sealed, err)
}

// Without the mark nothing turns a hold into a classic send: an unknown
// contact that does not answer is held, and taking the mark back returns
// the contact to exactly that.
func TestUnmarkedUnknownContactIsHeld(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.noStoredRecordOfBob()
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Once()
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	if err := h.protection.clearClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if h.stored(t).ClassicUntilKeys {
		t.Fatal("the mark survived its removal")
	}
	sealed, err := h.sendAfterLookup(t.Context(), "nobody answers")
	requirePending(t, sealed, err)
}

// The node already holds a record of bob listing his key — a push over his
// session, the answer to another lookup. A marked contact is not looked up,
// so the gate reads that record before deciding: it requires the layer,
// ends the mark, and the message goes under both layers once the key is
// fetched.
func TestStoredRecordWithKeysEndsTheMark(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	h.resolver.EXPECT().VerifiedRecord(layerNoticeNetwork, h.bobPeer()).Return(h.bobsRecord(t, 7), true).Once()
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(recordAndKey(h.bobsRecord(t, 7), h.bobKey(t)), nil).Once()

	sealed, err := h.sendAfterLookup(t.Context(), "bob has keys now")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, sealed.protection)
	requireLayered(t, h.readAsBob(t, sealed, "bob has keys now"))
	stored := h.stored(t)
	if _, required := stored.Standing.Required(); !required || stored.ClassicUntilKeys {
		t.Fatalf("stored: required=%v mark=%v; want the layer required and the mark ended", required, stored.ClassicUntilKeys)
	}
}

// A record the user's release already covered does not require the layer
// again, so it does not end the mark set after the release.
func TestStoredRecordBelowTheReleaseKeepsTheMark(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	if _, err := recorder.ReleaseRequirement(t.Context(), h.key, 7); err != nil {
		t.Fatal(err)
	}
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark after release: %v", err)
	}
	before := h.stored(t)
	h.resolver.EXPECT().VerifiedRecord(layerNoticeNetwork, h.bobPeer()).Return(h.bobsRecord(t, 7), true)

	sealed, err := h.seal(t.Context(), "released and marked")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireClassic(t, sealed.protection)
	after := h.stored(t)
	if !after.ClassicUntilKeys || after.CheckedAt != before.CheckedAt {
		t.Fatal("a record the release covered was merged")
	}
}

func TestMarkIsRefusedForARequiredContact(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer())
	if !errors.Is(err, domain.ErrContactLayerRequired) {
		t.Fatalf("mark = %v, want ErrContactLayerRequired", err)
	}
	if h.stored(t).ClassicUntilKeys {
		t.Fatal("a refused mark was stored")
	}
}

func TestMarkOfOneselfIsRefused(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	self := domain.PeerIdentityFromWire(h.alice.Address)
	for name, change := range map[string]func(context.Context, domain.PeerIdentity) error{
		"mark":  h.protection.markClassicUntilKeys,
		"clear": h.protection.clearClassicUntilKeys,
	} {
		if err := change(t.Context(), self); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
			t.Fatalf("%s of oneself = %v, want ErrInvalidContactLayerRequirement", name, err)
		}
	}
}

// A client without the gate has nowhere to keep the mark.
func TestDesktopClientWithoutTheGateCannotMark(t *testing.T) {
	t.Parallel()
	var client DesktopClient
	peer := domain.PeerIdentityFromWire(ruleTestPeer.String())
	for name, change := range map[string]func(context.Context, domain.PeerIdentity) error{
		"mark":  client.MarkContactClassicUntilKeys,
		"clear": client.ClearContactClassicUntilKeys,
	} {
		err := change(t.Context(), peer)
		if !errors.Is(err, domain.ErrContactLayerMarkUnavailable) || !errors.Is(err, ErrDMProtectionUnavailable) {
			t.Fatalf("%s without the gate = %v, want ErrContactLayerMarkUnavailable", name, err)
		}
	}
}
