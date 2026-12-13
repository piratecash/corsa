package service

import (
	"context"
	"slices"
	"testing"

	"github.com/rs/zerolog"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_classic_mark_end_test.go pins how the author learns that the
// mark "classic until it has keys" ended by itself: the record that listed
// the contact's key rings the bell once the merge is stored, and nothing
// else does.

func TestRecordWithKeysEndingTheMarkRingsTheBell(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	bell := newPeerDoorbell()
	recorder := newContactLayerRequirementRecorder(contactLayerRequirementRecorderOpts{
		Store: h.store, Clock: h.clock.Now, Log: zerolog.Nop(), MarkEnded: bell,
	})
	ctx := context.Background()

	// A record with the key of a contact that was never marked ends no
	// mark.
	if _, err := recorder.ApplyVerifiedRecord(ctx, h.key, h.bobsRecord(t, 3)); err != nil {
		t.Fatal(err)
	}
	if due := bell.takeDue(); len(due) != 0 {
		t.Fatalf("rung for %v without a mark", due)
	}

	if _, err := recorder.ReleasePreviewedRequirement(ctx, h.key, mustReleaseToken(t, h)); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.MarkClassicUntilKeys(ctx, h.key); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.ApplyVerifiedRecord(ctx, h.key, h.bobsRecord(t, 4)); err != nil {
		t.Fatal(err)
	}
	if due := bell.takeDue(); !slices.Equal(due, []domain.PeerIdentity{h.bobPeer()}) {
		t.Fatalf("due = %v, want bob once", due)
	}
	if h.stored(t).ClassicUntilKeys {
		t.Fatal("the record with keys left the mark")
	}
}

func mustReleaseToken(t *testing.T, h *protectionHarness) domain.LayerReleaseToken {
	t.Helper()
	preview, err := h.protection.previewLayerRelease(context.Background(), h.bobPeer())
	if err != nil {
		t.Fatal(err)
	}
	return preview.Token
}
