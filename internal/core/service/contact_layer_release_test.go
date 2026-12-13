package service

import (
	"context"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_release_test.go pins the author's release of a contact's
// requirement (docs/protocol/layered-encryption.md, "Contact layer
// requirement"): a preview of the state it acts on, and a confirmation that
// releases exactly that state — or nothing, when it changed meanwhile.

func TestReleasePreviewThenConfirm(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	preview, err := h.protection.previewLayerRelease(t.Context(), h.bobPeer())
	if err != nil {
		t.Fatal(err)
	}
	if preview.RequiredSince != 7 || !preview.KeyVerified || preview.KeyConflicts != 0 || preview.Peer != h.bobPeer() {
		t.Fatalf("preview = %+v", preview)
	}
	if again, err := h.protection.previewLayerRelease(t.Context(), h.bobPeer()); err != nil || again.Token != preview.Token {
		t.Fatalf("a second preview of the same state: %q, %v; want %q", again.Token, err, preview.Token)
	}
	if err := h.protection.confirmLayerRelease(t.Context(), h.bobPeer(), preview.Token); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	stored := h.stored(t)
	if _, required := stored.Standing.Required(); required {
		t.Fatal("the requirement survived its release")
	}
	if _, _, pinned := stored.BestPinned(); !pinned {
		t.Fatal("the release dropped the verified key")
	}
	if _, err := h.protection.previewLayerRelease(t.Context(), h.bobPeer()); !errors.Is(err, domain.ErrContactLayerNotRequired) {
		t.Fatalf("preview after the release: %v, want ErrContactLayerNotRequired", err)
	}
}

// A key conflict recorded after the preview changes what the author would
// release: the confirmation is refused and nothing changes.
func TestReleaseOfAChangedStateIsRefused(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	preview, err := h.protection.previewLayerRelease(t.Context(), h.bobPeer())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Update(context.Background(), h.key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		current.KeyConflicts++
		return current, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.protection.confirmLayerRelease(t.Context(), h.bobPeer(), preview.Token); !errors.Is(err, domain.ErrLayerReleasePreviewStale) {
		t.Fatalf("confirm = %v, want ErrLayerReleasePreviewStale", err)
	}
	if _, required := h.stored(t).Standing.Required(); !required {
		t.Fatal("a refused confirmation released the requirement")
	}
}
