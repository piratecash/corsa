package service

import (
	"context"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_protection_send_note_test.go pins what the gate records with each seal
// for the author (docs/protocol/layered-encryption.md, "What the interface
// shows"): why a message went without the layer, and whether it went under
// a disputed key; and the author's explicit choice to send one message
// without the layer, which only prefer_layered allows.

func TestMarkedContactSealNotesTheMark(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	if err := h.protection.markClassicUntilKeys(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	sealed, err := h.seal(t.Context(), "marked")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if want := (domain.OwnSendNote{WithoutLayer: domain.Some(domain.ClassicContactMarked)}); sealed.note != want {
		t.Fatalf("note = %+v, want %+v", sealed.note, want)
	}
}

func TestConflictingContactSealNotesTheConflict(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	if _, err := h.store.Update(context.Background(), h.key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		current.KeyConflicts = 2
		return current, nil
	}); err != nil {
		t.Fatal(err)
	}
	sealed, err := h.seal(t.Context(), "under the pinned key")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, sealed.protection)
	if want := (domain.OwnSendNote{KeyConflict: true}); sealed.note != want {
		t.Fatalf("note = %+v, want %+v", sealed.note, want)
	}
}

func TestLayeredSealWithoutConflictNotesNothing(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	sealed, err := h.seal(t.Context(), "plain layered")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if !sealed.note.Empty() {
		t.Fatalf("note = %+v, want none", sealed.note)
	}
}

// The author's choice seals classic at once, without asking the node about
// the contact (the mock fails the test on any lookup), and is recorded as
// the author's.
func TestWithoutLayerByUserSealsClassicUnderPrefer(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	msg := h.message("by my choice")
	msg.WithoutLayer = true
	sealed, err := h.protection.sealDirectMessage(t.Context(), h.recipient(), msg, protectionTestID)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireClassic(t, sealed.protection)
	requireClassic(t, h.readAsBob(t, sealed, "by my choice"))
	if want := (domain.OwnSendNote{WithoutLayer: domain.Some(domain.ClassicSentByUser)}); sealed.note != want {
		t.Fatalf("note = %+v, want %+v", sealed.note, want)
	}
}

// A contact the layer is required for is sent classic by the author's
// choice too: the choice is exactly the way out of a wait for its key.
func TestWithoutLayerByUserReachesARequiredContact(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	msg := h.message("required, still my choice")
	msg.WithoutLayer = true
	sealed, err := h.protection.sealDirectMessage(t.Context(), h.recipient(), msg, protectionTestID)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireClassic(t, sealed.protection)
}

func TestWithoutLayerByUserIsRefusedUnderRequire(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionRequireLayered)
	msg := h.message("never without the layer")
	msg.WithoutLayer = true
	_, err := h.protection.sealDirectMessage(t.Context(), h.recipient(), msg, protectionTestID)
	if !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("err = %v, want ErrSendWithoutLayerRefused", err)
	}
}

// A held message carries the policy it was composed under: one composed
// under require_layered is refused the choice even if the gate's own policy
// would allow it now.
func TestLayeredResendRefusesClassicOverride(t *testing.T) {
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	msg := h.message("layered resend")
	msg.WithoutLayer, msg.RequireLayer = true, true
	if _, err := h.protection.sealDirectMessage(t.Context(), h.recipient(), msg, protectionTestID); !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("immediate resend: %v", err)
	}
	snapshot, err := domain.NewPendingDMDecision(domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.protection.sealPendingDM(t.Context(), h.recipient(), msg, protectionTestID, snapshot); !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("held resend: %v", err)
	}
}

func TestWithoutLayerByUserRespectsTheHeldSnapshot(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	snapshot, err := domain.NewPendingDMDecision(domain.DMProtectionRequireLayered)
	if err != nil {
		t.Fatal(err)
	}
	msg := h.message("composed under require")
	msg.WithoutLayer = true
	if _, err := h.protection.sealPendingDM(t.Context(), h.recipient(), msg, protectionTestID, snapshot); !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("err = %v, want ErrSendWithoutLayerRefused", err)
	}

	preferred, err := domain.NewPendingDMDecision(domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := h.protection.sealPendingDM(t.Context(), h.recipient(), msg, protectionTestID, preferred)
	if err != nil {
		t.Fatalf("a message composed under prefer_layered: %v", err)
	}
	requireClassic(t, sealed.protection)
}

// The note the gate recorded is stored with the row the node keeps and read
// back with the conversation: a reload explains a classic message exactly
// as the send echo did.
func TestSendNoteSurvivesAReload(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	ctx := context.Background()
	if err := g.client.MarkContactClassicUntilKeys(ctx, g.peer()); err != nil {
		t.Fatalf("mark: %v", err)
	}
	echo, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: "classic by the mark"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	want := domain.OwnSendNote{WithoutLayer: domain.Some(domain.ClassicContactMarked)}
	if echo.OwnNote.Send != want {
		t.Fatalf("echo note = %+v, want %+v", echo.OwnNote, want)
	}
	messages, err := g.client.FetchConversation(ctx, g.peer())
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 1 || messages[0].OwnNote.Send != want {
		t.Fatalf("reloaded = %+v, want one message noted %+v", messages, want)
	}
}
