package chatlog

import (
	"context"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// TestNoteOwnSendIsReadBack: what the send recorded about the protection of
// an own message — why it went without the layer, a key conflict — is
// merged into the row's metadata next to what was there, and read back.
func TestNoteOwnSendIsReadBack(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendSent(t, store, "classic", layeredPeer, classicMetadata(t))
	appendSent(t, store, "conflict", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "plain", layeredPeer, layeredMetadata(t))

	notes := map[string]domain.OwnSendNote{
		"classic":  {WithoutLayer: domain.Some(domain.ClassicSentByUser)},
		"conflict": {KeyConflict: true},
	}
	for id, note := range notes {
		if written, err := store.NoteOwnSend(ctx, layeredRef(id), note); err != nil || !written {
			t.Fatalf("%s: written = %v, %v", id, written, err)
		}
	}
	if written, err := store.NoteOwnSend(ctx, layeredRef("plain"), domain.OwnSendNote{}); err != nil || written {
		t.Fatalf("an empty note wrote the row: %v, %v", written, err)
	}
	if written, err := store.NoteOwnSend(ctx, layeredRef("missing"), notes["classic"]); err != nil || written {
		t.Fatalf("a note about a missing row: %v, %v", written, err)
	}

	for id, want := range map[string]domain.OwnSendNote{"classic": notes["classic"], "conflict": notes["conflict"], "plain": {}} {
		entry := entryOf(t, store, layeredRef(id))
		got, err := OwnSendNoteFromMetadata(entry.Metadata)
		if err != nil || got != want {
			t.Fatalf("%s: note = %+v, %v; want %+v (metadata %s)", id, got, err, want, entry.Metadata)
		}
		if _, err := ReceiptSignaturePolicyFromMetadata(entry.Metadata); err != nil {
			t.Fatalf("%s: the note lost the receipt policy: %v", id, err)
		}
	}
}

// TestOwnSendNoteFromMetadataRefusesWhatItDoesNotKnow: a stored reason that
// is not one is an error, never a default.
func TestOwnSendNoteFromMetadataRefusesWhatItDoesNotKnow(t *testing.T) {
	if note, err := OwnSendNoteFromMetadata(""); err != nil || !note.Empty() {
		t.Fatalf("empty metadata: %+v, %v", note, err)
	}
	if _, err := OwnSendNoteFromMetadata(`{"classic_reason":"because"}`); err == nil {
		t.Fatal("an unknown reason was read")
	}
}

// TestMarkSendWithoutLayerTouchesOnlyTheNamedWaitingRows: the author's
// choice marks exactly the messages it names that still wait — one already
// sent, another recipient's and one not named stay as they are.
func TestMarkSendWithoutLayerTouchesOnlyTheNamedWaitingRows(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, row := range []struct{ id, recipient string }{{"head", layeredPeer}, {"second", layeredPeer}, {"third", layeredPeer}, {"elsewhere", layeredOther}} {
		entry := Entry{ID: row.id, Sender: layeredSelf, Recipient: row.recipient, Body: "sealed-" + row.id, CreatedAt: "2026-12-01T10:00:00Z", Metadata: `{"protection_policy":"prefer_layered"}`}
		if inserted, err := store.AppendAwaitingKey(ctx, entry); err != nil || !inserted {
			t.Fatalf("%s: %v, %v", row.id, inserted, err)
		}
	}
	appendSent(t, store, "gone", layeredPeer, layeredMetadata(t))

	marked, err := store.MarkSendWithoutLayer(ctx, domain.PeerIdentityFromWire(layeredPeer), []domain.MessageID{"head", "second", "gone", "elsewhere"})
	if err != nil || marked != 2 {
		t.Fatalf("marked = %d, %v; want the two waiting rows of the recipient", marked, err)
	}
	want := map[string]bool{"head": true, "second": true, "third": false, "gone": false}
	for id, chosen := range want {
		got, err := SendWithoutLayerFromMetadata(entryOf(t, store, layeredRef(id)).Metadata)
		if err != nil || got != chosen {
			t.Fatalf("%s: chosen = %v, %v; want %v", id, got, err, chosen)
		}
	}
	other := domain.MessageRef{Topic: "dm", ID: "elsewhere", Sender: layeredSelf, Recipient: layeredOther}
	if got, err := SendWithoutLayerFromMetadata(entryOf(t, store, other).Metadata); err != nil || got {
		t.Fatalf("another recipient's row was marked: %v, %v", got, err)
	}
	if _, kept := metadataField(t, entryOf(t, store, layeredRef("head")).Metadata, "protection_policy"); !kept {
		t.Fatal("the mark dropped the row's snapshot")
	}
	if marked, err := store.MarkSendWithoutLayer(ctx, domain.PeerIdentityFromWire(layeredPeer), nil); err != nil || marked != 0 {
		t.Fatalf("an empty choice: %d, %v", marked, err)
	}
}
