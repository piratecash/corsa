package chatlog

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

const (
	layeredSelf  = "aabbccdd11223344aabbccdd11223344aabbccdd"
	layeredPeer  = "1122334455667788112233445566778811223344"
	layeredOther = "9988776655443322998877665544332299887766"
)

func layeredRef(id string) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: id, Sender: layeredSelf, Recipient: layeredPeer}
}

// layeredMetadata is the metadata a profile-1 outgoing row is born with.
func layeredMetadata(t *testing.T) string {
	t.Helper()
	metadata, err := AppendReceiptSignatureMetadata("", domain.ReceiptSignatureLayeredStrict)
	if err != nil {
		t.Fatal(err)
	}
	return metadata
}

func classicMetadata(t *testing.T) string {
	t.Helper()
	metadata, err := AppendReceiptSignatureMetadata("", domain.ReceiptSignatureNegotiated)
	if err != nil {
		t.Fatal(err)
	}
	return metadata
}

func appendRow(t *testing.T, store *Store, entry Entry) {
	t.Helper()
	if entry.CreatedAt == "" {
		entry.CreatedAt = "2026-12-01T10:00:00Z"
	}
	if entry.Body == "" {
		entry.Body = "sealed-" + entry.ID
	}
	if inserted, err := store.AppendReportNew(context.Background(), "dm", domain.PeerIdentityFromWire(layeredSelf), entry); err != nil || !inserted {
		t.Fatalf("append %s: inserted=%v err=%v", entry.ID, inserted, err)
	}
}

func appendSent(t *testing.T, store *Store, id, recipient, metadata string) {
	t.Helper()
	appendRow(t, store, Entry{ID: id, Sender: layeredSelf, Recipient: recipient, Metadata: metadata, DeliveryStatus: StatusSent})
}

func entryOf(t *testing.T, store *Store, ref domain.MessageRef) Entry {
	t.Helper()
	entry, found, err := store.EntryByRef(context.Background(), ref)
	if err != nil || !found {
		t.Fatalf("read %s: found=%v err=%v", ref.ID, found, err)
	}
	return entry
}

func metadataField(t *testing.T, metadata, key string) (json.RawMessage, bool) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(metadata), &fields); err != nil {
		t.Fatalf("metadata %q: %v", metadata, err)
	}
	value, ok := fields[key]
	return value, ok
}

// TestAppendRefusesLayeredStatuses: the ordinary append never creates a
// pending or a terminal row. Before 0010 the CHECK constraint stood in for
// this; once it admits the two statuses, the repository has to.
func TestAppendRefusesLayeredStatuses(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, status := range []domain.DeliveryStatus{domain.DeliveryStatusAwaitingKey, domain.DeliveryStatusUndeliverable} {
		entry := Entry{ID: "legacy-" + string(status), Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z", DeliveryStatus: status}
		if err := store.Append(ctx, "dm", domain.PeerIdentityFromWire(layeredSelf), entry); err != nil {
			t.Fatalf("legacy append of %s: %v", status, err)
		}
		if _, found, _ := store.EntryByRef(ctx, layeredRef(entry.ID)); found {
			t.Fatalf("legacy append stored a %s row", status)
		}
		entry.ID = "exact-" + string(status)
		if inserted, err := store.AppendReportNew(ctx, "dm", domain.PeerIdentityFromWire(layeredSelf), entry); !errors.Is(err, ErrInvalidEntry) || inserted {
			t.Fatalf("append of %s = %v, %v; want ErrInvalidEntry", status, inserted, err)
		}
	}
}

func TestAppendAwaitingKeyIsBornNeverEmitted(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()

	entry := Entry{ID: "pending-1", Sender: layeredSelf, Recipient: layeredPeer, Body: "sealed-pending", CreatedAt: "2026-12-01T10:00:00Z", Metadata: `{"protection_policy":"prefer_layered"}`}
	inserted, err := store.AppendAwaitingKey(ctx, entry)
	if err != nil || !inserted {
		t.Fatalf("AppendAwaitingKey = %v, %v", inserted, err)
	}
	stored := entryOf(t, store, layeredRef("pending-1"))
	if stored.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		t.Fatalf("status = %q", stored.DeliveryStatus)
	}
	if !NeverEmitted(stored.Metadata) {
		t.Fatalf("pending row is not never-emitted: %s", stored.Metadata)
	}
	if onWire, known := OnWire(stored.Metadata); !known || onWire {
		t.Fatalf("pending row on_wire = %v, known = %v", onWire, known)
	}
	if _, kept := metadataField(t, stored.Metadata, "protection_policy"); !kept {
		t.Fatalf("the caller's snapshot was dropped: %s", stored.Metadata)
	}

	if again, err := store.AppendAwaitingKey(ctx, entry); err != nil || again {
		t.Fatalf("second AppendAwaitingKey = %v, %v", again, err)
	}
	for name, bad := range map[string]Entry{
		"incoming":         {ID: "p-in", Sender: layeredPeer, Recipient: layeredSelf, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"},
		"other status":     {ID: "p-st", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z", DeliveryStatus: StatusSent},
		"metadata array":   {ID: "p-md", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z", Metadata: `[1]`},
		"unknown flag":     {ID: "p-fl", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z", Flag: "whatever"},
		"to this identity": {ID: "p-me", Sender: layeredSelf, Recipient: layeredSelf, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"},
	} {
		if inserted, err := store.AppendAwaitingKey(ctx, bad); !errors.Is(err, ErrInvalidEntry) || inserted {
			t.Fatalf("%s: AppendAwaitingKey = %v, %v; want ErrInvalidEntry", name, inserted, err)
		}
	}
}

// TestReceiptsNeverTouchPendingOrTerminalRows: UpdateStatusRef moves only
// sent → delivered → seen.
func TestReceiptsNeverTouchPendingOrTerminalRows(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "pending", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	for _, reason := range []domain.UndeliverableReason{domain.UndeliverableLayerRejected, domain.UndeliverableNoSignedReceipt} {
		id := "terminal-" + reason.String()
		appendSent(t, store, id, layeredPeer, layeredMetadata(t))
		if changed, err := store.MarkUndeliverable(ctx, layeredRef(id), StatusSent, reason); err != nil || !changed {
			t.Fatalf("MarkUndeliverable(%s) = %v, %v", reason, changed, err)
		}
	}
	appendSent(t, store, "plain", layeredPeer, "")

	for _, id := range []string{"pending", "terminal-layer_rejected", "terminal-no_signed_receipt"} {
		before := entryOf(t, store, layeredRef(id))
		for _, status := range []domain.DeliveryStatus{StatusDelivered, StatusSeen} {
			if changed, err := store.UpdateStatusRef(ctx, layeredRef(id), status); err != nil || changed {
				t.Fatalf("receipt %s moved %s (%s): %v, %v", status, id, before.DeliveryStatus, changed, err)
			}
		}
		if after := entryOf(t, store, layeredRef(id)); after.DeliveryStatus != before.DeliveryStatus || after.Metadata != before.Metadata {
			t.Fatalf("%s changed: %+v -> %+v", id, before, after)
		}
	}
	// No receipt path sets a pending or terminal status either.
	for _, status := range []domain.DeliveryStatus{domain.DeliveryStatusAwaitingKey, domain.DeliveryStatusUndeliverable, StatusSent} {
		if changed, err := store.UpdateStatusRef(ctx, layeredRef("plain"), status); err != nil || changed {
			t.Fatalf("UpdateStatusRef(%s) = %v, %v", status, changed, err)
		}
	}
	if got := entryOf(t, store, layeredRef("plain")).DeliveryStatus; got != StatusSent {
		t.Fatalf("plain row moved to %q", got)
	}
	if _, err := store.UpdateStatusRef(ctx, layeredRef("plain"), domain.DeliveryStatus("invalid-status")); !errors.Is(err, domain.ErrInvalidDeliveryStatus) {
		t.Fatalf("invalid status = %v, want ErrInvalidDeliveryStatus", err)
	}
}

func TestReplaceAwaitingKeyKeepsThePlaceAndTheClaims(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendSent(t, store, "before", layeredPeer, "")
	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "pending", Sender: layeredSelf, Recipient: layeredPeer, Body: "sealed-pending", CreatedAt: "2026-12-01T10:00:00Z", Metadata: `{"protection_policy":"require_layered"}`}); err != nil {
		t.Fatal(err)
	}
	appendSent(t, store, "after", layeredPeer, "")
	original := entryOf(t, store, layeredRef("pending"))

	outcome, err := store.ReplaceAwaitingKey(ctx, layeredRef("pending"), "lp1-envelope", domain.ReceiptSignatureLayeredStrict)
	if err != nil || outcome != AwaitingKeyReplaced {
		t.Fatalf("ReplaceAwaitingKey = %v, %v", outcome, err)
	}
	replaced := entryOf(t, store, layeredRef("pending"))
	if replaced.RowID != original.RowID || replaced.DeliveryStatus != StatusSent || replaced.Body != "lp1-envelope" || replaced.CreatedAt != original.CreatedAt {
		t.Fatalf("replacement = %+v (was %+v)", replaced, original)
	}
	if !NeverEmitted(replaced.Metadata) {
		t.Fatalf("replacement lost never_emitted: %s", replaced.Metadata)
	}
	if _, kept := metadataField(t, replaced.Metadata, "protection_policy"); !kept {
		t.Fatalf("replacement lost the snapshot: %s", replaced.Metadata)
	}
	if policy, err := ReceiptSignaturePolicyFromMetadata(replaced.Metadata); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("replacement policy = %v, %v", policy, err)
	}
	thread, err := store.Read(ctx, "dm", domain.PeerIdentityFromWire(layeredPeer))
	if err != nil || len(thread) != 3 || thread[1].ID != "pending" {
		t.Fatalf("thread order after replacement: %+v, %v", thread, err)
	}

	// The second replacement finds nothing awaiting: the message is out.
	if outcome, err := store.ReplaceAwaitingKey(ctx, layeredRef("pending"), "other", domain.ReceiptSignatureLayeredStrict); err != nil || outcome != AwaitingKeyRowGone {
		t.Fatalf("second ReplaceAwaitingKey = %v, %v", outcome, err)
	}
	if got := entryOf(t, store, layeredRef("pending")).Body; got != "lp1-envelope" {
		t.Fatalf("second replacement rewrote the body: %q", got)
	}
	// A sent row is never "replaced".
	if outcome, err := store.ReplaceAwaitingKey(ctx, layeredRef("before"), "other", domain.ReceiptSignatureLayeredStrict); err != nil || outcome != AwaitingKeyRowGone {
		t.Fatalf("ReplaceAwaitingKey on a sent row = %v, %v", outcome, err)
	}

	// Deleted between the barrier and the replacement: zero rows, no insert.
	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "deleted", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.DeleteByRef(ctx, layeredRef("deleted")); err != nil || !removed {
		t.Fatalf("DeleteByRef = %v, %v", removed, err)
	}
	if outcome, err := store.ReplaceAwaitingKey(ctx, layeredRef("deleted"), "lp1", domain.ReceiptSignatureLayeredStrict); err != nil || outcome != AwaitingKeyRowGone {
		t.Fatalf("ReplaceAwaitingKey after delete = %v, %v", outcome, err)
	}
	if _, found, _ := store.EntryByRef(ctx, layeredRef("deleted")); found {
		t.Fatal("the replacement resurrected a deleted message")
	}
}

func TestAwaitingKeyOutgoingIsOwnPendingInArrivalOrder(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, id := range []string{"p-1", "p-2"} {
		if _, err := store.AppendAwaitingKey(ctx, Entry{ID: id, Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-02T10:00:00Z"}); err != nil {
			t.Fatal(err)
		}
	}
	appendSent(t, store, "s-1", layeredPeer, "")
	// An older created_at does not move it ahead: arrival order is rowid.
	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "p-3", Sender: layeredSelf, Recipient: layeredOther, Body: "x", CreatedAt: "2026-01-01T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	// A row written into the database by something else, not by this
	// identity, is not this node's pending message.
	if _, err := store.db.ExecContext(ctx, `INSERT INTO messages(id,sender,recipient,body,created_at,delivery_status) VALUES('foreign',?,?,'x','2026-12-02T10:00:00Z','awaiting_key')`, layeredPeer, layeredSelf); err != nil {
		t.Fatal(err)
	}

	pending, err := store.AwaitingKeyOutgoing(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, entry := range pending {
		ids = append(ids, entry.ID)
		if entry.RowID == 0 {
			t.Fatalf("%s carries no rowid", entry.ID)
		}
	}
	if !slices.Equal(ids, []string{"p-1", "p-2", "p-3"}) {
		t.Fatalf("AwaitingKeyOutgoing = %v", ids)
	}
}

// TestAwaitingKeyOutgoingToIsOneRecipientsQueue: the queue of one recipient
// is its own pending messages in arrival order; another recipient's and a
// replaced one are not in it.
func TestAwaitingKeyOutgoingToIsOneRecipientsQueue(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, row := range []struct{ id, to string }{{"p-1", layeredPeer}, {"o-1", layeredOther}, {"p-2", layeredPeer}, {"p-3", layeredPeer}} {
		if _, err := store.AppendAwaitingKey(ctx, Entry{ID: row.id, Sender: layeredSelf, Recipient: row.to, Body: "x", CreatedAt: "2026-12-02T10:00:00Z"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ReplaceAwaitingKey(ctx, layeredRef("p-2"), "sealed", domain.ReceiptSignatureLayeredStrict); err != nil {
		t.Fatal(err)
	}
	queue, err := store.AwaitingKeyOutgoingTo(ctx, domain.PeerIdentityFromWire(layeredPeer))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, entry := range queue {
		ids = append(ids, entry.ID)
		if entry.RowID == 0 {
			t.Fatalf("%s carries no rowid", entry.ID)
		}
	}
	if !slices.Equal(ids, []string{"p-1", "p-3"}) {
		t.Fatalf("AwaitingKeyOutgoingTo = %v, want [p-1 p-3]", ids)
	}
}

// TestAwaitingKeyOutgoingToOrdersByTheTimeEachJoined: the queue is ordered
// by the time each message joined it — a recovery re-send joins at its
// original's time, ahead of messages composed later — and messages of the
// same second keep the order they were written in.
func TestAwaitingKeyOutgoingToOrdersByTheTimeEachJoined(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, row := range []struct{ id, at string }{
		{"later-1", "2026-12-02T10:00:00Z"},
		{"later-2", "2026-12-02T10:00:00Z"},
		{"resend", "2026-12-02T09:00:00Z"},
		{"last", "2026-12-02T10:00:01Z"},
	} {
		if _, err := store.AppendAwaitingKey(ctx, Entry{ID: row.id, Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: row.at}); err != nil {
			t.Fatal(err)
		}
	}
	queue, err := store.AwaitingKeyOutgoingTo(ctx, domain.PeerIdentityFromWire(layeredPeer))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, entry := range queue {
		ids = append(ids, entry.ID)
	}
	if want := []string{"resend", "later-1", "later-2", "last"}; !slices.Equal(ids, want) {
		t.Fatalf("AwaitingKeyOutgoingTo = %v, want %v", ids, want)
	}
}

func TestRetryAndReceiptSeedsExcludeLayeredStatuses(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendSent(t, store, "sent", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "delivered", layeredPeer, "")
	if _, err := store.UpdateStatusRef(ctx, layeredRef("delivered"), StatusDelivered); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "pending", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	for _, reason := range []domain.UndeliverableReason{domain.UndeliverableLayerRejected, domain.UndeliverableUnreadableByRecipient, domain.UndeliverableNoSignedReceipt} {
		id := "terminal-" + reason.String()
		appendSent(t, store, id, layeredPeer, layeredMetadata(t))
		if _, err := store.MarkUndeliverable(ctx, layeredRef(id), StatusSent, reason); err != nil {
			t.Fatal(err)
		}
	}

	undelivered, err := store.UndeliveredOutgoing(ctx, domain.PeerIdentityFromWire(layeredSelf), time.Time{}, time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if len(undelivered) != 1 || undelivered[0].ID != "sent" {
		t.Fatalf("UndeliveredOutgoing = %+v; only the sent row is owed a retry", undelivered)
	}

	refs, err := store.SentMessageRefs(ctx, domain.PeerIdentityFromWire(layeredSelf), 100)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, ref := range refs {
		ids = append(ids, ref.ID)
	}
	slices.Sort(ids)
	// A pending message never reached the wire, and a terminal one no
	// receipt can move — except no_signed_receipt, whose late signed receipt
	// must still be accepted after a restart.
	if want := []string{"delivered", "sent", "terminal-no_signed_receipt"}; !slices.Equal(ids, want) {
		t.Fatalf("SentMessageRefs = %v, want %v", ids, want)
	}
}

func TestMarkUndeliverableFollowsTheTable(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendRow(t, store, Entry{ID: "sent", Sender: layeredSelf, Recipient: layeredPeer, Metadata: layeredMetadata(t)})
	if err := store.ClearNeverEmittedRefs(ctx, []domain.MessageRef{layeredRef("sent")}); err != nil {
		t.Fatal(err)
	}

	changed, err := store.MarkUndeliverable(ctx, layeredRef("sent"), StatusSent, domain.UndeliverableLayerRejected)
	if err != nil || !changed {
		t.Fatalf("MarkUndeliverable = %v, %v", changed, err)
	}
	terminal := entryOf(t, store, layeredRef("sent"))
	if terminal.DeliveryStatus != domain.DeliveryStatusUndeliverable {
		t.Fatalf("status = %q", terminal.DeliveryStatus)
	}
	if reason, named, err := UndeliverableReasonFromMetadata(terminal.Metadata); err != nil || !named || reason != domain.UndeliverableLayerRejected {
		t.Fatalf("stored reason = %v, %v, %v", reason, named, err)
	}
	if policy, err := ReceiptSignaturePolicyFromMetadata(terminal.Metadata); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("the verdict rewrote the receipt policy: %v, %v", policy, err)
	}
	// Terminal is terminal: a second verdict finds no sent row.
	if changed, err := store.MarkUndeliverable(ctx, layeredRef("sent"), StatusSent, domain.UndeliverableNoSignedReceipt); err != nil || changed {
		t.Fatalf("second verdict = %v, %v", changed, err)
	}
	if reason, _, _ := UndeliverableReasonFromMetadata(entryOf(t, store, layeredRef("sent")).Metadata); reason != domain.UndeliverableLayerRejected {
		t.Fatalf("the reason was rewritten to %v", reason)
	}

	// A confirmed message never becomes undeliverable, whatever is asked.
	appendSent(t, store, "delivered", layeredPeer, layeredMetadata(t))
	if _, err := store.UpdateStatusRef(ctx, layeredRef("delivered"), StatusDelivered); err != nil {
		t.Fatal(err)
	}
	if changed, err := store.MarkUndeliverable(ctx, layeredRef("delivered"), StatusDelivered, domain.UndeliverableUnreadableByRecipient); !errors.Is(err, domain.ErrDeliveryTransitionRefused) || changed {
		t.Fatalf("delivered -> undeliverable = %v, %v", changed, err)
	}
	// The stated from must be the row's status.
	if changed, err := store.MarkUndeliverable(ctx, layeredRef("delivered"), StatusSent, domain.UndeliverableLayerRejected); err != nil || changed {
		t.Fatalf("from=sent on a delivered row = %v, %v", changed, err)
	}
	if got := entryOf(t, store, layeredRef("delivered")).DeliveryStatus; got != StatusDelivered {
		t.Fatalf("delivered row moved to %q", got)
	}

	if _, err := store.AppendAwaitingKey(ctx, Entry{ID: "pending", Sender: layeredSelf, Recipient: layeredPeer, Body: "x", CreatedAt: "2026-12-01T10:00:00Z"}); err != nil {
		t.Fatal(err)
	}
	if changed, err := store.MarkUndeliverable(ctx, layeredRef("pending"), domain.DeliveryStatusAwaitingKey, domain.UndeliverableNoSignedReceipt); !errors.Is(err, domain.ErrDeliveryTransitionRefused) || changed {
		t.Fatalf("awaiting_key -> no_signed_receipt = %v, %v", changed, err)
	}
	if changed, err := store.MarkUndeliverable(ctx, layeredRef("pending"), domain.DeliveryStatusAwaitingKey, domain.UndeliverablePendingOpenFailed); err != nil || !changed {
		t.Fatalf("awaiting_key -> pending_open_failed = %v, %v", changed, err)
	}
	if !NeverEmitted(entryOf(t, store, layeredRef("pending")).Metadata) {
		t.Fatal("the verdict dropped never_emitted: the deletion would ask the peer about a message it never had")
	}
}

func TestMarkLayeredSentUndeliverableSettlesTheContactOnly(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendSent(t, store, "layered-1", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "layered-2", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "classic", layeredPeer, classicMetadata(t))
	appendSent(t, store, "legacy", layeredPeer, "")
	appendSent(t, store, "broken", layeredPeer, "{not json")
	appendSent(t, store, "layered-delivered", layeredPeer, layeredMetadata(t))
	if _, err := store.UpdateStatusRef(ctx, layeredRef("layered-delivered"), StatusDelivered); err != nil {
		t.Fatal(err)
	}
	appendSent(t, store, "layered-other", layeredOther, layeredMetadata(t))
	appendRow(t, store, Entry{ID: "layered-incoming", Sender: layeredPeer, Recipient: layeredSelf, Metadata: layeredMetadata(t), DeliveryStatus: StatusDelivered})

	refs, err := store.MarkLayeredSentUndeliverable(ctx, domain.PeerIdentityFromWire(layeredPeer), domain.UndeliverableUnreadableByRecipient)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, ref := range refs {
		if ref != layeredRef(ref.ID) {
			t.Fatalf("returned ref %+v", ref)
		}
		ids = append(ids, ref.ID)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{"layered-1", "layered-2"}) {
		t.Fatalf("settled %v", ids)
	}
	for _, id := range ids {
		entry := entryOf(t, store, layeredRef(id))
		if reason, named, _ := UndeliverableReasonFromMetadata(entry.Metadata); entry.DeliveryStatus != domain.DeliveryStatusUndeliverable || !named || reason != domain.UndeliverableUnreadableByRecipient {
			t.Fatalf("%s = %s / %s", id, entry.DeliveryStatus, entry.Metadata)
		}
	}
	for id, want := range map[string]domain.DeliveryStatus{"classic": StatusSent, "legacy": StatusSent, "broken": StatusSent, "layered-delivered": StatusDelivered} {
		if got := entryOf(t, store, layeredRef(id)).DeliveryStatus; got != want {
			t.Fatalf("%s moved to %q", id, got)
		}
	}
	if got := entryOf(t, store, domain.MessageRef{Topic: "dm", ID: "layered-other", Sender: layeredSelf, Recipient: layeredOther}).DeliveryStatus; got != StatusSent {
		t.Fatalf("another contact's message moved to %q", got)
	}
	if _, err := store.MarkLayeredSentUndeliverable(ctx, domain.PeerIdentityFromWire(layeredPeer), domain.UndeliverablePendingOpenFailed); !errors.Is(err, domain.ErrDeliveryTransitionRefused) {
		t.Fatalf("a sent row settled as pending_open_failed: %v", err)
	}
}

func TestRestoreDeliveredOnlyLeavesNoSignedReceipt(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	for _, reason := range []domain.UndeliverableReason{domain.UndeliverableNoSignedReceipt, domain.UndeliverableLayerRejected} {
		id := "terminal-" + reason.String()
		appendSent(t, store, id, layeredPeer, layeredMetadata(t))
		if _, err := store.MarkUndeliverable(ctx, layeredRef(id), StatusSent, reason); err != nil {
			t.Fatal(err)
		}
	}
	appendSent(t, store, "sent", layeredPeer, layeredMetadata(t))

	if restored, err := store.RestoreDeliveredFromNoSignedReceipt(ctx, layeredRef("terminal-no_signed_receipt")); err != nil || !restored {
		t.Fatalf("restore = %v, %v", restored, err)
	}
	entry := entryOf(t, store, layeredRef("terminal-no_signed_receipt"))
	if entry.DeliveryStatus != StatusDelivered {
		t.Fatalf("status = %q", entry.DeliveryStatus)
	}
	if _, named, err := UndeliverableReasonFromMetadata(entry.Metadata); err != nil || named {
		t.Fatalf("a delivered row still names a terminal reason: %s", entry.Metadata)
	}
	// From delivered the ordinary receipt path goes on.
	if changed, err := store.UpdateStatusRef(ctx, layeredRef("terminal-no_signed_receipt"), StatusSeen); err != nil || !changed {
		t.Fatalf("seen after restore = %v, %v", changed, err)
	}

	for _, id := range []string{"terminal-layer_rejected", "sent"} {
		before := entryOf(t, store, layeredRef(id))
		if restored, err := store.RestoreDeliveredFromNoSignedReceipt(ctx, layeredRef(id)); err != nil || restored {
			t.Fatalf("restore of %s = %v, %v", id, restored, err)
		}
		if after := entryOf(t, store, layeredRef(id)); after.DeliveryStatus != before.DeliveryStatus {
			t.Fatalf("%s moved to %q", id, after.DeliveryStatus)
		}
	}
}

func TestRecordUnsignedDeliveredAppliesTheLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	self := domain.PeerIdentityFromWire(layeredSelf)
	store := newTestStoreAt(t, path, self)
	ctx := context.Background()
	appendSent(t, store, "layered", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "classic", layeredPeer, classicMetadata(t))
	appendSent(t, store, "delivered", layeredPeer, layeredMetadata(t))
	if _, err := store.UpdateStatusRef(ctx, layeredRef("delivered"), StatusDelivered); err != nil {
		t.Fatal(err)
	}

	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	steps := []struct {
		at   time.Duration
		want UnsignedDeliveredOutcome
	}{
		{0, UnsignedDeliveredCounted},
		{time.Minute, UnsignedDeliveredNotCounted},
		{10 * time.Minute, UnsignedDeliveredCounted},
		{20 * time.Minute, UnsignedDeliveredCounted},
		{23 * time.Hour, UnsignedDeliveredCounted},
	}
	for _, step := range steps {
		got, err := store.RecordUnsignedDelivered(ctx, layeredRef("layered"), start.Add(step.at))
		if err != nil || got != step.want {
			t.Fatalf("receipt at +%v = %v, %v; want %v", step.at, got, err, step.want)
		}
	}

	// The tally survives a restart.
	reopened := newTestStoreAt(t, path, self)
	if got, err := reopened.RecordUnsignedDelivered(ctx, layeredRef("layered"), start.Add(23*time.Hour+time.Minute)); err != nil || got != UnsignedDeliveredNotCounted {
		t.Fatalf("too soon after the restart = %v, %v", got, err)
	}
	if got, err := reopened.RecordUnsignedDelivered(ctx, layeredRef("layered"), start.Add(24*time.Hour)); err != nil || got != UnsignedDeliveredLimitReached {
		t.Fatalf("at 24 hours = %v, %v", got, err)
	}
	// Once reached, the limit is the answer even for a receipt that does not
	// count: the caller settles the message on whichever comes first.
	if got, err := reopened.RecordUnsignedDelivered(ctx, layeredRef("layered"), start.Add(24*time.Hour+time.Minute)); err != nil || got != UnsignedDeliveredLimitReached {
		t.Fatalf("after the limit = %v, %v", got, err)
	}
	if got := entryOf(t, reopened, layeredRef("layered")).DeliveryStatus; got != StatusSent {
		t.Fatalf("counting changed the status to %q", got)
	}

	for _, id := range []string{"classic", "delivered", "missing"} {
		if got, err := reopened.RecordUnsignedDelivered(ctx, layeredRef(id), start); err != nil || got != UnsignedDeliveredNotApplicable {
			t.Fatalf("%s = %v, %v", id, got, err)
		}
	}
}

// TestUnreadableNoticeAfterConfirmationOnlyMarks: a decrypt_failed about a
// message the recipient already confirmed is too late to change its status:
// the row keeps delivered or seen and gets only a mark in its metadata. A
// row that is not confirmed gets no mark, and a mark is written once.
func TestUnreadableNoticeAfterConfirmationOnlyMarks(t *testing.T) {
	store := storeFor(t, layeredSelf)
	ctx := context.Background()
	appendSent(t, store, "delivered", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "seen", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "sent", layeredPeer, layeredMetadata(t))
	appendSent(t, store, "settled", layeredPeer, layeredMetadata(t))
	if _, err := store.UpdateStatusRef(ctx, layeredRef("delivered"), StatusDelivered); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateStatusRef(ctx, layeredRef("seen"), StatusSeen); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkUndeliverable(ctx, layeredRef("settled"), StatusSent, domain.UndeliverableLayerRejected); err != nil {
		t.Fatal(err)
	}

	for id, status := range map[string]domain.DeliveryStatus{"delivered": StatusDelivered, "seen": StatusSeen} {
		marked, err := store.NoteUnreadableAfterConfirmation(ctx, layeredRef(id))
		if err != nil || !marked {
			t.Fatalf("%s: marked = %v, %v", id, marked, err)
		}
		entry := entryOf(t, store, layeredRef(id))
		if entry.DeliveryStatus != status {
			t.Fatalf("%s: the late notice moved the status to %q", id, entry.DeliveryStatus)
		}
		if reported, err := UnreadableReportedFromMetadata(entry.Metadata); err != nil || !reported {
			t.Fatalf("%s: reported = %v, %v in %s", id, reported, err, entry.Metadata)
		}
		if policy, err := ReceiptSignaturePolicyFromMetadata(entry.Metadata); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
			t.Fatalf("%s: the mark lost the receipt policy: %v, %v", id, policy, err)
		}
		if again, err := store.NoteUnreadableAfterConfirmation(ctx, layeredRef(id)); err != nil || again {
			t.Fatalf("%s: a second mark = %v, %v", id, again, err)
		}
	}
	for _, id := range []string{"sent", "settled", "missing"} {
		if marked, err := store.NoteUnreadableAfterConfirmation(ctx, layeredRef(id)); err != nil || marked {
			t.Fatalf("%s: marked = %v, %v; only a confirmed row is marked", id, marked, err)
		}
	}
	if reported, err := UnreadableReportedFromMetadata(entryOf(t, store, layeredRef("sent")).Metadata); err != nil || reported {
		t.Fatalf("an unconfirmed row reads as reported: %v, %v", reported, err)
	}
}
