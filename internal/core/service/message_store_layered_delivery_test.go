package service

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

// message_store_layered_delivery_test.go pins the adapter's half of the
// two layered delivery paths of the node: the in-place replacement of a
// pending message (never an insert) and the limit on unsigned receipts with
// its one way back, a late signed receipt.

type layeredStoreFixture struct {
	t         *testing.T
	self      *identity.Identity
	recipient *identity.Identity
	cfg       storage.Config
	db        *storage.Database
	store     *chatlog.Store
	adapter   *MessageStoreAdapter
}

func newLayeredStoreFixture(t *testing.T) *layeredStoreFixture {
	t.Helper()
	self, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	owner := domain.PeerIdentityFromWire(self.Address)
	f := &layeredStoreFixture{t: t, self: self, recipient: recipient,
		cfg: storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner, Catalog: migrations.Catalog()}}
	f.open()
	return f
}

// open opens the database and builds the adapter on it, the way a start of
// the application does.
func (f *layeredStoreFixture) open() {
	f.t.Helper()
	db, err := storage.Open(f.t.Context(), f.cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = db.Close() })
	owner := domain.PeerIdentityFromWire(f.self.Address)
	f.db = db
	f.store = testChatlogStore(db.Executor(), owner)
	f.adapter = NewMessageStoreAdapter(NewChatlogGateway(f.store, owner), f.self, nil, nil)
}

// restart closes the database and opens it again.
func (f *layeredStoreFixture) restart() {
	f.t.Helper()
	if err := f.db.Close(); err != nil {
		f.t.Fatal(err)
	}
	f.open()
}

func (f *layeredStoreFixture) ref(id string) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: id, Sender: f.self.Address, Recipient: f.recipient.Address}
}

func (f *layeredStoreFixture) envelope(ref domain.MessageRef, body string, createdAt time.Time) protocol.Envelope {
	return protocol.Envelope{ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
		Flag: protocol.MessageFlagAnyDelete, CreatedAt: createdAt, Payload: []byte(body),
		ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
}

// pending writes a pending row with a decision snapshot of the caller's
// own, as the queue does when a message is composed.
func (f *layeredStoreFixture) pending(ref domain.MessageRef, createdAt time.Time) int64 {
	f.t.Helper()
	decision, err := domain.NewPendingDMDecision(domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768)
	if err != nil {
		f.t.Fatal(err)
	}
	snapshot, err := json.Marshal(map[string]any{"pending_decision": decision})
	if err != nil {
		f.t.Fatal(err)
	}
	inserted, err := f.store.AppendAwaitingKey(f.t.Context(), chatlog.Entry{
		ID: ref.ID, Sender: ref.Sender, Recipient: ref.Recipient, Body: identity.PendingSealPrefix + "sealed-locally",
		CreatedAt: createdAt.Format(time.RFC3339Nano), Flag: string(protocol.MessageFlagAnyDelete), Metadata: string(snapshot),
	})
	if err != nil || !inserted {
		f.t.Fatalf("AppendAwaitingKey: %v, inserted=%v", err, inserted)
	}
	return f.row(ref).RowID
}

func (f *layeredStoreFixture) row(ref domain.MessageRef) chatlog.Entry {
	f.t.Helper()
	var entry chatlog.Entry
	err := f.db.Executor().QueryRowContext(f.t.Context(),
		`SELECT id, body, delivery_status, metadata, rowid FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`,
		ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&entry.ID, &entry.Body, &entry.DeliveryStatus, &entry.Metadata, &entry.RowID)
	if err != nil {
		f.t.Fatalf("read %s: %v", ref.ID, err)
	}
	return entry
}

func (f *layeredStoreFixture) rows() int {
	f.t.Helper()
	var count int
	if err := f.db.Executor().QueryRowContext(f.t.Context(), `SELECT COUNT(*) FROM messages`).Scan(&count); err != nil {
		f.t.Fatal(err)
	}
	return count
}

func metadataMember(t *testing.T, metadata, key string) (json.RawMessage, bool) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(metadata), &fields); err != nil {
		t.Fatalf("metadata %q: %v", metadata, err)
	}
	value, ok := fields[key]
	return value, ok
}

// TestReplacementPutsTheSealedEnvelopeInPlace: the replacement mode updates
// the pending row where it stands — same rowid, the sealed body, status sent,
// the snapshot and never_emitted kept, the receipt policy recorded — and a
// second replacement of the same message finds no pending row and is
// discarded, never inserted.
func TestReplacementPutsTheSealedEnvelopeInPlace(t *testing.T) {
	f := newLayeredStoreFixture(t)
	createdAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	ref := f.ref("3a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d")
	rowid := f.pending(ref, createdAt)

	if got := f.adapter.StoreMessage(t.Context(), f.envelope(ref, "lp1-sealed-envelope", createdAt), node.StoreModeOwnReplacement); got != node.StoreInserted {
		t.Fatalf("replacement = %v, want StoreInserted", got)
	}
	row := f.row(ref)
	if row.RowID != rowid || row.Body != "lp1-sealed-envelope" || row.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("replaced row: rowid %d (was %d), body %q, status %s", row.RowID, rowid, row.Body, row.DeliveryStatus)
	}
	for _, key := range []string{"pending_decision", "never_emitted", "receipt_signature_policy"} {
		if _, ok := metadataMember(t, row.Metadata, key); !ok {
			t.Errorf("the replaced row lost %s: %s", key, row.Metadata)
		}
	}

	if got := f.adapter.StoreMessage(t.Context(), f.envelope(ref, "a second seal", createdAt), node.StoreModeOwnReplacement); got != node.StoreDiscarded {
		t.Fatalf("second replacement = %v, want StoreDiscarded", got)
	}
	if f.row(ref).Body != "lp1-sealed-envelope" || f.rows() != 1 {
		t.Fatal("the second replacement changed or added a row")
	}
}

// TestReplacementOfADeletedPendingMessageIsDiscarded: the pending message
// was deleted — alone, or with its conversation — between the barrier and
// the replacement; the replacement inserts nothing and says so.
func TestReplacementOfADeletedPendingMessageIsDiscarded(t *testing.T) {
	for name, remove := range map[string]string{
		"message":      `DELETE FROM messages WHERE id = ?`,
		"conversation": `DELETE FROM messages WHERE ? <> '' AND topic = 'dm'`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newLayeredStoreFixture(t)
			createdAt := time.Now().UTC().Truncate(time.Second)
			ref := f.ref("4b2c3d4e-5f6a-4b7c-8d9e-0f1a2b3c4d5e")
			f.pending(ref, createdAt)
			if _, err := f.db.Executor().ExecContext(t.Context(), remove, ref.ID); err != nil {
				t.Fatal(err)
			}
			if got := f.adapter.StoreMessage(t.Context(), f.envelope(ref, "lp1-sealed-envelope", createdAt), node.StoreModeOwnReplacement); got != node.StoreDiscarded {
				t.Fatalf("replacement of a deleted row = %v, want StoreDiscarded", got)
			}
			if rows := f.rows(); rows != 0 {
				t.Fatalf("the discarded replacement left %d rows", rows)
			}
		})
	}
}

// TestReplacementModeIsOnlyForTheLocalAuthor: the replacement mode answers
// only for this identity's own envelope handed in locally. Anything else is
// deferred untouched — written nowhere, the pending row left pending.
func TestReplacementModeIsOnlyForTheLocalAuthor(t *testing.T) {
	f := newLayeredStoreFixture(t)
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := f.ref("5c3d4e5f-6a7b-4c8d-9e0f-1a2b3c4d5e6f")
	f.pending(ref, createdAt)
	for name, change := range map[string]func(*protocol.Envelope){
		"from the network": func(e *protocol.Envelope) { e.Via = "10.0.0.1:64646" },
		"another author":   func(e *protocol.Envelope) { e.Sender, e.Recipient = f.recipient.Address, f.self.Address },
		"another topic":    func(e *protocol.Envelope) { e.Topic = "global" },
	} {
		envelope := f.envelope(ref, "lp1-sealed-envelope", createdAt)
		change(&envelope)
		if got := f.adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnReplacement); got != node.StoreDeferred {
			t.Errorf("%s: %v, want StoreDeferred", name, got)
		}
	}
	if row := f.row(ref); row.DeliveryStatus != domain.DeliveryStatusAwaitingKey || f.rows() != 1 {
		t.Fatalf("a refused replacement touched the pending row: %s", row.DeliveryStatus)
	}
}

// TestNoSignedReceiptLimitSettlesTheRowAcrossARestart: unsigned delivered
// receipts are counted in the row and survive a restart; a burst counts
// once; at three counted and a day since the first the row is settled
// undeliverable(no_signed_receipt) by the same call, and later receipts find
// nothing to count. The settled row is not reseeded for delivery.
func TestNoSignedReceiptLimitSettlesTheRowAcrossARestart(t *testing.T) {
	f := newLayeredStoreFixture(t)
	first := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	ref := f.ref("6d4e5f6a-7b8c-4d9e-8f0a-1b2c3d4e5f6a")
	if got := f.adapter.StoreMessage(t.Context(), f.envelope(ref, "lp1-sealed-envelope", first), node.StoreModeOwnOutgoing); got != node.StoreInserted {
		t.Fatalf("store = %v", got)
	}
	record := func(at time.Time, want node.UnsignedDeliveredVerdict) {
		t.Helper()
		got, err := f.adapter.RecordUnsignedDelivered(t.Context(), ref, at)
		if err != nil || got != want {
			t.Fatalf("RecordUnsignedDelivered(%s) = %v, %v; want %v", at.Sub(first), got, err, want)
		}
	}
	record(first, node.UnsignedDeliveredCounted)
	record(first.Add(time.Minute), node.UnsignedDeliveredNotCounted)
	f.restart()
	record(first.Add(12*time.Hour), node.UnsignedDeliveredCounted)
	record(first.Add(23*time.Hour+50*time.Minute), node.UnsignedDeliveredCounted)
	if row := f.row(ref); row.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("settled before a day was over: %s", row.DeliveryStatus)
	}
	record(first.Add(24*time.Hour), node.UnsignedDeliveredSettled)

	row := f.row(ref)
	reason, stored, err := chatlog.UndeliverableReasonFromMetadata(row.Metadata)
	if row.DeliveryStatus != domain.DeliveryStatusUndeliverable || err != nil || !stored || reason != domain.UndeliverableNoSignedReceipt {
		t.Fatalf("settled row: %s, reason %v (stored %v, %v)", row.DeliveryStatus, reason, stored, err)
	}
	record(first.Add(25*time.Hour), node.UnsignedDeliveredNotApplicable)
	outbox, err := f.adapter.UndeliveredOutgoing()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range outbox {
		if string(entry.Envelope.ID) == ref.ID {
			t.Fatal("a settled message is reseeded for delivery")
		}
	}
}

// TestNoSignedReceiptLimitIgnoresClassicMessages: a classic message has no
// such limit; its unsigned receipts count for nothing here.
func TestNoSignedReceiptLimitIgnoresClassicMessages(t *testing.T) {
	f := newLayeredStoreFixture(t)
	first := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	ref := f.ref("7e5f6a7b-8c9d-4e0f-9a1b-2c3d4e5f6a7b")
	envelope := f.envelope(ref, "classic", first)
	envelope.ReceiptSignature = domain.ReceiptSignatureNegotiated
	if got := f.adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != node.StoreInserted {
		t.Fatalf("store = %v", got)
	}
	for _, at := range []time.Time{first, first.Add(12 * time.Hour), first.Add(24 * time.Hour)} {
		if got, err := f.adapter.RecordUnsignedDelivered(t.Context(), ref, at); err != nil || got != node.UnsignedDeliveredNotApplicable {
			t.Fatalf("classic message: %v, %v", got, err)
		}
	}
	if row := f.row(ref); row.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("a classic message was settled: %s", row.DeliveryStatus)
	}
}

// TestLateSignedReceiptLeavesNoSignedReceipt: a signed receipt from the
// recipient moves a message settled no_signed_receipt to delivered (and a
// signed seen on to seen); an unsigned one cannot.
func TestLateSignedReceiptLeavesNoSignedReceipt(t *testing.T) {
	for _, status := range []string{protocol.ReceiptStatusDelivered, protocol.ReceiptStatusSeen} {
		t.Run(status, func(t *testing.T) {
			f := newLayeredStoreFixture(t)
			first := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
			ref := f.ref("8f6a7b8c-9d0e-4f1a-8b2c-3d4e5f6a7b8c")
			if got := f.adapter.StoreMessage(t.Context(), f.envelope(ref, "lp1-sealed-envelope", first), node.StoreModeOwnOutgoing); got != node.StoreInserted {
				t.Fatalf("store = %v", got)
			}
			settleNoSignedReceipt(t, f.adapter, ref, first)

			receipt := protocol.DeliveryReceipt{MessageID: protocol.MessageID(ref.ID), Sender: ref.Recipient, Recipient: ref.Sender,
				Status: status, DeliveredAt: first.Add(30 * time.Hour)}
			f.adapter.UpdateDeliveryStatus(t.Context(), receipt)
			if row := f.row(ref); row.DeliveryStatus != domain.DeliveryStatusUndeliverable {
				t.Fatalf("an unsigned receipt moved the settled row to %s", row.DeliveryStatus)
			}

			receipt.Signature = "verified-by-the-node"
			if !f.adapter.UpdateDeliveryStatus(t.Context(), receipt) {
				t.Fatal("the late signed receipt was not recorded")
			}
			row := f.row(ref)
			if string(row.DeliveryStatus) != status {
				t.Fatalf("after the late signed %s the row is %s", status, row.DeliveryStatus)
			}
			if _, stored, err := chatlog.UndeliverableReasonFromMetadata(row.Metadata); err != nil || stored {
				t.Fatalf("the terminal reason stayed with a %s row (%v)", status, err)
			}
		})
	}
}

func settleNoSignedReceipt(t *testing.T, adapter *MessageStoreAdapter, ref domain.MessageRef, first time.Time) {
	t.Helper()
	var last node.UnsignedDeliveredVerdict
	for _, at := range []time.Time{first, first.Add(12 * time.Hour), first.Add(24 * time.Hour)} {
		verdict, err := adapter.RecordUnsignedDelivered(context.Background(), ref, at)
		if err != nil {
			t.Fatal(err)
		}
		last = verdict
	}
	if last != node.UnsignedDeliveredSettled {
		t.Fatalf("the limit did not settle the message: %v", last)
	}
}

// TestQueuedReplacementEventKeepsOneBubble: the conversation on screen
// already shows the pending message; when its replacement is stored the node
// announces it as a new queued message. That event names the same message
// and must not add a second bubble — the cache holds a message once, by its
// reference, whatever the event's status says.
func TestQueuedReplacementEventKeepsOneBubble(t *testing.T) {
	client, id := newTestDesktopClientWithNode(t)
	me := domain.PeerIdentityFromWire(id.Address)
	peer, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	contact := domain.PeerIdentityFromWire(peer.Address)
	importContactForTest(t, client, peer)
	composed := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	// A body the router can open, so the event reaches the append and not
	// only the reload fallback.
	sealed, err := directmsg.EncryptForParticipants(id, domain.DMRecipient{
		Address: contact, BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(composed), Body: "waited for the key"})
	if err != nil {
		t.Fatal(err)
	}
	r := newTestRouter()
	r.client = client
	r.mu.Lock()
	r.activePeer = contact
	r.mu.Unlock()
	const messageID = "9a7b8c9d-0e1f-4a2b-8c3d-4e5f6a7b8c9d"
	r.cache.Load(contact, []DirectMessage{{
		ID: messageID, Sender: me, Recipient: contact, Body: "waiting for the key",
		Timestamp: composed, ReceiptStatus: string(domain.DeliveryStatusAwaitingKey),
	}}, 0)

	r.onNewMessage(protocol.LocalChangeEvent{
		Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: messageID,
		Sender: me.String(), Recipient: contact.String(), Body: sealed,
		CreatedAt: composed.Format(time.RFC3339Nano), Status: protocol.MessageStatusQueued,
	})

	if held := r.cache.Len(); held != 1 {
		t.Fatalf("the conversation holds %d bubbles for one message", held)
	}
}
