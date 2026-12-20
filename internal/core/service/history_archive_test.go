package service

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/storage"
)

// Build actual signed copies, including the two generation-one formats
// previously saved in the history. No test-only decryption path is used.
func historyEnvelope(t *testing.T, author, recipient *identity.Identity, format string) protocol.Envelope {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	e := protocol.Envelope{Topic: "dm", ID: id, Sender: author.Address, Recipient: recipient.Address,
		CreatedAt: now, Flag: protocol.MessageFlagImmutable, ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
	to := domain.DMRecipient{Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey)}
	msg := domain.OutgoingDM{Body: "private history " + string(id), CreatedAt: domain.TimeOf(now)}
	var body string
	switch format {
	case "classic":
		e.ReceiptSignature = domain.ReceiptSignatureUnsigned
		body, err = directmsg.EncryptForMessage(author, to, msg, e.Topic, string(id))
	case "lp1", "mp1", "mp2":
		network := domain.NetworkID(domain.MainnetID)
		if format != "mp2" {
			network = domain.LegacyMainnetID
		}
		key := func(who *identity.Identity) domain.LayerPublicKey {
			k, keyErr := who.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.PublishedGeneration(network))
			if keyErr != nil {
				t.Fatal(keyErr)
			}
			return k
		}
		body, err = directmsg.EncryptLayeredForMessage(author, to, msg, directmsg.LayeredMessageOpts{
			Network: network, Mainnet: format == "mp1", MessageID: domain.MessageID(id),
			AuthorLayerKey: key(author), RecipientLayerKey: key(recipient),
		})
	default:
		t.Fatal("unknown history format")
	}
	if err != nil {
		t.Fatal(err)
	}
	e.Payload = []byte(body)
	return e
}

func historyRef(e protocol.Envelope) domain.MessageRef {
	return domain.MessageRef{Topic: e.Topic, ID: string(e.ID), Sender: e.Sender, Recipient: e.Recipient}
}

func historyDesktop(t *testing.T, db *storage.Database, owner, peer *identity.Identity) *DesktopClient {
	t.Helper()
	cfg := configtest.WithTempDataDirs(t, config.Node{Type: domain.NodeTypeFull, ListenAddress: "127.0.0.1:0", TrustStorePath: filepath.Join(t.TempDir(), "trust.json")})
	svc := node.NewService(cfg, owner, ebus.New())
	t.Cleanup(svc.WaitBackground)
	if peer != nil {
		importContact(t, &DesktopClient{localNode: svc}, peer)
	}
	c, err := newDesktopClient(config.App{Network: config.DefaultNetwork}, cfg, owner, svc, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func historyRow(t *testing.T, c *DesktopClient, e protocol.Envelope) chatlog.Entry {
	t.Helper()
	entry, found, err := c.chatLog.EntryByRef(t.Context(), historyRef(e))
	if err != nil || !found {
		t.Fatalf("read history %s: found=%v err=%v", e.ID, found, err)
	}
	return entry
}

func checkHistoryCopy(t *testing.T, c *DesktopClient, author *identity.Identity, e protocol.Envelope) string {
	t.Helper()
	ref := historyRef(e)
	entry := historyRow(t, c, e)
	want := "private history " + ref.ID
	if !directmsg.IsLocalHistory(entry.Body) || strings.Contains(entry.Body, want) || strings.Contains(entry.Body, string(e.Payload)) {
		t.Fatal("expected encrypted local history, without original envelope or plaintext")
	}
	opened, err := directmsg.OpenLocalHistory(c.id, ref, entry.Body)
	if err != nil || opened.Message == nil || opened.Message.Body != want || !opened.Message.CreatedAt.Equal(e.CreatedAt) {
		t.Fatalf("history readback: %v", err)
	}
	pub := identity.PublicKeyBase64(author.PublicKey)
	wire, err := directmsg.InspectEnvelope(e.Sender, pub, e.Recipient, string(e.Payload))
	if err != nil || wire.Fingerprint != opened.Fingerprint || domain.MessageProtectionOfEnvelope(wire.Protection) != opened.Protection {
		t.Fatalf("original receipt fingerprint or protection lost: %v", err)
	}
	if err := directmsg.VerifyEnvelope(e.Sender, pub, e.Recipient, entry.Body); err == nil {
		t.Fatal("local archive accepted as a wire message")
	}
	if got, err := c.store.ReceiptSignaturePolicy(t.Context(), ref); err != nil || got != e.ReceiptSignature {
		t.Fatalf("receipt policy = %v, %v; want %v", got, err, e.ReceiptSignature)
	}
	return entry.Body
}

func seedHistoryRow(t *testing.T, store *chatlog.Store, self domain.PeerIdentity, e protocol.Envelope, status domain.DeliveryStatus) {
	t.Helper()
	meta, err := chatlog.AppendReceiptSignatureMetadata("", e.ReceiptSignature)
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := store.AppendReportNew(t.Context(), e.Topic, self, chatlog.Entry{ID: string(e.ID), Sender: e.Sender,
		Recipient: e.Recipient, Body: string(e.Payload), CreatedAt: e.CreatedAt.Format(time.RFC3339Nano),
		DeliveryStatus: status, Flag: string(e.Flag), Metadata: meta})
	if err != nil || !inserted {
		t.Fatalf("seed old database: %v", err)
	}
}

func TestHistoryArchiveStartup(t *testing.T) {
	author, reader := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	for _, owner := range []*identity.Identity{author, reader} {
		peer, side := author, "recipient"
		if owner == author {
			peer, side = reader, "author"
		}
		t.Run(side, func(t *testing.T) {
			self := domain.PeerIdentityFromWire(owner.Address)
			path := filepath.Join(t.TempDir(), "state.db")
			db := newTestStateDBAt(t, self, path)
			store := testChatlogStore(db.Executor(), self)
			bad := historyEnvelope(t, author, reader, "mp1")
			bad.Payload = []byte("damaged pre-upgrade data")
			// A full page of unreadable entries must not starve later rows.
			for range 65 {
				id, err := protocol.NewMessageID()
				if err != nil {
					t.Fatal(err)
				}
				bad.ID = id
				seedHistoryRow(t, store, self, bad, chatlog.StatusDelivered)
			}
			var rows []protocol.Envelope
			for _, format := range []string{"lp1", "mp1", "classic", "mp2"} {
				e := historyEnvelope(t, author, reader, format)
				seedHistoryRow(t, store, self, e, chatlog.StatusSeen)
				rows = append(rows, e)
			}
			settled := len(rows)
			if owner == author {
				for _, format := range []string{"lp1", "mp1"} {
					e := historyEnvelope(t, author, reader, format)
					seedHistoryRow(t, store, self, e, chatlog.StatusSent)
					rows = append(rows, e)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = newTestStateDBAt(t, self, path)
			c := historyDesktop(t, db, owner, peer)
			if out, err := c.store.UndeliveredOutgoing(); err != nil || len(out) != 0 {
				t.Fatalf("legacy wire retry after startup: %d rows, %v", len(out), err)
			}
			before := make(map[protocol.MessageID]string)
			for i, e := range rows {
				before[e.ID] = checkHistoryCopy(t, c, author, e)
				want := chatlog.StatusSeen
				if i >= settled {
					want = domain.DeliveryStatusUndeliverable
				}
				if got := historyRow(t, c, e).DeliveryStatus; got != want {
					t.Fatalf("delivery after migration: got %v, want %v", got, want)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			c = historyDesktop(t, newTestStateDBAt(t, self, path), owner, peer)
			for _, e := range rows {
				if got := historyRow(t, c, e); got.Body != before[e.ID] || got.Flag != string(e.Flag) {
					t.Fatal("repeated migration rewrote local history or changed deletion policy")
				}
			}
			if got := historyRow(t, c, bad); got.Body != string(bad.Payload) || got.DeliveryStatus != chatlog.StatusDelivered {
				t.Fatal("unreadable pre-upgrade row lost")
			}
		})
	}
}

func TestHistoryArchiveDuplicateAfterIncompleteMigration(t *testing.T) {
	ctx := t.Context()
	author, reader := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	self := domain.PeerIdentityFromWire(reader.Address)
	db := newTestStateDB(t, self)
	store := testChatlogStore(db.Executor(), self)
	good := historyEnvelope(t, author, reader, "mp2")
	damaged := historyEnvelope(t, author, reader, "mp2")
	old := damaged
	old.Payload = []byte("damaged pre-upgrade data")
	seedHistoryRow(t, store, self, good, chatlog.StatusSeen)
	seedHistoryRow(t, store, self, old, chatlog.StatusDelivered)

	// Without a sender key the initial conversion must leave both originals intact.
	c := historyDesktop(t, db, reader, nil)
	for _, e := range []protocol.Envelope{good, old} {
		if historyRow(t, c, e).Body != string(e.Payload) {
			t.Fatal("startup changed a message without verifying its author")
		}
	}
	// A later authenticated delivery supplies the missing key. Only an
	// exact match is eligible for conversion and a duplicate receipt.
	damaged.LocalAuthorKey = identity.PublicKeyBase64(author.PublicKey)
	if got := c.StoreMessage(ctx, damaged, node.StoreModeIncoming); got != node.StoreDeferred || historyRow(t, c, old).Body != string(old.Payload) {
		t.Fatalf("unreadable original confirmed or overwritten: %v", got)
	}
	good.LocalAuthorKey = damaged.LocalAuthorKey
	// A conditional write may affect zero rows if another operation won.
	// No duplicate receipt is allowed until a retry successfully commits.
	if _, err := db.Executor().ExecContext(ctx, `CREATE TRIGGER skip_import BEFORE UPDATE OF body ON messages
		BEGIN SELECT RAISE(IGNORE); END`); err != nil {
		t.Fatal(err)
	}
	if got := c.StoreMessage(ctx, good, node.StoreModeIncoming); got != node.StoreDeferred || historyRow(t, c, good).Body != string(good.Payload) {
		t.Fatalf("uncommitted conversion confirmed: %v", got)
	}
	if _, err := db.Executor().ExecContext(ctx, "DROP TRIGGER skip_import"); err != nil {
		t.Fatal(err)
	}
	if got := c.StoreMessage(ctx, good, node.StoreModeIncoming); got != node.StoreDuplicate {
		t.Fatalf("exact redelivery with a verified author key: %v", got)
	}
	checkHistoryCopy(t, c, author, good)
	if historyRow(t, c, good).DeliveryStatus != chatlog.StatusSeen {
		t.Fatal("conversion on redelivery rolled back the seen status")
	}
}

func TestHistoryArchiveIncoming(t *testing.T) {
	ctx := t.Context()
	author, reader := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	db := newTestStateDB(t, domain.PeerIdentityFromWire(reader.Address))
	// A first message may arrive before the contact is in the address book.
	// Use its verified author key on ingress and only the local copy on read.
	c := historyDesktop(t, db, reader, nil)
	for _, format := range []string{"lp1", "mp1"} {
		old := historyEnvelope(t, author, reader, format)
		old.LocalAuthorKey = identity.PublicKeyBase64(author.PublicKey)
		rejectHistoryEnvelope(t, c, old)
	}
	for _, format := range []string{"classic", "mp2"} {
		e := historyEnvelope(t, author, reader, format)
		e.LocalAuthorKey = identity.PublicKeyBase64(author.PublicKey)
		if got := c.StoreMessage(ctx, e, node.StoreModeIncoming); got != node.StoreInserted {
			t.Fatalf("incoming %s: %v", format, got)
		}
		body := checkHistoryCopy(t, c, author, e)
		if _, err := directmsg.OpenLocalHistory(author, historyRef(e), body); err == nil {
			t.Fatal("remote participant could open local history")
		}
		if got := c.StoreMessage(ctx, e, node.StoreModeIncoming); got != node.StoreDuplicate || historyRow(t, c, e).Body != body {
			t.Fatalf("redelivery changed the archive: %v", got)
		}
		// Same reference and author, but a different, valid ciphertext.
		other := e
		to := domain.DMRecipient{Address: domain.PeerIdentityFromWire(reader.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(reader.BoxPublicKey)}
		replacement, err := directmsg.EncryptForMessage(author, to, domain.OutgoingDM{Body: "different", CreatedAt: domain.TimeOf(e.CreatedAt)}, e.Topic, string(e.ID))
		if err != nil {
			t.Fatal(err)
		}
		other.Payload = []byte(replacement)
		other.ReceiptSignature = domain.ReceiptSignatureUnsigned
		if got := c.StoreMessage(ctx, other, node.StoreModeIncoming); got != node.StoreDeferred || historyRow(t, c, e).Body != body {
			t.Fatalf("conflicting duplicate confirmed or changed history: %v", got)
		}
		// Local format cannot be admitted as a new incoming envelope.
		injected := historyEnvelope(t, author, reader, format)
		injected.Payload = []byte(body)
		injected.LocalAuthorKey = e.LocalAuthorKey
		rejectHistoryEnvelope(t, c, injected)
	}
	history, err := c.dm.FetchConversation(ctx, domain.PeerIdentityFromWire(author.Address))
	if err != nil || len(history) != 2 {
		t.Fatalf("history rows=%d, %v", len(history), err)
	}
	for _, m := range history {
		if m.Body != "private history "+m.ID {
			t.Fatal("history view could not read local copy")
		}
	}

	previews, err := c.dm.FetchConversationPreviews(ctx)
	if err != nil || len(previews) != 1 || previews[0].Body != history[1].Body {
		t.Fatalf("saved preview unavailable without address book: %v", err)
	}

	// The signature really verifies, but the recipient cannot open its copy.
	stale := *reader
	stale.BoxPublicKey = newEnvelopeIdentityForTest(t).BoxPublicKey
	wrong := historyEnvelope(t, author, &stale, "mp2")
	wrong.LocalAuthorKey = identity.PublicKeyBase64(author.PublicKey)
	if err := directmsg.VerifyEnvelope(wrong.Sender, wrong.LocalAuthorKey, wrong.Recipient, string(wrong.Payload)); err != nil {
		t.Fatal(err)
	}
	rejectHistoryEnvelope(t, c, wrong)
}

func rejectHistoryEnvelope(t *testing.T, c *DesktopClient, e protocol.Envelope) {
	t.Helper()
	if got := c.StoreMessage(t.Context(), e, node.StoreModeIncoming); got != node.StoreDeferred {
		t.Fatalf("unreadable incoming message: got %v, want deferred", got)
	}
	if _, found, err := c.chatLog.EntryByRef(t.Context(), historyRef(e)); err != nil || found {
		t.Fatalf("unreadable row persisted: found=%v err=%v", found, err)
	}
}

func TestHistoryArchiveOutgoingRetryAndReceipt(t *testing.T) {
	ctx := t.Context()
	author, reader := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	self := domain.PeerIdentityFromWire(author.Address)
	path := filepath.Join(t.TempDir(), "state.db")
	db := newTestStateDBAt(t, self, path)
	c := historyDesktop(t, db, author, reader)
	e := historyEnvelope(t, author, reader, "mp2")
	if got := c.StoreMessage(ctx, e, node.StoreModeOwnOutgoing); got != node.StoreInserted {
		t.Fatalf("outgoing insert: %v", got)
	}
	pendingID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	peer := domain.PeerIdentityFromWire(reader.Address)
	_, err = c.dm.holdPendingDM(ctx, peer, domain.OutgoingDM{PresetID: domain.MessageID(pendingID), Body: "waiting", RequireLayer: true, CreatedAt: domain.TimeOf(e.CreatedAt)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	c = historyDesktop(t, newTestStateDBAt(t, self, path), author, reader)
	pending, err := c.dm.pendingQueueOf(ctx, peer)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending row missing after migration: %d rows, %v", len(pending), err)
	}
	opened, err := c.dm.openPendingRow(pending[0])
	if err != nil || opened.text.Body != "waiting" || !opened.text.RequireLayer {
		t.Fatalf("pending text or layer requirement lost: %v", err)
	}
	out, err := c.store.UndeliveredOutgoing()
	if err != nil || len(out) != 1 || string(out[0].Envelope.Payload) != string(e.Payload) {
		t.Fatalf("expected a retry of the unchanged wire envelope, got %d rows: %v", len(out), err)
	}
	r := protocol.DeliveryReceipt{MessageID: e.ID, Sender: reader.Address, Recipient: author.Address, Status: protocol.ReceiptStatusDelivered}
	if !c.store.UpdateDeliveryStatus(ctx, r) {
		t.Fatal("delivered not applied")
	}
	body := checkHistoryCopy(t, c, author, e)
	r.Status = protocol.ReceiptStatusSeen
	if !c.store.UpdateDeliveryStatus(ctx, r) {
		t.Fatal("seen not applied")
	}
	if row := historyRow(t, c, e); row.Body != body || row.DeliveryStatus != chatlog.StatusSeen {
		t.Fatal("seen damaged the local copy or lost its status")
	}
	if out, err := c.store.UndeliveredOutgoing(); err != nil || len(out) != 0 {
		t.Fatalf("settled row still in outbox: %d rows, %v", len(out), err)
	}
}
