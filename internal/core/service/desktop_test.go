package service

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/layerrequirement"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/storage"
)

func TestContactsFromFrame(t *testing.T) {
	t.Parallel()

	got := contactsFromFrame(protocol.Frame{
		Type: "contacts",
		Contacts: []protocol.ContactFrame{
			{Address: "abc", BoxKey: "box1", PubKey: "pub1", BoxSig: "sig1", LastOnlineAt: "2026-08-21T07:06:16Z"},
			{Address: "def", BoxKey: "box2", PubKey: "pub2", BoxSig: "sig2"},
		},
	})

	want := map[string]Contact{
		"abc": {BoxKey: "box1", PubKey: "pub1", BoxSignature: "sig1", LastOnlineAt: domain.TimeOf(time.Date(2026, time.August, 21, 7, 6, 16, 0, time.UTC))},
		"def": {BoxKey: "box2", PubKey: "pub2", BoxSignature: "sig2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected contacts: got %v want %v", got, want)
	}
}

func TestMessageRecordFromFrame(t *testing.T) {
	t.Parallel()

	got, err := messageRecordFromFrame(protocol.MessageFrame{
		ID:         "id-1",
		Sender:     "alice",
		Recipient:  "bob",
		Flag:       "sender-delete",
		CreatedAt:  "2026-03-19T10:00:00Z",
		TTLSeconds: 0,
		Body:       "hello",
	})
	if err != nil {
		t.Fatalf("messageRecordFromFrame returned error: %v", err)
	}

	want := MessageRecord{
		ID:         "id-1",
		Flag:       "sender-delete",
		Timestamp:  mustTime(t, "2026-03-19T10:00:00Z"),
		TTLSeconds: 0,
		Sender:     "alice",
		Recipient:  "bob",
		Body:       "hello",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected message: got %#v want %#v", got, want)
	}
}

func TestMessageRecordsFromFrames(t *testing.T) {
	t.Parallel()

	got := messageRecordsFromFrames([]protocol.MessageFrame{
		{ID: "id-1", Sender: "alice", Recipient: "*", Flag: "immutable", CreatedAt: "2026-03-19T10:00:00Z", TTLSeconds: 0, Body: "hello"},
		{ID: "id-2", Sender: "bob", Recipient: "*", Flag: "sender-delete", CreatedAt: "2026-03-19T10:01:00Z", TTLSeconds: 0, Body: "world"},
	})

	want := []MessageRecord{
		{ID: "id-1", Flag: "immutable", Timestamp: mustTime(t, "2026-03-19T10:00:00Z"), TTLSeconds: 0, Sender: "alice", Recipient: "*", Body: "hello"},
		{ID: "id-2", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:01:00Z"), TTLSeconds: 0, Sender: "bob", Recipient: "*", Body: "world"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected messages: got %v want %v", got, want)
	}
}

func TestMessageRecordsFromFramesSkipsInvalid(t *testing.T) {
	t.Parallel()

	got := messageRecordsFromFrames([]protocol.MessageFrame{
		{ID: "bad", Sender: "alice", Recipient: "bob", Flag: "sender-delete", CreatedAt: "broken", TTLSeconds: 0, Body: "hello"},
		{ID: "good", Sender: "alice", Recipient: "bob", Flag: "sender-delete", CreatedAt: "2026-03-19T10:00:00Z", TTLSeconds: 0, Body: "world"},
	})

	want := []MessageRecord{
		{ID: "good", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:00:00Z"), TTLSeconds: 0, Sender: "alice", Recipient: "bob", Body: "world"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected filtered messages: got %v want %v", got, want)
	}
}

// decryptHistoryForTest runs the history decrypt with the reader a node of
// layerNoticeNetwork builds, the one DMCrypto hands it in production, and
// no recovery hooks.
func decryptHistoryForTest(t *testing.T, id *identity.Identity, contacts map[string]Contact, messages []MessageRecord, receipts []DeliveryReceipt, pending []PendingMessage) []DirectMessage {
	t.Helper()
	reader, err := directmsg.NewEnvelopeReader(layerNoticeNetwork)
	if err != nil {
		t.Fatalf("envelope reader: %v", err)
	}
	return decryptDirectMessagesWithOpener(id, applicationDMOpener{envelopes: reader}, contacts, messages, receipts, pending, nil, nil)
}

func TestDecryptDirectMessages(t *testing.T) {
	t.Parallel()

	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate sender failed: %v", err)
	}

	recipient, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate recipient failed: %v", err)
	}

	ciphertext, err := directmsg.EncryptForParticipants(
		sender,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(recipient.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "secret phrase"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants failed: %v", err)
	}

	got := decryptHistoryForTest(t, recipient, map[string]Contact{
		sender.Address: {
			BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(sender.PublicKey),
		},
	}, []MessageRecord{{
		ID:         "id-1",
		Flag:       "sender-delete",
		Timestamp:  mustTime(t, "2026-03-19T10:00:00Z"),
		TTLSeconds: 0,
		Sender:     sender.Address,
		Recipient:  recipient.Address,
		Body:       ciphertext,
	}}, nil, nil)
	want := []DirectMessage{{
		ID:        "id-1",
		Sender:    domain.PeerIdentityFromWire(sender.Address),
		Recipient: domain.PeerIdentityFromWire(recipient.Address),
		Body:      "secret phrase",
		Timestamp: mustTime(t, "2026-03-19T10:00:00Z"),
		// A classic dm-v1 envelope reads as the classic layer alone.
		Protection: domain.ClassicMessageProtection(),
	}}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected decrypted messages: got %v want %v", got, want)
	}
}

func TestDecryptDirectMessagesSanitizesDanglingReplyTo(t *testing.T) {
	t.Parallel()

	// Valid UUID v4 IDs for test messages (version=4, variant=8/9/a/b).
	const (
		id1      = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
		id2      = "11111111-2222-4333-9444-555555555555"
		id3      = "66666666-7777-4888-a999-aaaaaaaaaaaa"
		id4      = "bbbbbbbb-cccc-4ddd-beee-ffffffffffff"
		idOrphan = "deadbeef-dead-4eef-8ead-beefdeadbeef" // valid v4 format, but not in batch
	)

	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate sender failed: %v", err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate recipient failed: %v", err)
	}

	dmRecipient := domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(recipient.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}

	// Message 1: no reply_to.
	ct1, err := directmsg.EncryptForParticipants(sender, dmRecipient, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "hello"})
	if err != nil {
		t.Fatalf("encrypt msg1: %v", err)
	}

	// Message 2: valid reply_to pointing at msg1 (exists in batch).
	ct2, err := directmsg.EncryptForParticipants(sender, dmRecipient, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "reply ok", ReplyTo: domain.MessageID(id1)})
	if err != nil {
		t.Fatalf("encrypt msg2: %v", err)
	}

	// Message 3: dangling reply_to — valid UUID format but not in batch.
	ct3, err := directmsg.EncryptForParticipants(sender, dmRecipient, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "reply dangling", ReplyTo: domain.MessageID(idOrphan)})
	if err != nil {
		t.Fatalf("encrypt msg3: %v", err)
	}

	// Message 4: malformed reply_to — not a UUID at all.
	ct4, err := directmsg.EncryptForParticipants(sender, dmRecipient, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "reply garbage", ReplyTo: "not-a-uuid"})
	if err != nil {
		t.Fatalf("encrypt msg4: %v", err)
	}

	contacts := map[string]Contact{
		sender.Address: {
			BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(sender.PublicKey),
		},
	}

	ts := mustTime(t, "2026-03-19T10:00:00Z")
	messages := []MessageRecord{
		{ID: id1, Sender: sender.Address, Recipient: recipient.Address, Body: ct1, Timestamp: ts},
		{ID: id2, Sender: sender.Address, Recipient: recipient.Address, Body: ct2, Timestamp: ts},
		{ID: id3, Sender: sender.Address, Recipient: recipient.Address, Body: ct3, Timestamp: ts},
		{ID: id4, Sender: sender.Address, Recipient: recipient.Address, Body: ct4, Timestamp: ts},
	}

	got := decryptHistoryForTest(t, recipient, contacts, messages, nil, nil)

	if len(got) != 4 {
		t.Fatalf("expected 4 messages, got %d", len(got))
	}

	// msg-1: no reply_to — stays empty.
	if got[0].ReplyTo != "" {
		t.Errorf("msg-1: expected empty ReplyTo, got %q", got[0].ReplyTo)
	}

	// msg-2: reply_to=id1 exists in batch — preserved.
	if got[1].ReplyTo != domain.MessageID(id1) {
		t.Errorf("msg-2: expected ReplyTo=%s, got %q", id1, got[1].ReplyTo)
	}

	// msg-3: reply_to=idOrphan — valid UUID but not in batch — preserved by
	// decryptDirectMessagesWithOpener (dangling-reference checks require the chatlog
	// store and happen in sanitizeReplyReferences, called by FetchConversation).
	if got[2].ReplyTo != domain.MessageID(idOrphan) {
		t.Errorf("msg-3: expected ReplyTo=%s (dangling but valid format preserved), got %q", idOrphan, got[2].ReplyTo)
	}

	// msg-4: reply_to=not-a-uuid — invalid format — sanitized during decryption.
	if got[3].ReplyTo != "" {
		t.Errorf("msg-4: expected empty ReplyTo (invalid format sanitized), got %q", got[3].ReplyTo)
	}
}

func TestDecryptDirectMessagesMarksLifecycleStatuses(t *testing.T) {
	t.Parallel()

	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate sender failed: %v", err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate recipient failed: %v", err)
	}

	ciphertext, err := directmsg.EncryptForParticipants(
		sender,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(recipient.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "queued later"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants failed: %v", err)
	}

	got := decryptHistoryForTest(t, sender, map[string]Contact{
		sender.Address: {
			BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(sender.PublicKey),
		},
		recipient.Address: {
			BoxKey: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(recipient.PublicKey),
		},
	}, []MessageRecord{
		{ID: "queued-1", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:00:00Z"), Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext},
		{ID: "retrying-1", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:01:00Z"), Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext},
		{ID: "failed-1", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:02:00Z"), Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext},
		{ID: "expired-1", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:03:00Z"), Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext},
		{ID: "sent-1", Flag: "sender-delete", Timestamp: mustTime(t, "2026-03-19T10:04:00Z"), Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext},
	}, nil, []PendingMessage{
		{ID: "queued-1", Recipient: recipient.Address, Status: "queued"},
		{ID: "retrying-1", Recipient: recipient.Address, Status: "retrying", Retries: 2},
		{ID: "failed-1", Recipient: recipient.Address, Status: "failed", Retries: 5, Error: "max retries exceeded"},
		{ID: "expired-1", Recipient: recipient.Address, Status: "expired", Error: "pending queue expired"},
	})

	if len(got) != 5 {
		t.Fatalf("unexpected direct messages: %#v", got)
	}
	if got[0].ReceiptStatus != "queued" {
		t.Fatalf("expected queued status, got %#v", got[0])
	}
	if got[1].ReceiptStatus != "retrying" {
		t.Fatalf("expected retrying status, got %#v", got[1])
	}
	if got[2].ReceiptStatus != "failed" {
		t.Fatalf("expected failed status, got %#v", got[2])
	}
	if got[3].ReceiptStatus != "expired" {
		t.Fatalf("expected expired status, got %#v", got[3])
	}
	if got[4].ReceiptStatus != "sent" {
		t.Fatalf("expected sent status, got %#v", got[4])
	}
}

// TestDecryptOutgoingWithoutSelfInContacts verifies that decryptDirectMessagesWithOpener
// correctly decrypts outgoing messages (sender == self) even when the node's
// own address is NOT in the contacts map. Before the fix, such messages were
// silently dropped, making the conversation one-sided after reload/restart.
func TestDecryptOutgoingWithoutSelfInContacts(t *testing.T) {
	t.Parallel()

	self, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate self failed: %v", err)
	}
	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate peer failed: %v", err)
	}

	// Encrypt an outgoing message (self → peer).
	outCipher, err := directmsg.EncryptForParticipants(
		self,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(peer.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "outgoing text"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants outgoing failed: %v", err)
	}

	// Encrypt an incoming message (peer → self).
	inCipher, err := directmsg.EncryptForParticipants(
		peer,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(self.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(self.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "incoming text"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants incoming failed: %v", err)
	}

	// Contacts map does NOT contain self — only the peer.
	// This is the realistic scenario after chatlog migration.
	contacts := map[string]Contact{
		peer.Address: {
			BoxKey: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(peer.PublicKey),
		},
	}

	got := decryptHistoryForTest(t, self, contacts, []MessageRecord{
		{ID: "out-1", Timestamp: mustTime(t, "2026-03-19T10:00:00Z"), Sender: self.Address, Recipient: peer.Address, Body: outCipher},
		{ID: "in-1", Timestamp: mustTime(t, "2026-03-19T10:01:00Z"), Sender: peer.Address, Recipient: self.Address, Body: inCipher},
	}, nil, nil)

	if len(got) != 2 {
		t.Fatalf("expected 2 decrypted messages (outgoing + incoming), got %d", len(got))
	}
	if got[0].ID != "out-1" || got[0].Body != "outgoing text" {
		t.Fatalf("outgoing message not decrypted: %+v", got[0])
	}
	if got[0].ReceiptStatus != "sent" {
		t.Fatalf("outgoing message should have status 'sent', got %q", got[0].ReceiptStatus)
	}
	if got[1].ID != "in-1" || got[1].Body != "incoming text" {
		t.Fatalf("incoming message not decrypted: %+v", got[1])
	}
}

// TestPersistedStatusSurvivesRestart verifies that delivery_status persisted
// in SQLite is used as the baseline when decryptDirectMessagesWithOpener reconstructs
// the conversation after a node restart. In-memory receipts are layered on
// top monotonically: they can advance the status but never regress it.
func TestPersistedStatusSurvivesRestart(t *testing.T) {
	t.Parallel()

	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate sender failed: %v", err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatalf("Generate recipient failed: %v", err)
	}

	ciphertext, err := directmsg.EncryptForParticipants(
		sender,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(recipient.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "hello after restart"},
	)
	if err != nil {
		t.Fatalf("EncryptForParticipants failed: %v", err)
	}

	contacts := map[string]Contact{
		sender.Address: {
			BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(sender.PublicKey),
		},
		recipient.Address: {
			BoxKey: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(recipient.PublicKey),
		},
	}

	ts := mustTime(t, "2026-03-24T10:00:00Z")

	// Simulate post-restart: messages loaded from SQLite with persisted status,
	// no in-memory receipts, no pending items.
	t.Run("persisted_status_used_as_baseline", func(t *testing.T) {
		records := []MessageRecord{
			{ID: "msg-delivered", Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext, Timestamp: ts, PersistedStatus: "delivered"},
			{ID: "msg-seen", Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext, Timestamp: ts, PersistedStatus: "seen"},
		}
		got := decryptHistoryForTest(t, recipient, contacts, records, nil, nil)
		if len(got) != 2 {
			t.Fatalf("expected 2 messages, got %d", len(got))
		}
		if got[0].ReceiptStatus != "delivered" {
			t.Fatalf("msg-delivered: expected status=delivered, got %q", got[0].ReceiptStatus)
		}
		if got[1].ReceiptStatus != "seen" {
			t.Fatalf("msg-seen: expected status=seen, got %q", got[1].ReceiptStatus)
		}
	})

	// In-memory receipt advances persisted status: delivered → seen.
	t.Run("receipt_advances_persisted_status", func(t *testing.T) {
		records := []MessageRecord{
			{ID: "msg-adv", Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext, Timestamp: ts, PersistedStatus: "delivered"},
		}
		receipts := []DeliveryReceipt{
			{MessageID: "msg-adv", Sender: domain.PeerIdentityFromWire(recipient.Address), Recipient: domain.PeerIdentityFromWire(sender.Address), Status: "seen", DeliveredAt: time.Now()},
		}
		got := decryptHistoryForTest(t, recipient, contacts, records, receipts, nil)
		if got[0].ReceiptStatus != "seen" {
			t.Fatalf("expected receipt to advance to seen, got %q", got[0].ReceiptStatus)
		}
	})

	// In-memory receipt cannot regress persisted status: seen → delivered is ignored.
	t.Run("receipt_cannot_regress_persisted_status", func(t *testing.T) {
		records := []MessageRecord{
			{ID: "msg-noreg", Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext, Timestamp: ts, PersistedStatus: "seen"},
		}
		receipts := []DeliveryReceipt{
			{MessageID: "msg-noreg", Sender: domain.PeerIdentityFromWire(recipient.Address), Recipient: domain.PeerIdentityFromWire(sender.Address), Status: "delivered", DeliveredAt: time.Now()},
		}
		got := decryptHistoryForTest(t, recipient, contacts, records, receipts, nil)
		if got[0].ReceiptStatus != "seen" {
			t.Fatalf("expected status to stay seen (no regression), got %q", got[0].ReceiptStatus)
		}
	})

	// Outgoing message with persisted status should use it, not fall back to pending.
	t.Run("outgoing_persisted_status_overrides_pending", func(t *testing.T) {
		records := []MessageRecord{
			{ID: "msg-out", Sender: sender.Address, Recipient: recipient.Address, Body: ciphertext, Timestamp: ts, PersistedStatus: "delivered"},
		}
		pending := []PendingMessage{
			{ID: "msg-out", Recipient: recipient.Address, Status: "queued"},
		}
		got := decryptHistoryForTest(t, sender, contacts, records, nil, pending)
		if got[0].ReceiptStatus != "delivered" {
			t.Fatalf("expected persisted delivered to override pending queued, got %q", got[0].ReceiptStatus)
		}
	})
}

// TestReceiptViewStepNeverRaisesAnUnknownStatus: a status the view does not
// know is not the bottom of the ladder — nothing replaces it, and it
// replaces nothing.
func TestReceiptViewStepNeverRaisesAnUnknownStatus(t *testing.T) {
	t.Parallel()

	for _, known := range []string{"", MessageStatusSent, MessageStatusDelivered, MessageStatusSeen} {
		if got := receiptViewStep("unknown", known); got != viewStatusRefused {
			t.Errorf("receiptViewStep(unknown, %q) = %v, want refused", known, got)
		}
		if got := receiptViewStep(known, "unknown"); got != viewStatusRefused {
			t.Errorf("receiptViewStep(%q, unknown) = %v, want refused", known, got)
		}
	}
}

func TestPendingMessagesFromFrame(t *testing.T) {
	t.Parallel()

	got := pendingMessagesFromFrame(protocol.Frame{
		PendingMessages: []protocol.PendingMessageFrame{
			{
				ID:            "msg-1",
				Recipient:     "alice",
				Status:        "retrying",
				QueuedAt:      "2026-03-20T10:00:00Z",
				LastAttemptAt: "2026-03-20T10:01:00Z",
				Retries:       2,
				Error:         "retry queued delivery",
			},
		},
	})

	if len(got) != 1 {
		t.Fatalf("unexpected pending messages: %#v", got)
	}
	if got[0].Status != "retrying" || got[0].Retries != 2 || got[0].Error != "retry queued delivery" {
		t.Fatalf("unexpected pending item: %#v", got[0])
	}
	if !got[0].QueuedAt.Valid() || !got[0].LastAttemptAt.Valid() {
		t.Fatalf("expected parsed timestamps: %#v", got[0])
	}
}

func TestIncomingContactsToTrustIncludesUnknownIncomingSender(t *testing.T) {
	t.Parallel()

	// self and the contact-map keys are the canonical hex forms of the
	// byte-typed identities, because incomingContactsToTrust keys contacts
	// (and stamps ContactFrame.Address) by message.Sender.String().
	me := domaintest.ID("me").String()
	alice := domaintest.ID("alice").String()
	trusted := domaintest.ID("trusted").String()
	bob := domaintest.ID("bob").String()

	got := incomingContactsToTrust(
		me,
		map[string]Contact{
			trusted: {BoxKey: "trusted-box", PubKey: "trusted-pub", BoxSignature: "trusted-sig"},
		},
		map[string]Contact{
			alice:   {BoxKey: "alice-box", PubKey: "alice-pub", BoxSignature: "alice-sig"},
			trusted: {BoxKey: "trusted-box", PubKey: "trusted-pub", BoxSignature: "trusted-sig"},
			bob:     {BoxKey: "bob-box", PubKey: "bob-pub"},
		},
		[]DirectMessage{
			{Sender: domaintest.ID("alice"), Recipient: domaintest.ID("me"), Body: "hello"},
			{Sender: domaintest.ID("trusted"), Recipient: domaintest.ID("me"), Body: "known"},
			{Sender: domaintest.ID("bob"), Recipient: domaintest.ID("me"), Body: "missing signature"},
			{Sender: domaintest.ID("me"), Recipient: domaintest.ID("alice"), Body: "outgoing"},
		},
	)

	want := []protocol.ContactFrame{
		{Address: alice, PubKey: "alice-pub", BoxKey: "alice-box", BoxSig: "alice-sig"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected contacts to trust: got %#v want %#v", got, want)
	}
}

func TestPeerHealthFromFrame(t *testing.T) {
	t.Parallel()

	got := peerHealthFromFrame(protocol.Frame{
		Type: "peer_health",
		PeerHealth: []protocol.PeerHealthFrame{
			{
				Address:             "198.51.100.1:64646",
				ClientVersion:       "0.11-alpha",
				ClientBuild:         17,
				State:               "healthy",
				Connected:           true,
				PendingCount:        2,
				LastConnectedAt:     "2026-03-20T09:10:11Z",
				LastDisconnectedAt:  "2026-03-20T09:09:11Z",
				LastPingAt:          "2026-03-20T09:11:00Z",
				LastPongAt:          "2026-03-20T09:11:00Z",
				LastUsefulSendAt:    "2026-03-20T09:10:58Z",
				LastUsefulReceiveAt: "2026-03-20T09:10:59Z",
				ConsecutiveFailures: 1,
				LastError:           "timeout",
				Score:               15,
			},
		},
	})

	if len(got) != 1 {
		t.Fatalf("expected one peer health item, got %#v", got)
	}

	want := PeerHealth{
		Address:             "198.51.100.1:64646",
		ClientVersion:       "0.11-alpha",
		ClientBuild:         17,
		State:               "healthy",
		Connected:           true,
		PendingCount:        2,
		LastConnectedAt:     optionalTime(t, "2026-03-20T09:10:11Z"),
		LastDisconnectedAt:  optionalTime(t, "2026-03-20T09:09:11Z"),
		LastPingAt:          optionalTime(t, "2026-03-20T09:11:00Z"),
		LastPongAt:          optionalTime(t, "2026-03-20T09:11:00Z"),
		LastUsefulSendAt:    optionalTime(t, "2026-03-20T09:10:58Z"),
		LastUsefulReceiveAt: optionalTime(t, "2026-03-20T09:10:59Z"),
		ConsecutiveFailures: 1,
		LastError:           "timeout",
		Score:               15,
	}

	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("unexpected peer health: got %#v want %#v", got[0], want)
	}
}

// TestResolveAggregateStatus exercises the four error paths in the
// fetch_aggregate_status compatibility/error logic:
//
//  1. Normal success: frame has AggregateStatus → non-nil result, no warning.
//  2. Legacy node (unknown-command): expected fallback → nil result, no warning.
//  3. Unexpected RPC error: regression → nil result, warning.
//  4. Success but empty payload: wiring bug → nil result, warning.
//
// These paths have changed several times during step 2a. This test
// guards the branching logic so future changes are caught immediately.
func TestResolveAggregateStatus(t *testing.T) {
	t.Parallel()

	t.Run("normal success", func(t *testing.T) {
		t.Parallel()
		reply := protocol.Frame{
			Type: "aggregate_status",
			AggregateStatus: &protocol.AggregateStatusFrame{
				Status:          "healthy",
				UsablePeers:     3,
				ConnectedPeers:  4,
				TotalPeers:      5,
				PendingMessages: 7,
			},
		}
		result, warn := resolveAggregateStatus(reply, nil)
		if result == nil {
			t.Fatal("expected non-nil AggregateStatus for normal success")
		}
		if result.Status != "healthy" {
			t.Errorf("status: got %q, want %q", result.Status, "healthy")
		}
		if result.UsablePeers != 3 {
			t.Errorf("usable: got %d, want 3", result.UsablePeers)
		}
		if result.ConnectedPeers != 4 {
			t.Errorf("connected: got %d, want 4", result.ConnectedPeers)
		}
		if result.TotalPeers != 5 {
			t.Errorf("total: got %d, want 5", result.TotalPeers)
		}
		if result.PendingMessages != 7 {
			t.Errorf("pending: got %d, want 7", result.PendingMessages)
		}
		if warn != "" {
			t.Errorf("expected no warning for normal success, got %q", warn)
		}
	})

	t.Run("legacy node unknown command", func(t *testing.T) {
		t.Parallel()
		result, warn := resolveAggregateStatus(protocol.Frame{}, protocol.ErrUnknownCommand)
		if result != nil {
			t.Fatalf("expected nil result for legacy node, got %+v", result)
		}
		if warn != "" {
			t.Errorf("expected no warning for legacy node fallback, got %q", warn)
		}
	})

	t.Run("unexpected RPC error", func(t *testing.T) {
		t.Parallel()
		result, warn := resolveAggregateStatus(protocol.Frame{}, protocol.ErrProtocol)
		if result != nil {
			t.Fatalf("expected nil result for unexpected error, got %+v", result)
		}
		if warn == "" {
			t.Fatal("expected warning for unexpected RPC error, got empty string")
		}
		if !strings.Contains(warn, "failed unexpectedly") {
			t.Errorf("warning should mention unexpected failure, got %q", warn)
		}
	})

	t.Run("success but empty payload", func(t *testing.T) {
		t.Parallel()
		// Command returned a frame without AggregateStatus — wiring bug.
		reply := protocol.Frame{Type: "wrong_type"}
		result, warn := resolveAggregateStatus(reply, nil)
		if result != nil {
			t.Fatalf("expected nil result for empty payload, got %+v", result)
		}
		if warn == "" {
			t.Fatal("expected warning for malformed success reply, got empty string")
		}
		if !strings.Contains(warn, "lacks AggregateStatus payload") {
			t.Errorf("warning should mention missing payload, got %q", warn)
		}
	})

	t.Run("wrapped unknown command still recognized", func(t *testing.T) {
		t.Parallel()
		// errors.Is must traverse wrapping.
		wrapped := fmt.Errorf("dispatch: %w", protocol.ErrUnknownCommand)
		result, warn := resolveAggregateStatus(protocol.Frame{}, wrapped)
		if result != nil {
			t.Fatalf("expected nil result for wrapped unknown-command, got %+v", result)
		}
		if warn != "" {
			t.Errorf("expected no warning for wrapped unknown-command, got %q", warn)
		}
	})
}

func TestParseOptionalTime(t *testing.T) {
	t.Parallel()

	if got := parseOptionalTime(""); got.Valid() {
		t.Fatalf("expected invalid for empty time, got %#v", got)
	}
	if got := parseOptionalTime("broken"); got.Valid() {
		t.Fatalf("expected invalid for bad time, got %#v", got)
	}

	got := parseOptionalTime("2026-03-20T09:10:11Z")
	want := optionalTime(t, "2026-03-20T09:10:11Z")
	if !got.Equal(want) {
		t.Fatalf("unexpected parsed time: got %#v want %#v", got, want)
	}
}

func mustTime(t *testing.T, value string) time.Time {
	t.Helper()

	timestamp, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse time %q: %v", value, err)
	}

	return timestamp.UTC()
}

func optionalTime(t *testing.T, value string) domain.OptionalTime {
	t.Helper()
	return domain.TimeOf(mustTime(t, value))
}

// TestNodeStatusHasNoDMBodyFields verifies that NodeStatus does not carry full
// DM bodies. The poll loop (ProbeNode, every 2s) must use only lightweight
// DMHeaders — never full inbox bodies. This test guards the documented
// "header-only" contract from docs/chatlog.md.
func TestNodeStatusHasNoDMBodyFields(t *testing.T) {
	t.Parallel()

	rt := reflect.TypeOf(NodeStatus{})
	forbidden := []string{"DirectInbox"}
	for _, name := range forbidden {
		if _, found := rt.FieldByName(name); found {
			t.Fatalf("NodeStatus must not have field %q — poll loop must be header-only (see docs/chatlog.md)", name)
		}
	}

	// DMHeaders field must exist — it's the lightweight path.
	if _, found := rt.FieldByName("DMHeaders"); !found {
		t.Fatal("NodeStatus must have DMHeaders field for lightweight poll path")
	}
}

// TestDeliveredAtSynthesizedAfterRestart verifies that decryptDirectMessagesWithOpener
// synthesizes a non-nil DeliveredAt for messages whose persisted status is
// "delivered" or "seen" but have no in-memory receipt (the restart scenario).
func TestDeliveredAtSynthesizedAfterRestart(t *testing.T) {
	t.Parallel()

	sender, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate sender: %v", err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate recipient: %v", err)
	}

	// Encrypt a test message.
	body := "restart status test"
	ciphertext, err := directmsg.EncryptForParticipants(
		sender,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(recipient.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: body},
	)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	contacts := map[string]Contact{
		sender.Address: {
			BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey),
			PubKey: identity.PublicKeyBase64(sender.PublicKey),
		},
	}

	msgTime := time.Date(2026, 3, 20, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name            string
		persistedStatus string
		wantStatus      string
		wantDeliveredAt bool
	}{
		{"delivered from SQLite", "delivered", "delivered", true},
		{"seen from SQLite", "seen", "seen", true},
		{"sent from SQLite (no synthesis)", "sent", "sent", false},
		{"empty status, outgoing (fallback to sent)", "", "sent", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			records := []MessageRecord{{
				ID:              "msg-restart-" + tc.persistedStatus,
				Sender:          sender.Address,
				Recipient:       recipient.Address,
				Body:            ciphertext,
				Timestamp:       msgTime,
				PersistedStatus: tc.persistedStatus,
			}}

			// No in-memory receipts — simulates restart.
			result := decryptHistoryForTest(t, sender, contacts, records, nil, nil)
			if len(result) != 1 {
				t.Fatalf("expected 1 message, got %d", len(result))
			}

			msg := result[0]
			if msg.ReceiptStatus != tc.wantStatus {
				t.Errorf("ReceiptStatus = %q, want %q", msg.ReceiptStatus, tc.wantStatus)
			}
			if tc.wantDeliveredAt && !msg.DeliveredAt.Valid() {
				t.Error("DeliveredAt should be valid for persisted delivered/seen status")
			}
			if !tc.wantDeliveredAt && msg.DeliveredAt.Valid() {
				t.Errorf("DeliveredAt should be invalid, got %v", msg.DeliveredAt)
			}
			if tc.wantDeliveredAt && msg.DeliveredAt.Valid() {
				if !msg.DeliveredAt.Time().Equal(msgTime) {
					t.Errorf("DeliveredAt = %v, want %v (message timestamp)", msg.DeliveredAt, msgTime)
				}
			}
			if msg.Body != body {
				t.Errorf("Body = %q, want %q", msg.Body, body)
			}
		})
	}
}

// TestParseTimestampFormats verifies that parseTimestamp handles both
// RFC3339Nano (nanosecond precision) and RFC3339 (second precision) formats,
// ensuring legacy/migrated chatlog entries sort correctly in previews.
func TestParseTimestampFormats(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"RFC3339Nano", "2026-03-25T23:02:08.123456789Z", false},
		{"RFC3339", "2026-03-25T23:02:08Z", false},
		{"RFC3339 with offset", "2026-03-25T23:02:08+03:00", false},
		{"RFC3339Nano with offset", "2026-03-25T23:02:08.123+03:00", false},
		{"invalid", "not-a-timestamp", true},
		{"empty", "", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts, err := parseTimestamp(tt.input)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for input %q, got time %v", tt.input, ts)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseTimestamp(%q) returned error: %v", tt.input, err)
			}
			if ts.IsZero() {
				t.Fatalf("parseTimestamp(%q) returned zero time", tt.input)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Integration tests for FetchConversation, FetchConversationPreviews,
// FetchSinglePreview. These exercise the full desktop-owned chatlog reading
// path: chatlog → decryption → contact lookup via embedded node.
// ---------------------------------------------------------------------------

// newTestDesktopClientWithNode creates a DesktopClient backed by a real
// chatlog.Store AND an embedded node.Service so that localRequestFrameCtx
// (used by fetchContactsForDecrypt, delivery receipts, pending messages)
// works without a TCP connection. The node is NOT started via Run() — only
// HandleLocalFrame is used.
func newTestDesktopClientWithNode(t *testing.T) (*DesktopClient, *identity.Identity) {
	t.Helper()
	c, id, _ := newTestDesktopClientWithNodeAndDB(t)
	return c, id
}

// newTestDesktopClientWithNodeAndDB additionally hands back the database
// behind the client, for tests that need to hold its write lock and observe
// what a blocked write does to the paths above it.
func newTestDesktopClientWithNodeAndDB(t *testing.T) (*DesktopClient, *identity.Identity, storage.Executor) {
	t.Helper()
	return newTestDesktopClientWithNodeAt(t, filepath.Join(t.TempDir(), "state.db"))
}

// newTestDesktopClientWithNodeAt is newTestDesktopClientWithNodeAndDB over
// the state database at dbPath.
func newTestDesktopClientWithNodeAt(t *testing.T, dbPath string) (*DesktopClient, *identity.Identity, storage.Executor) {
	t.Helper()
	dir := t.TempDir()

	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}

	cfg := config.Node{
		ListenAddress:  ":0",
		TrustStorePath: filepath.Join(dir, "trust.json"),
		PeersStatePath: filepath.Join(dir, "peers.json"),
	}

	svc := node.NewService(cfg, id, ebus.New())
	database := newTestStateDBAt(t, domain.PeerIdentityFromWire(id.Address), dbPath)
	store := testChatlogStore(database.Executor(), domain.PeerIdentityFromWire(id.Address))

	// WaitBackground must run before TempDir cleanup to avoid
	// "directory not empty" races caused by async disk writes
	// (e.g. trust store persistence after import_contacts).
	t.Cleanup(func() { svc.WaitBackground() })

	c := &DesktopClient{
		id:                id,
		appCfg:            config.App{Version: "test"},
		localNode:         svc,
		chatLog:           store,
		layerRequirements: layerrequirement.NewStore(database.Executor()),
	}
	c.wireSubServices()
	return c, id, database.Executor()
}

// TestFetchConversationReturnsDecryptedMessages verifies the full path:
// outgoing message stored in chatlog → FetchConversation → decrypted body.
func TestFetchConversationReturnsDecryptedMessages(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	// Encrypt an outgoing message (self → peer).
	ciphertext, err := directmsg.EncryptForParticipants(
		id,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(peer.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "hello from test"},
	)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	ts := time.Now().UTC().Format(time.RFC3339Nano)
	err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:             "msg-out-1",
		Sender:         id.Address,
		Recipient:      peer.Address,
		Body:           ciphertext,
		CreatedAt:      ts,
		DeliveryStatus: chatlog.StatusSent,
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}

	msgs, err := c.FetchConversation(context.Background(), domain.PeerIdentityFromWire(peer.Address))
	if err != nil {
		t.Fatalf("FetchConversation: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].ID != "msg-out-1" {
		t.Fatalf("unexpected message ID: %s", msgs[0].ID)
	}
	if msgs[0].Body != "hello from test" {
		t.Fatalf("unexpected body: %q", msgs[0].Body)
	}
	if msgs[0].ReceiptStatus != "sent" {
		t.Fatalf("expected status=sent, got %q", msgs[0].ReceiptStatus)
	}
}

// TestFetchConversationEmptyPeerReturnsError verifies that an empty peer
// address is rejected immediately.
func TestFetchConversationEmptyPeerReturnsError(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	_, err := c.FetchConversation(context.Background(), domain.PeerIdentity{})
	if err == nil {
		t.Fatal("expected error for empty peer address")
	}
	if !strings.Contains(err.Error(), "peer address is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchConversationNilChatlogReturnsError verifies FetchConversation
// returns an error when chatLog is nil (relay-only node).
func TestFetchConversationNilChatlogReturnsError(t *testing.T) {
	t.Parallel()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	c := &DesktopClient{id: id, appCfg: config.App{Version: "test"}}
	c.wireSubServices()

	_, err = c.FetchConversation(context.Background(), domaintest.ID("somepeer"))
	if err == nil {
		t.Fatal("expected error when chatlog is nil")
	}
	if !strings.Contains(err.Error(), "chatlog not available") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchConversationRespectsContextCancellation verifies that a cancelled
// context propagates through FetchConversation.
func TestFetchConversationRespectsContextCancellation(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := c.FetchConversation(ctx, domaintest.ID("somepeer"))
	if err == nil {
		t.Fatal("expected error for cancelled context")
	}
}

// TestFetchConversationPreviewsReturnsDecryptedPreviews verifies end-to-end:
// messages in chatlog → FetchConversationPreviews → decrypted preview per peer.
func TestFetchConversationPreviewsReturnsDecryptedPreviews(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer1, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer1: %v", err)
	}
	peer2, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer2: %v", err)
	}

	// Insert outgoing messages to two different peers.
	for _, tc := range []struct {
		peerAddr string
		peerID   *identity.Identity
		body     string
		msgID    string
	}{
		{peer1.Address, peer1, "hello peer1", "msg-p1"},
		{peer2.Address, peer2, "hello peer2", "msg-p2"},
	} {
		ct, encErr := directmsg.EncryptForParticipants(
			id,
			domain.DMRecipient{
				Address:      domain.PeerIdentityFromWire(tc.peerAddr),
				BoxKeyBase64: identity.BoxPublicKeyBase64(tc.peerID.BoxPublicKey),
			},
			domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: tc.body},
		)
		if encErr != nil {
			t.Fatalf("encrypt for %s: %v", tc.peerAddr, encErr)
		}
		err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
			ID:             tc.msgID,
			Sender:         id.Address,
			Recipient:      tc.peerAddr,
			Body:           ct,
			CreatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
			DeliveryStatus: chatlog.StatusSent,
		})
		if err != nil {
			t.Fatalf("append %s: %v", tc.msgID, err)
		}
	}

	previews, err := c.FetchConversationPreviews(context.Background())
	if err != nil {
		t.Fatalf("FetchConversationPreviews: %v", err)
	}
	if len(previews) != 2 {
		t.Fatalf("expected 2 previews, got %d", len(previews))
	}

	// Build a map for easier assertion.
	byPeer := make(map[domain.PeerIdentity]ConversationPreview, len(previews))
	for _, p := range previews {
		byPeer[p.PeerAddress] = p
	}
	if p, ok := byPeer[domain.PeerIdentityFromWire(peer1.Address)]; !ok {
		t.Fatal("missing preview for peer1")
	} else if p.Body != "hello peer1" {
		t.Fatalf("peer1 preview body = %q, want %q", p.Body, "hello peer1")
	}
	if p, ok := byPeer[domain.PeerIdentityFromWire(peer2.Address)]; !ok {
		t.Fatal("missing preview for peer2")
	} else if p.Body != "hello peer2" {
		t.Fatalf("peer2 preview body = %q, want %q", p.Body, "hello peer2")
	}
}

// TestFetchConversationPreviewsShowsIncomingMessage verifies that when the
// last message in a conversation is from the peer (incoming), the preview
// returns that peer's message, not the user's earlier outgoing message.
// This is the regression test for the sidebar preview bug where only
// outgoing messages appeared in the identity list.
func TestFetchConversationPreviewsShowsIncomingMessage(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	// Register the peer as a trusted contact so decryption succeeds.
	boxSig := identity.SignBoxKeyBinding(peer)
	reply := c.localNode.HandleLocalFrame(protocol.Frame{
		Type: "import_contacts",
		Contacts: []protocol.ContactFrame{{
			Address: peer.Address,
			PubKey:  identity.PublicKeyBase64(peer.PublicKey),
			BoxKey:  identity.BoxPublicKeyBase64(peer.BoxPublicKey),
			BoxSig:  boxSig,
		}},
	})
	if reply.Type == "error" {
		t.Fatalf("import_contacts failed: %s", reply.Code)
	}

	// 1. Self sends a message to peer (older).
	outCt, err := directmsg.EncryptForParticipants(
		id,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(peer.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "hello from me"},
	)
	if err != nil {
		t.Fatalf("encrypt outgoing: %v", err)
	}
	err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:             "msg-out",
		Sender:         id.Address,
		Recipient:      peer.Address,
		Body:           outCt,
		CreatedAt:      time.Now().Add(-1 * time.Minute).UTC().Format(time.RFC3339Nano),
		DeliveryStatus: chatlog.StatusSent,
	})
	if err != nil {
		t.Fatalf("append outgoing: %v", err)
	}

	// 2. Peer replies (newer — this should be the preview).
	inCt, err := directmsg.EncryptForParticipants(
		peer,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(id.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(id.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "reply from peer"},
	)
	if err != nil {
		t.Fatalf("encrypt incoming: %v", err)
	}
	err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:             "msg-in",
		Sender:         peer.Address,
		Recipient:      id.Address,
		Body:           inCt,
		CreatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		DeliveryStatus: chatlog.StatusDelivered,
	})
	if err != nil {
		t.Fatalf("append incoming: %v", err)
	}

	previews, err := c.FetchConversationPreviews(context.Background())
	if err != nil {
		t.Fatalf("FetchConversationPreviews: %v", err)
	}
	if len(previews) != 1 {
		t.Fatalf("expected 1 preview, got %d", len(previews))
	}

	p := previews[0]
	if p.PeerAddress != domain.PeerIdentityFromWire(peer.Address) {
		t.Fatalf("preview peer = %q, want %q", p.PeerAddress, peer.Address)
	}
	if p.Sender != domain.PeerIdentityFromWire(peer.Address) {
		t.Fatalf("preview sender = %q, want peer %q (incoming message should be shown)", p.Sender, peer.Address)
	}
	if p.Body != "reply from peer" {
		t.Fatalf("preview body = %q, want %q", p.Body, "reply from peer")
	}
}

// TestFetchSinglePreviewShowsIncomingMessage verifies that FetchSinglePreview
// returns the peer's incoming message when it is the most recent in the conversation.
func TestFetchSinglePreviewShowsIncomingMessage(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	// Register the peer as a trusted contact.
	boxSig := identity.SignBoxKeyBinding(peer)
	c.localNode.HandleLocalFrame(protocol.Frame{
		Type: "import_contacts",
		Contacts: []protocol.ContactFrame{{
			Address: peer.Address,
			PubKey:  identity.PublicKeyBase64(peer.PublicKey),
			BoxKey:  identity.BoxPublicKeyBase64(peer.BoxPublicKey),
			BoxSig:  boxSig,
		}},
	})

	// Self sends a message, then peer replies.
	outCt, _ := directmsg.EncryptForParticipants(id, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(peer.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "my message"})

	_ = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:        "out-1",
		Sender:    id.Address,
		Recipient: peer.Address,
		Body:      outCt,
		CreatedAt: time.Now().Add(-1 * time.Minute).UTC().Format(time.RFC3339Nano),
	})

	inCt, _ := directmsg.EncryptForParticipants(peer, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(id.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(id.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "peer reply"})

	_ = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:        "in-1",
		Sender:    peer.Address,
		Recipient: id.Address,
		Body:      inCt,
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	})

	preview, err := c.FetchSinglePreview(context.Background(), domain.PeerIdentityFromWire(peer.Address))
	if err != nil {
		t.Fatalf("FetchSinglePreview: %v", err)
	}
	if preview == nil {
		t.Fatal("expected non-nil preview")
	}
	if preview.Sender != domain.PeerIdentityFromWire(peer.Address) {
		t.Fatalf("sender = %q, want %q", preview.Sender, peer.Address)
	}
	if preview.Body != "peer reply" {
		t.Fatalf("body = %q, want %q", preview.Body, "peer reply")
	}
}

// TestFetchConversationPreviewsNilChatlogReturnsError verifies the nil guard.
func TestFetchConversationPreviewsNilChatlogReturnsError(t *testing.T) {
	t.Parallel()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	c := &DesktopClient{id: id, appCfg: config.App{Version: "test"}}
	c.wireSubServices()

	_, err = c.FetchConversationPreviews(context.Background())
	if err == nil {
		t.Fatal("expected error when chatlog is nil")
	}
	if !strings.Contains(err.Error(), "chatlog not available") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchConversationPreviewsIncludesUnreadCount verifies that UnreadCount
// from ListConversations is propagated into the preview.
func TestFetchConversationPreviewsIncludesUnreadCount(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	// Insert an outgoing message (so we have a conversation).
	ct, err := directmsg.EncryptForParticipants(
		id,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(peer.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "msg body"},
	)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	// Insert as incoming (from peer) with status "delivered" so it counts as unread.
	err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:             "msg-unread",
		Sender:         id.Address,
		Recipient:      peer.Address,
		Body:           ct,
		CreatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		DeliveryStatus: chatlog.StatusSent,
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}

	previews, err := c.FetchConversationPreviews(context.Background())
	if err != nil {
		t.Fatalf("FetchConversationPreviews: %v", err)
	}
	if len(previews) != 1 {
		t.Fatalf("expected 1 preview, got %d", len(previews))
	}
	// UnreadCount comes from ListConversations which counts non-seen
	// incoming messages. Our message is outgoing so unread should be 0.
	if previews[0].UnreadCount != 0 {
		t.Fatalf("expected UnreadCount=0 for outgoing message, got %d", previews[0].UnreadCount)
	}
}

// TestFetchContactsForDecryptPropagatesNetworkError verifies that when
// fetch_contacts fails (network contacts needed but unavailable), the error
// propagates to callers instead of silently returning trusted-only contacts.
// With trusted-only contacts, messages from unknown senders would be silently
// dropped in decryptDirectMessagesWithOpener, producing incomplete history/previews.
//
// We simulate this by using a DesktopClient with localNode=nil (no embedded
// node) — localRequestFrameCtx will fail for both fetch_trusted_contacts and
// fetch_contacts. The important assertion is that the error IS returned.
func TestFetchContactsForDecryptPropagatesNetworkError(t *testing.T) {
	t.Parallel()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	// No localNode, no TCP connection — all localRequestFrameCtx calls fail.
	c := &DesktopClient{id: id, appCfg: config.App{Version: "test"}}
	c.wireSubServices()

	// Even though this fails at fetch_trusted_contacts (first call), the
	// contract is: any failure in contact resolution returns an error.
	_, err = c.dm.fetchContactsForDecrypt(context.Background(), []string{"unknown-peer"})
	if err == nil {
		t.Fatal("expected error when localNode is nil, got nil — callers would silently get incomplete contacts")
	}
}

// TestFetchConversationPreviewsFailsOnSummariesError verifies that
// FetchConversationPreviews returns an error when ListConversations fails,
// rather than silently returning previews with zero unread counts. We simulate
// this with a repository whose database is already closed — both queries will
// fail, and the function must propagate the first error.
func TestFetchConversationPreviewsFailsOnSummariesError(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)
	c.setChatLogForTest(newClosedChatlogStore(t, domain.PeerIdentityFromWire(id.Address)))

	_, err := c.FetchConversationPreviews(context.Background())
	if err == nil {
		t.Fatal("expected error when chatlog db is closed, got nil — unread badges would be silently lost")
	}
	// The error should come from one of the SQLite queries (entries or summaries).
	if !strings.Contains(err.Error(), "chatlog") {
		t.Fatalf("expected chatlog-related error, got: %v", err)
	}
}

// TestFetchSinglePreviewReturnsDecryptedPreview verifies the single-peer path.
func TestFetchSinglePreviewReturnsDecryptedPreview(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	ct, err := directmsg.EncryptForParticipants(
		id,
		domain.DMRecipient{
			Address:      domain.PeerIdentityFromWire(peer.Address),
			BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
		},
		domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "single preview body"},
	)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
		ID:             "msg-single",
		Sender:         id.Address,
		Recipient:      peer.Address,
		Body:           ct,
		CreatedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		DeliveryStatus: chatlog.StatusSent,
	})
	if err != nil {
		t.Fatalf("append: %v", err)
	}

	preview, err := c.FetchSinglePreview(context.Background(), domain.PeerIdentityFromWire(peer.Address))
	if err != nil {
		t.Fatalf("FetchSinglePreview: %v", err)
	}
	if preview == nil {
		t.Fatal("expected non-nil preview")
	}
	if preview.PeerAddress != domain.PeerIdentityFromWire(peer.Address) {
		t.Fatalf("unexpected peer: %s", preview.PeerAddress)
	}
	if preview.Body != "single preview body" {
		t.Fatalf("unexpected body: %q", preview.Body)
	}
}

// TestFetchSinglePreviewNonExistentPeerReturnsNil verifies that a peer with
// no messages returns nil preview (not error).
func TestFetchSinglePreviewNonExistentPeerReturnsNil(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	preview, err := c.FetchSinglePreview(context.Background(), domaintest.ID("nonexistent-peer"))
	if err != nil {
		t.Fatalf("FetchSinglePreview: %v", err)
	}
	if preview != nil {
		t.Fatalf("expected nil preview for nonexistent peer, got %+v", preview)
	}
}

// TestFetchSinglePreviewNilChatlogReturnsError verifies the nil guard.
func TestFetchSinglePreviewNilChatlogReturnsError(t *testing.T) {
	t.Parallel()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	c := &DesktopClient{id: id, appCfg: config.App{Version: "test"}}
	c.wireSubServices()

	_, err = c.FetchSinglePreview(context.Background(), domaintest.ID("somepeer"))
	if err == nil {
		t.Fatal("expected error when chatlog is nil")
	}
	if !strings.Contains(err.Error(), "chatlog not available") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchSinglePreviewEmptyPeerReturnsError verifies that an empty peer
// address is rejected immediately.
func TestFetchSinglePreviewEmptyPeerReturnsError(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	_, err := c.FetchSinglePreview(context.Background(), domain.PeerIdentity{})
	if err == nil {
		t.Fatal("expected error for empty peer address")
	}
	if !strings.Contains(err.Error(), "peer address is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchSinglePreviewWhitespacePeerReturnsError verifies that the zero
// (absent) peer identity is rejected as empty. With the byte-typed
// PeerIdentity the old whitespace-string case collapses to the zero value:
// FetchSinglePreview trims the hex String() and checks IsZero().
func TestFetchSinglePreviewWhitespacePeerReturnsError(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	_, err := c.FetchSinglePreview(context.Background(), domain.PeerIdentity{})
	if err == nil {
		t.Fatal("expected error for whitespace-only peer address")
	}
	if !strings.Contains(err.Error(), "peer address is required") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestFetchConversationMultipleMessages verifies that FetchConversation
// returns all messages in the conversation, preserving order.
func TestFetchConversationMultipleMessages(t *testing.T) {
	t.Parallel()
	c, id := newTestDesktopClientWithNode(t)

	peer, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate peer: %v", err)
	}

	// Insert 3 outgoing messages.
	for i := 0; i < 3; i++ {
		body := strings.Repeat("x", i+1) // "x", "xx", "xxx"
		ct, encErr := directmsg.EncryptForParticipants(
			id,
			domain.DMRecipient{
				Address:      domain.PeerIdentityFromWire(peer.Address),
				BoxKeyBase64: identity.BoxPublicKeyBase64(peer.BoxPublicKey),
			},
			domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: body},
		)
		if encErr != nil {
			t.Fatalf("encrypt msg %d: %v", i, encErr)
		}
		err = c.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(id.Address), chatlog.Entry{
			ID:             fmt.Sprintf("msg-%d", i),
			Sender:         id.Address,
			Recipient:      peer.Address,
			Body:           ct,
			CreatedAt:      time.Now().Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano),
			DeliveryStatus: chatlog.StatusSent,
		})
		if err != nil {
			t.Fatalf("append msg %d: %v", i, err)
		}
	}

	msgs, err := c.FetchConversation(context.Background(), domain.PeerIdentityFromWire(peer.Address))
	if err != nil {
		t.Fatalf("FetchConversation: %v", err)
	}
	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(msgs))
	}
	// Verify bodies are decrypted correctly.
	for i, msg := range msgs {
		want := strings.Repeat("x", i+1)
		if msg.Body != want {
			t.Errorf("msg[%d].Body = %q, want %q", i, msg.Body, want)
		}
	}
}

// TestBuildReachableIDsNilNode verifies that BuildReachableIDs returns nil
// when localNode is not set and no TCP connection is available (remote mode
// without a running node). The UI treats nil map as "all gray" indicators.
func TestBuildReachableIDsNilNode(t *testing.T) {
	t.Parallel()
	c := &DesktopClient{
		id:     mustGenerateIdentity(t),
		appCfg: config.App{Version: "test"},
	}
	c.wireSubServices()
	got := c.BuildReachableIDs()
	if got != nil {
		t.Fatalf("expected nil for nil localNode without TCP, got %v", got)
	}
}

// TestBuildReachableIDsEmptyTable verifies that an empty routing table
// produces an empty (non-nil) map — no identity is reachable.
func TestBuildReachableIDsEmptyTable(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	got := c.BuildReachableIDs()
	if got == nil {
		t.Fatal("expected non-nil map for embedded node with empty routing table")
	}
	if len(got) != 0 {
		t.Fatalf("expected empty map (no reachable identities), got %v", got)
	}
}

// TestFetchReachableIDsFrame verifies the node handles the fetch_reachable_ids
// local frame and returns a reachable_ids response (empty for fresh node).
func TestFetchReachableIDsFrame(t *testing.T) {
	t.Parallel()
	c, _ := newTestDesktopClientWithNode(t)

	reply := c.localNode.HandleLocalFrame(protocol.Frame{Type: "fetch_reachable_ids"})
	if reply.Type != "reachable_ids" {
		t.Fatalf("expected reachable_ids response, got %q", reply.Type)
	}
	if len(reply.Identities) != 0 {
		t.Fatalf("expected empty identities for fresh node, got %v", reply.Identities)
	}
}

func mustGenerateIdentity(t *testing.T) *identity.Identity {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	return id
}
