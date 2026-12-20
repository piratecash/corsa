package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Refuse the first commit at each storage boundary. The next attempt writes
// through the real SQLite adapter, with the original authenticated archive.
type retryReceiptDatagramStore struct {
	*receiptDatagramStore
	updates, confirmations int
	failRead               bool
}

func (s *retryReceiptDatagramStore) LayeredReceiptBody(ctx context.Context, ref domain.MessageRef) (string, error) {
	if s.failRead {
		return "", errors.New("archive unavailable")
	}
	return s.receiptDatagramStore.LayeredReceiptBody(ctx, ref)
}

func (s *retryReceiptDatagramStore) UpdateDeliveryStatus(ctx context.Context, r protocol.DeliveryReceipt) bool {
	s.updates++
	return s.updates > 1 && s.receiptDatagramStore.UpdateDeliveryStatus(ctx, r)
}

func (s *retryReceiptDatagramStore) MarkSeenConfirmedRef(ref domain.MessageRef) error {
	s.confirmations++
	if s.confirmations == 1 {
		return errors.New("seen journal unavailable")
	}
	return s.receiptDatagramStore.MarkSeenConfirmedRef(ref)
}

func TestReceiptDatagramArchivedSeenRetry(t *testing.T) {
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Second)
	author, reader := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: reader.Address()}
	wire := sealLayeredDMForTest(t, author.identity, reader.identity, ref, "read after restart", at)
	archive := func(s *Service, mode StoreMode) (*retryReceiptDatagramStore, domain.EnvelopeFingerprint) {
		t.Helper()
		db := &retryReceiptDatagramStore{receiptDatagramStore: &receiptDatagramStore{newChatlogBackedStore(t, domain.PeerIdentityFromWire(s.Address()))}}
		s.RegisterMessageStore(db)
		s.seenAckJournal = db
		t.Cleanup(s.WaitBackground)
		h, _, err := s.envelopeReader.OpenHistorySource(s.identity, ref, identity.PublicKeyBase64(author.identity.PublicKey), wire)
		if err != nil {
			t.Fatal(err)
		}
		body, err := directmsg.SealLocalHistory(s.identity, ref, h)
		if err != nil {
			t.Fatal(err)
		}
		row := protocol.Envelope{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient, CreatedAt: at,
			Flag: protocol.MessageFlagSenderDelete, Payload: []byte(body), ReceiptSignature: h.ReceiptPolicy}
		if db.StoreMessage(ctx, row, mode) != StoreInserted {
			t.Fatal("could not save local history")
		}
		return db, h.Fingerprint
	}
	outbox, fp := archive(author, StoreModeOwnOutgoing)
	inbox, received := archive(reader, StoreModeIncoming)
	if fp.IsZero() || fp != received {
		t.Fatal("the two archives must identify the same envelope")
	}
	if updated, err := outbox.store.UpdateStatusRef(ctx, ref, chatlog.StatusDelivered); err != nil || !updated {
		t.Fatalf("set delivered: %v, %v", updated, err)
	}
	if updated, err := inbox.store.UpdateStatusRef(ctx, ref, chatlog.StatusSeen); err != nil || !updated {
		t.Fatalf("set seen: %v, %v", updated, err)
	}
	// Deliberately leave both awaitingDelivered and sentDMIDs empty. A late
	// receipt has only the exact, locally sealed history row as evidence.
	if len(author.awaitingDelivered) != 0 || author.sentDMIDs.Has(ref.Key()) {
		t.Fatal("unexpected live sender evidence")
	}
	line := func(from, to *Service, r protocol.DeliveryReceipt) string {
		t.Helper()
		return sealedReceiptTestLine(t, from, to, r, domain.DatagramClassControl)
	}
	seen := protocol.DeliveryReceipt{MessageID: id, Status: protocol.ReceiptStatusSeen, EnvelopeFingerprint: fp,
		Sender: reader.Address(), Recipient: author.Address(), DeliveredAt: at}
	// A different signer using the very same ID and fingerprint has no
	// matching row. Even the right reader cannot substitute an envelope.
	deliverReceiptTestLine(t, author, line(newDatagramLayerService(t, true), author, seen), datagram.DropHandlerRejected)
	wrong := seen
	wrong.EnvelopeFingerprint[0] ^= 1
	deliverReceiptTestLine(t, author, line(reader, author, wrong), datagram.DropHandlerRejected)
	if outbox.updates != 0 {
		t.Fatal("unmatched receipt reached storage")
	}
	checkAuthor := func(want domain.DeliveryStatus, writes int) {
		t.Helper()
		row, ok, err := outbox.store.EntryByRef(ctx, ref)
		if err != nil || !ok || row.DeliveryStatus != want || outbox.updates != writes {
			t.Fatalf("author: status=%q writes=%d err=%v, want %q and %d writes", row.DeliveryStatus, outbox.updates, err, want, writes)
		}
	}
	raw := line(reader, author, seen)
	outbox.failRead = true
	deliverReceiptTestLine(t, author, raw, datagram.DropHandlerFailed)
	checkAuthor(chatlog.StatusDelivered, 0)
	outbox.failRead = false
	deliverReceiptTestLine(t, author, raw, datagram.DropHandlerFailed)
	checkAuthor(chatlog.StatusDelivered, 1)
	deliverReceiptTestLine(t, author, raw, datagram.DropReasonUnset)
	checkAuthor(chatlog.StatusSeen, 2)
	deliverReceiptTestLine(t, author, raw, datagram.DropReplayDuplicate)
	// A new signed datagram for the same seen is an application duplicate.
	deliverReceiptTestLine(t, author, line(reader, author, seen), datagram.DropReasonUnset)
	checkAuthor(chatlog.StatusSeen, 2)

	ack := seen
	ack.Status = protocol.ReceiptStatusSeenAck
	raw = line(author, reader, ack)
	deliverReceiptTestLine(t, reader, raw, datagram.DropHandlerRejected) // no seen pending yet
	reader.deliveryMu.Lock()
	reader.registerAwaitingSeenAckLocked(seen, at)
	reader.deliveryMu.Unlock()
	raw = line(author, reader, ack)
	deliverReceiptTestLine(t, reader, raw, datagram.DropHandlerFailed)
	pending := func(want int) {
		t.Helper()
		rows, err := inbox.UnconfirmedSeen()
		if err != nil || len(rows) != want || len(reader.awaitingSeenAck) != want || inbox.updates != 0 {
			t.Fatalf("seen_ack: journal=%d live=%d updates=%d err=%v, want %d pending", len(rows), len(reader.awaitingSeenAck), inbox.updates, err, want)
		}
	}
	pending(1)
	deliverReceiptTestLine(t, reader, raw, datagram.DropReasonUnset)
	pending(0)
	if inbox.confirmations != 2 {
		t.Fatalf("got %d journal attempts, want 2", inbox.confirmations)
	}
}

func sealedReceiptTestLine(t *testing.T, from, to *Service, r protocol.DeliveryReceipt, class domain.DatagramClass) string {
	t.Helper()
	r.Sender, r.Recipient = from.Address(), to.Address()
	sealed, err := protocol.SealReceiptDatagram(networkName, from.identity, identity.BoxPublicKeyBase64(to.identity.BoxPublicKey), r)
	if err != nil {
		t.Fatal(err)
	}
	frame := newServiceDatagram(t, from, domain.PeerIdentityFromWire(to.Address()), domain.DTypeDeliveryReceipt, domain.RoutePolicyBest)
	frame.Payload, frame.Class = sealed, class
	signed, err := protocol.SignDatagram(frame, networkName, from.identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return mustDatagramLine(t, signed)
}

func deliverReceiptTestLine(t *testing.T, to *Service, raw string, reason datagram.DropReason) {
	t.Helper()
	before := datagramDropCount(to, reason)
	relay := acceptedLegacyDatagramNeighbour(domain.PeerIdentity{9}, datagramOutboundSession)
	result := to.handleDatagramFrame(t.Context(), raw, relay)
	if result.BanWorthy() || result.Accepted() != (reason == datagram.DropReasonUnset) ||
		reason != datagram.DropReasonUnset && datagramDropCount(to, reason) != before+1 {
		t.Fatalf("expected drop %v, got %+v: %v", reason, result, result.Err())
	}
}

func TestReceiptDatagramMemoryOnly(t *testing.T) {
	author, reader := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	at := time.Now().UTC().Truncate(time.Second)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	to := domain.DMRecipient{Address: domain.PeerIdentityFromWire(reader.Address()), BoxKeyBase64: identity.BoxPublicKeyBase64(reader.identity.BoxPublicKey)}
	body, err := directmsg.EncryptForMessage(author.identity, to, domain.OutgoingDM{Body: "in memory", CreatedAt: domain.TimeOf(at)}, "dm", string(id))
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := directmsg.InspectEnvelope(author.Address(), identity.PublicKeyBase64(author.identity.PublicKey), reader.Address(), body)
	if err != nil || inspection.Fingerprint.IsZero() || !inspection.Protection.IsClassic() {
		t.Fatalf("classic DM fingerprint: %v", err)
	}
	env := protocol.Envelope{Topic: "dm", ID: id, Sender: author.Address(), Recipient: reader.Address(), CreatedAt: at,
		Payload: []byte(body), ReceiptSignature: domain.ReceiptSignatureNegotiated}
	delivered := protocol.DeliveryReceipt{MessageID: id, Status: protocol.ReceiptStatusDelivered, DeliveredAt: at,
		Sender: reader.Address(), Recipient: author.Address(), EnvelopeFingerprint: inspection.Fingerprint}
	line := func(r protocol.DeliveryReceipt) string {
		t.Helper()
		return sealedReceiptTestLine(t, reader, author, r, domain.DatagramClassControl)
	}
	assertState := func(msg protocol.Envelope, r protocol.DeliveryReceipt, pending, applied bool) {
		t.Helper()
		var err error
		r.Signature, err = protocol.SignDeliveryReceipt(networkName, envelopeRef(msg), r, reader.identity)
		if err != nil {
			t.Fatal(err)
		}
		author.deliveryMu.RLock()
		defer author.deliveryMu.RUnlock()
		queued := author.awaitingDelivered[messageIdentityOf(msg)] != nil
		committed := author.seenReceipts.Has(receiptKeyOf(r))
		if queued != pending || committed != applied || len(author.receipts) != 0 {
			t.Fatalf("%s: pending=%v committed=%v backlog=%d, want pending=%v committed=%v no backlog",
				r.Status, queued, committed, len(author.receipts), pending, applied)
		}
	}
	deliverReceiptTestLine(t, author, line(delivered), datagram.DropHandlerRejected)
	assertState(env, delivered, false, false)
	author.deliveryMu.Lock()
	author.registerAwaitingDeliveredLocked(env, at, false)
	author.deliveryMu.Unlock()
	bulk := sealedReceiptTestLine(t, reader, author, delivered, domain.DatagramClassBulk)
	deliverReceiptTestLine(t, author, bulk, datagram.DropClassNotAllowedForType)
	assertState(env, delivered, true, false)
	deliverReceiptTestLine(t, author, line(delivered), datagram.DropReasonUnset)
	assertState(env, delivered, false, true)

	t.Run("strict direct dm-v2", func(t *testing.T) {
		frame := sealDMV2ForContextTest(t, author.identity, reader.identity)
		v2 := protocol.Envelope{Topic: "dm", ID: protocol.MessageID(frame.ID), Sender: frame.Sender, Recipient: frame.Recipient,
			Payload: []byte(frame.Body), ReceiptSignature: domain.ReceiptSignatureStrict}
		author.deliveryMu.Lock()
		author.registerAwaitingDeliveredLocked(v2, at, false)
		author.deliveryMu.Unlock()
		r := delivered
		r.MessageID = v2.ID
		r.EnvelopeFingerprint = sha256.Sum256(v2.Payload)
		deliverReceiptTestLine(t, author, line(r), datagram.DropHandlerRejected)
		assertState(v2, r, true, false)
	})
	seen := delivered
	seen.Status = protocol.ReceiptStatusSeen
	wrong := seen
	wrong.EnvelopeFingerprint[0] ^= 1
	deliverReceiptTestLine(t, author, line(wrong), datagram.DropHandlerRejected)
	assertState(env, seen, false, false)
	raw := line(seen)
	// Same keys, empty in-memory evidence: neither a signature nor a claimed
	// fingerprint proves that this instance sent the original message.
	restarted := NewService(author.cfg, author.identity, nil)
	t.Cleanup(restarted.WaitBackground)
	deliverReceiptTestLine(t, restarted, raw, datagram.DropHandlerRejected)
	deliverReceiptTestLine(t, author, raw, datagram.DropReasonUnset)
	assertState(env, seen, false, true)
}
