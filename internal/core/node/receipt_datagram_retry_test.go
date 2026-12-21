package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Run a deterministic retry replacement in the window where a successful
// store or journal write has released deliveryMu but finishReceipt has not run.
type replacingReceiptStore struct {
	MessageStore
	SeenAckJournal
	body    string
	onWrite func()
}

func (s *replacingReceiptStore) LayeredReceiptBody(context.Context, domain.MessageRef) (string, error) {
	return s.body, nil
}

func (s *replacingReceiptStore) UpdateDeliveryStatus(context.Context, protocol.DeliveryReceipt) bool {
	s.onWrite()
	return true
}

func (s *replacingReceiptStore) MarkSeenConfirmedRef(domain.MessageRef) error {
	s.onWrite()
	return nil
}

func TestReceiptDatagramKeepsReplacementRetry(t *testing.T) {
	ctx := t.Context()
	author, reader := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	at := time.Now().UTC().Truncate(time.Second)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: reader.Address()}
	wire := sealLayeredDMForTest(t, author.identity, reader.identity, ref, "receipt retry", at)
	h, _, err := reader.envelopeReader.OpenHistorySource(reader.identity, ref, identity.PublicKeyBase64(author.identity.PublicKey), wire)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := directmsg.SealLocalHistory(reader.identity, ref, h)
	if err != nil {
		t.Fatal(err)
	}
	open := func(from, to *Service, status string) protocol.DeliveryReceipt {
		t.Helper()
		r := protocol.DeliveryReceipt{MessageID: id, Sender: from.Address(), Recipient: to.Address(), Status: status,
			DeliveredAt: at, EnvelopeFingerprint: h.Fingerprint}
		sealed, err := protocol.SealReceiptDatagram(networkName, from.identity, identity.BoxPublicKeyBase64(to.identity.BoxPublicKey), r)
		if err != nil {
			t.Fatal(err)
		}
		got, err := protocol.OpenReceiptDatagram(networkName, to.identity, domain.PeerIdentityFromWire(from.Address()), sealed)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	reject := func(s *Service, r protocol.DeliveryReceipt) {
		t.Helper()
		if got := s.acceptReceiptDatagram(ctx, r); got.Outcome() != datagram.HandlerRejected || s.receiptAlreadySeen(r) {
			t.Fatalf("%s changed state on a stale binding: %+v", r.Status, got)
		}
	}

	delivered := open(reader, author, protocol.ReceiptStatusDelivered)
	key := madeByMessageRecipient(delivered)
	env := protocol.Envelope{Topic: ref.Topic, ID: id, Sender: ref.Sender, Recipient: ref.Recipient,
		Payload: []byte(wire), CreatedAt: at, ReceiptSignature: h.ReceiptPolicy}
	author.awaitingDelivered[key] = &deliveryRetryEntry{Envelope: env}
	next := &deliveryRetryEntry{Envelope: env}
	author.RegisterMessageStore(&replacingReceiptStore{body: wire, onWrite: func() {
		author.deliveryMu.Lock()
		author.awaitingDelivered[key] = next
		author.deliveryMu.Unlock()
	}})
	reject(author, delivered)
	if author.awaitingDelivered[key] != next {
		t.Fatal("delivery did not preserve the new retry")
	}

	ack := open(author, reader, protocol.ReceiptStatusSeenAck)
	seen := open(reader, author, protocol.ReceiptStatusSeen)
	seen.EnvelopeFingerprint[0] ^= 1
	old := &seenAckRetryEntry{Receipt: seen}
	reader.awaitingSeenAck[key] = old
	db := &replacingReceiptStore{body: archive, onWrite: func() { t.Fatal("wrong envelope reached the journal") }}
	reader.RegisterMessageStore(db)
	reader.seenAckJournal = db
	reject(reader, ack)
	if reader.awaitingSeenAck[key] != old {
		t.Fatal("wrong envelope removed the seen retry")
	}

	old.Receipt.EnvelopeFingerprint = h.Fingerprint
	replacement := &seenAckRetryEntry{Receipt: old.Receipt}
	db.onWrite = func() {
		reader.deliveryMu.Lock()
		reader.awaitingSeenAck[key] = replacement
		reader.deliveryMu.Unlock()
	}
	reject(reader, ack)
	if reader.awaitingSeenAck[key] != replacement {
		t.Fatal("seen_ack did not preserve the new retry")
	}
}

// A verified record establishes support, not a route. With no live
// neighbours the receipt must still be eligible for its ordinary sender.
func TestReceiptDatagramSelectionNoRoute(t *testing.T) {
	author, reader := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	at := time.Now().UTC().Truncate(time.Second)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	dst := domain.PeerIdentityFromWire(reader.Address())
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: reader.Address()}
	wire := sealLayeredDMForTest(t, author.identity, reader.identity, ref, "read", at)
	env := protocol.Envelope{Topic: ref.Topic, ID: id, Sender: ref.Sender, Recipient: ref.Recipient, Payload: []byte(wire),
		CreatedAt: at, ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
	author.deliveryMu.Lock()
	author.rememberSentReceiptPolicyLocked(env)
	author.deliveryMu.Unlock()
	ack, ok := author.prepareOwnDeliveryReceipt(t.Context(), protocol.DeliveryReceipt{MessageID: id,
		Status: protocol.ReceiptStatusSeenAck, DeliveredAt: at, Sender: ref.Sender, Recipient: ref.Recipient}, true)
	if !ok || !ack.NegotiatedSignature || ack.EnvelopeFingerprint.IsZero() {
		t.Fatal("expected a signed, envelope-bound acknowledgment")
	}
	addLocalContact(t, author, reader.identity)
	if err := author.SetDatagramPeers(domain.DTypeDeliveryReceipt, dst); err != nil {
		t.Fatal(err)
	}
	checkFallback := func(r protocol.DeliveryReceipt, attempts uint64) {
		t.Helper()
		if author.sendReceiptDatagram(t.Context(), r) {
			t.Fatal("no-route ack suppressed its ordinary return path")
		}
		c := author.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderDeliveryReceipt.String()]
		if c.Attempts != attempts || c.NoRoute != attempts {
			t.Fatalf("want %d no-route attempts, got %+v", attempts, c)
		}
	}
	checkFallback(ack, 0) // keys alone do not declare receipt support
	record, _ := reader.SelfIdentityRecord()
	network := author.datagramLayer().network
	body, err := protocol.VerifyIdentityRecord(record, network, dst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := author.adoptLiveLayerRecord(network, record, body, time.Now()); err != nil {
		t.Fatal(err)
	}
	stale := ack
	stale.EnvelopeFingerprint[0] ^= 1
	checkFallback(stale, 0) // a resend may not re-sign a different envelope
	checkFallback(ack, 1)
	if err := author.SetDatagramPeers(domain.DTypeDeliveryReceipt); err != nil {
		t.Fatal(err)
	}
	checkFallback(ack, 1) // deselected before retry
}
