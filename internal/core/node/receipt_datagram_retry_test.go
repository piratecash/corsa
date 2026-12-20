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
