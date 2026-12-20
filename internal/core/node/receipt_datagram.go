package node

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

var (
	errReceiptUnmatched = errors.New("delivery_receipt: no matching local envelope")
	errReceiptDeferred  = errors.New("delivery_receipt: local commit deferred")
)

func registerReceiptDatagrams(types *datagram.TypeRegistry, s *Service, network domain.NetworkID) error {
	return types.Register(datagram.TypeRegistration{
		DType:       domain.DTypeDeliveryReceipt,
		Modes:       []domain.DatagramMode{domain.DatagramModeRouted},
		Classes:     []domain.DatagramClass{domain.DatagramClassControl},
		Payload:     datagram.PayloadSchema{Name: string(domain.DTypeDeliveryReceipt), Version: 1},
		SenderProof: datagram.SenderIndependentOfIngress,
		Handler: datagram.HandlerFunc(func(ctx context.Context, delivery datagram.DeliveryContext, sealed []byte) datagram.HandlerResult {
			src, ok := delivery.Header().SignedSrc()
			if !ok {
				return datagram.RejectDelivery(protocol.ErrReceiptSignature)
			}
			receipt, err := protocol.OpenReceiptDatagram(network, s.identity, src, sealed)
			if err != nil {
				return datagram.RejectDelivery(err)
			}
			return s.acceptReceiptDatagram(ctx, receipt)
		}),
	})
}

// The local copy is authoritative even when the peer signed a different
// envelope with exactly the same message ID and endpoints.
type receiptDatagramBinding struct {
	fingerprint domain.EnvelopeFingerprint
	durable     bool
	pending     *deliveryRetryEntry
	seen        *seenAckRetryEntry
}

// With deliveryMu held. A retry installed after the read must get its own
// envelope check. A disappearing retry is normal on concurrent delivery.
func (b *receiptDatagramBinding) stillCurrentLocked(s *Service, r protocol.DeliveryReceipt) bool {
	if r.Status == protocol.ReceiptStatusSeenAck {
		entry := s.awaitingSeenAck[madeByMessageAuthor(r)]
		if entry == nil {
			return true // shared dedup and unsolicited-ack checks still apply
		}
		fp := entry.Receipt.EnvelopeFingerprint
		return entry == b.seen && (fp.IsZero() || fp == b.fingerprint)
	}
	current := s.awaitingDelivered[madeByMessageRecipient(r)]
	return current == nil || current == b.pending
}

func (s *Service) acceptReceiptDatagram(ctx context.Context, receipt protocol.DeliveryReceipt) datagram.HandlerResult {
	if err := ctx.Err(); err != nil {
		return datagram.FailDelivery(err)
	}
	binding, err := s.bindReceiptDatagram(ctx, receipt)
	if err != nil {
		if errors.Is(err, errReceiptUnmatched) {
			return datagram.RejectDelivery(err)
		}
		return datagram.FailDelivery(errReceiptDeferred)
	}
	if binding.fingerprint != receipt.EnvelopeFingerprint {
		return datagram.RejectDelivery(errReceiptUnmatched)
	}
	receipt.EnvelopeFingerprint = binding.fingerprint
	// These receipts terminate here. Do not populate a relay backlog or emit
	// ack_delete. The regular receipt and its duplicate share a dedup key.
	receipt.NegotiatedSignature = true
	result := s.storeAuthenticatedReceipt(ctx, receipt, nil, nil, &binding)
	switch {
	case !result.ackable:
		return datagram.FailDelivery(errReceiptDeferred)
	case result.stored || result.duplicate:
		return datagram.AcceptDelivery()
	default:
		return datagram.RejectDelivery(errReceiptUnmatched)
	}
}

func (s *Service) bindReceiptDatagram(ctx context.Context, r protocol.DeliveryReceipt) (receiptDatagramBinding, error) {
	var b receiptDatagramBinding
	id, ok := confirmedMessageOf(r)
	if !ok {
		return b, errReceiptUnmatched
	}
	ref := deliveryMessageRef(id)
	// A verified seen_ack can supply the original author's public key on
	// cache loss. Outbound test sends still need a locally known key.
	var authorKey string
	if r.Status == protocol.ReceiptStatusSeenAck && r.Recipient == s.identity.Address {
		authorKey = r.SignerPublicKey
	}
	s.deliveryMu.RLock()
	b.pending = s.awaitingDelivered[id]
	b.seen = s.awaitingSeenAck[id]
	cached := s.signedSentDMIDs[ref.Key()]
	var active string
	if b.pending != nil {
		active = string(b.pending.Envelope.Payload)
	}
	s.deliveryMu.RUnlock()
	if s.messageStore != nil {
		store, ok := s.messageStore.(layeredReceiptStore)
		if !ok {
			return b, errReceiptUnmatched
		}
		body, err := store.LayeredReceiptBody(ctx, ref)
		if errors.Is(err, sql.ErrNoRows) {
			return b, errReceiptUnmatched
		}
		if err != nil {
			return b, err
		}
		b.fingerprint, err = s.receiptDatagramFingerprint(ref, body, authorKey)
		if err != nil {
			return b, err
		}
		b.durable = true
	} else if b.pending == nil {
		b.fingerprint = cached.envelope.fingerprint
		if b.fingerprint.IsZero() {
			s.gossipMu.RLock()
			var body string
			for _, msg := range s.topics[ref.Topic] {
				if envelopeRef(msg) == ref {
					body = string(msg.Payload)
					break
				}
			}
			s.gossipMu.RUnlock()
			var err error
			b.fingerprint, err = s.receiptDatagramFingerprint(ref, body, authorKey)
			if err != nil {
				return b, err
			}
		}
	}
	if b.pending != nil {
		fp, err := s.receiptDatagramFingerprint(ref, active, authorKey)
		if err != nil || b.durable && b.fingerprint != fp {
			return b, errReceiptUnmatched
		}
		b.fingerprint = fp
	}
	return b, nil
}

func (s *Service) receiptDatagramFingerprint(ref domain.MessageRef, body, pub string) (domain.EnvelopeFingerprint, error) {
	var zero domain.EnvelopeFingerprint
	// Direct dm-v2 has a socket-bound receipt protocol of its own.
	if body == "" || directmsg.HasV2EnvelopePrefix([]byte(body)) {
		return zero, errReceiptUnmatched
	}
	if directmsg.IsLocalHistory(body) {
		h, err := directmsg.OpenLocalHistory(s.identity, ref, body)
		if err != nil || h.V2 || h.Fingerprint.IsZero() {
			return zero, errReceiptUnmatched
		}
		return h.Fingerprint, nil
	}
	if ref.Sender == s.identity.Address {
		pub = identity.PublicKeyBase64(s.identity.PublicKey)
	} else if pub == "" {
		pub, _ = s.knownPubKey(ref.Sender)
	}
	inspection, err := directmsg.InspectEnvelope(ref.Sender, pub, ref.Recipient, body)
	if err != nil || inspection.Fingerprint.IsZero() {
		return zero, errReceiptUnmatched
	}
	return inspection.Fingerprint, nil
}

// Explicit single-peer exercise only. Ordinary receipt creation and retries
// never call this method. The signed destination declaration is mandatory.
func (s *Service) sendReceiptDatagram(ctx context.Context, r protocol.DeliveryReceipt) error {
	layer := s.datagramLayer()
	peer, err := domain.ParsePeerIdentity(r.Recipient)
	if err != nil || peer.IsZero() || layer == nil || r.Sender != s.identity.Address || s.isSelfIdentity(peer) || s.trust == nil ||
		!s.datagramTypeConfirmed(layer, peer, domain.DTypeDeliveryReceipt, time.Time{}) {
		return errReceiptUnmatched
	}
	box, ok := s.trust.contactBoxKey(peer)
	if !ok {
		return errReceiptUnmatched
	}
	binding, err := s.bindReceiptDatagram(ctx, r)
	if err != nil {
		return err
	}
	r.EnvelopeFingerprint = binding.fingerprint
	r.DeliveredAt = r.DeliveredAt.UTC().Truncate(time.Second)
	sealed, err := protocol.SealReceiptDatagram(layer.network, s.identity, box, r)
	if err != nil {
		return err
	}
	builder, err := datagram.NewRoutedFrameBuilder(datagram.RoutedFrameBuilderConfig{
		Network: layer.network, LocalID: layer.localID, PrivateKey: s.identity.PrivateKey,
	})
	if err != nil {
		return err
	}
	frame, err := builder.Build(datagram.RoutedFrameOpts{Dst: peer, DType: domain.DTypeDeliveryReceipt, Class: domain.DatagramClassControl, RoutePolicy: domain.RoutePolicyBest, Payload: sealed})
	if err != nil {
		return err
	}
	outcome := layer.pipeline.SendLocal(ctx, datagram.LocalSenderDeliveryReceipt, datagram.LocalSendOpts{Frame: frame})
	if outcome.Kind() != datagram.SendQueued {
		return fmt.Errorf("delivery_receipt: %s", outcome.String())
	}
	return nil
}
