package node

import (
	"context"
	"errors"

	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

var errDMDatagramRefused = errors.New("dm: datagram not admitted")

func registerDMDatagrams(types *datagram.TypeRegistry, s *Service) error {
	if s.cfg.DisableDirectMessages || s.identity.BoxPrivateKey == nil {
		return nil
	}
	return types.Register(datagram.TypeRegistration{
		DType:       domain.DTypeDM,
		Modes:       []domain.DatagramMode{domain.DatagramModeRouted},
		Classes:     []domain.DatagramClass{domain.DatagramClassBulk},
		Payload:     datagram.PayloadSchema{Name: string(domain.DTypeDM), Version: 1},
		SenderProof: datagram.SenderIndependentOfIngress,
		Handler:     datagram.HandlerFunc(s.acceptDMDatagram),
	})
}

func (s *Service) encodeDMDatagram(e protocol.Envelope) ([]byte, error) {
	dst, err := domain.ParsePeerIdentity(e.Recipient)
	if err != nil || dst.IsZero() || dst.String() != e.Recipient || e.Sender != s.identity.Address ||
		e.Recipient == e.Sender || e.Topic != "dm" || e.CreatedAt.IsZero() || !e.ReceiptSignature.AllowsNegotiatedDelivery() ||
		len(e.Payload) > domain.MaxRelayMessageBodyBytes || directmsg.HasV2EnvelopePrefix(e.Payload) {
		return nil, errDMDatagramRefused
	}
	frame := ownDMFrame(e)
	frame.PubKey = identity.PublicKeyBase64(s.identity.PublicKey)
	frame.BoxKey, frame.BoxSig = s.selfBoxKey, s.selfBoxSig
	if _, err := incomingMessageFromFrame(frame); err != nil {
		return nil, errDMDatagramRefused
	}
	plain, policy, err := s.envelopeReader.ReadForMessage(s.identity, envelopeRef(e), frame.PubKey, frame.Body)
	if err != nil || plain == nil || domain.DMCommand(plain.Command).IsControl() || policy != e.ReceiptSignature {
		return nil, errDMDatagramRefused
	}
	// A first contact can have a verified introduction without an address
	// book entry. Never request keys or change contact state on this path.
	box, ok := s.trust.contactBoxKey(dst)
	if !ok {
		s.knowledgeMu.RLock()
		pub, key, sig := s.pubKeys[e.Recipient], s.boxKeys[e.Recipient], s.boxSigs[e.Recipient]
		s.knowledgeMu.RUnlock()
		if identity.VerifyBoxKeyBinding(e.Recipient, pub, key, sig) != nil {
			return nil, errDMDatagramRefused
		}
		box = key
	}
	return protocol.SealDMDatagram(domain.NetworkID(networkName), box, frame)
}

// Only the normal delivery and confirmed duplicate branches authorize
// a receipt. A silent drop may return the same store result as a duplicate.
type dmDatagramAdmission struct {
	fingerprint domain.EnvelopeFingerprint
	delivered   bool
	duplicate   bool
}

func (s *Service) acceptDMDatagram(ctx context.Context, delivery datagram.DeliveryContext, sealed []byte) datagram.HandlerResult {
	if err := ctx.Err(); err != nil {
		return datagram.FailDelivery(err)
	}
	src, signed := delivery.Header().SignedSrc()
	dst, addressed := delivery.Header().Destination()
	if !signed || !addressed || dst != delivery.LocalIdentity() || dst.String() != s.identity.Address || s.cfg.DisableDirectMessages {
		return datagram.RejectDelivery(errDMDatagramRefused)
	}
	frame, err := protocol.OpenDMDatagram(domain.NetworkID(networkName), s.identity, src, sealed)
	if err != nil {
		return datagram.RejectDelivery(errDMDatagramRefused)
	}
	msg, err := incomingMessageFromFrame(frame)
	if err != nil || msg.CreatedAt.IsZero() || msg.Body != frame.Body || directmsg.HasV2EnvelopePrefix([]byte(msg.Body)) ||
		validateAttachedSenderPubKey(msg) != nil || !attachedBoxPairValid(msg, msg.SenderPubKey) {
		return datagram.RejectDelivery(errDMDatagramRefused)
	}
	// No ViaIdentity: a routed signature is not presence evidence.
	var admission dmDatagramAdmission
	msg.datagramDM = &admission
	_, _, code := s.storeIncomingMessage(ctx, msg, true)
	if code == protocol.ErrCodeStoreDeferred || code == protocol.ErrCodeStoreFailed {
		return datagram.FailDelivery(errDMDatagramRefused)
	}
	if code != "" || !admission.delivered || admission.fingerprint.IsZero() {
		return datagram.RejectDelivery(errDMDatagramRefused)
	}
	receipt := deliveredReceiptFor(s.identity.Address, msg)
	receipt.NegotiatedSignature = true
	if admission.duplicate {
		// A matching tuple alone says nothing about the signed copies.
		binding, err := s.bindReceiptDatagram(ctx, receipt)
		if err != nil && !errors.Is(err, errReceiptUnmatched) {
			return datagram.FailDelivery(errDMDatagramRefused)
		}
		if err != nil || binding.fingerprint != admission.fingerprint {
			return datagram.RejectDelivery(errDMDatagramRefused)
		}
	}
	s.goBackground(func() {
		defer crashlog.DeferRecover()
		signed, ok := s.prepareOwnDeliveryReceipt(s.runCtx, receipt, true)
		if !ok || !signed.EnvelopeFingerprint.IsZero() && signed.EnvelopeFingerprint != admission.fingerprint {
			return
		}
		if admission.duplicate {
			s.noteReceiptRetry(signed)
		} else {
			// A receipt datagram re-signs even classic receipts. Bind that
			// attempt to this admission if the stored row changed meanwhile.
			bound := signed
			bound.EnvelopeFingerprint = admission.fingerprint
			if s.sendReceiptDatagram(s.runCtx, bound) {
				return
			}
		}
		s.distributeReceiptStandard(signed)
	})
	return datagram.AcceptDelivery()
}
