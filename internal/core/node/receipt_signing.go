package node

import (
	"context"
	"encoding/json"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// SupportsSignedReceipts reports the negotiated capability of a proved
// connection to the final recipient, rather than a relay advertisement.
func (s *Service) SupportsSignedReceipts(peer domain.PeerIdentity) bool {
	if peer.IsZero() {
		return false
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	return s.provenPeerWriterLocked(peer, domain.CapSignedDirectReceiptsV1) != nil
}

// localReceiptSignaturePolicy is the receipt policy of a message this node
// sent or received. A node with a store asks the store, which answers after
// a restart too. A node without one (corsa-node) answers from what it holds
// in memory, where admission recorded the policy of the authenticated
// envelope — layered_strict included, decided without decryption.
func (s *Service) localReceiptSignaturePolicy(ctx context.Context, ref domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	if s.messageStore != nil {
		return s.messageStore.ReceiptSignaturePolicy(ctx, ref)
	}
	return s.liveReceiptSignaturePolicy(ref), nil
}

// liveReceiptSignaturePolicy reads deliveryMu and gossipMu one after the
// other, never together; the caller holds neither.
func (s *Service) liveReceiptSignaturePolicy(ref domain.MessageRef) domain.ReceiptSignaturePolicy {
	s.deliveryMu.RLock()
	sentPolicy, sent := s.signedSentDMIDs[ref.Key()]
	id := messageIdentity{MessageID: protocol.MessageID(ref.ID), Sender: ref.Sender, Recipient: ref.Recipient}
	// The retry can outlive the bounded sent-ID cache.
	if pending := s.awaitingDelivered[id]; pending != nil && pending.Envelope.ReceiptSignature == domain.ReceiptSignatureLayeredStrict {
		s.deliveryMu.RUnlock()
		return domain.ReceiptSignatureLayeredStrict
	}
	seen := s.awaitingSeenAck[id]
	protectedSeen := seen != nil && seen.Receipt.NegotiatedSignature
	s.deliveryMu.RUnlock()
	if sent && sentPolicy.policy.RequiresSignature() {
		return sentPolicy.policy
	}
	if policy, held := s.heldReceiptSignaturePolicy(ref); held {
		return policy
	}
	if protectedSeen {
		return domain.ReceiptSignatureNegotiated
	}
	return domain.ReceiptSignatureUnsigned
}

// heldReceiptSignaturePolicy is the signature-requiring policy of a message
// still in the backlog. The caller holds no domain mutex.
func (s *Service) heldReceiptSignaturePolicy(ref domain.MessageRef) (domain.ReceiptSignaturePolicy, bool) {
	s.gossipMu.RLock()
	defer s.gossipMu.RUnlock()
	for _, message := range s.topics[ref.Topic] {
		if message.ReceiptSignature.RequiresSignature() && envelopeRef(message) == ref {
			return message.ReceiptSignature, true
		}
	}
	return 0, false
}

type sentReceiptBinding struct {
	policy   domain.ReceiptSignaturePolicy
	envelope receiptEnvelope
}

// Only the locally authenticated envelope selects the transcript domain.
// A peer, including a relay, cannot choose it via a receipt frame.
type receiptEnvelope struct {
	fingerprint domain.EnvelopeFingerprint
}

// A store which accepts layered messages must return the actual persisted
// envelope, including on duplicate delivery and after a restart.
type layeredReceiptStore interface {
	LayeredReceiptBody(context.Context, domain.MessageRef) (string, error)
}

// receiptEnvelope looks up the envelope independently of the receipt.
// A missing body or key for a layered row must never select the v1 transcript.
func (s *Service) receiptEnvelope(ctx context.Context, ref domain.MessageRef, policy domain.ReceiptSignaturePolicy) (receiptEnvelope, error) {
	if policy != domain.ReceiptSignatureLayeredStrict {
		return receiptEnvelope{}, nil
	}
	var body string
	if s.messageStore != nil {
		store, ok := s.messageStore.(layeredReceiptStore)
		if !ok {
			return receiptEnvelope{}, protocol.ErrReceiptSignature
		}
		var err error
		body, err = store.LayeredReceiptBody(ctx, ref)
		if err != nil {
			return receiptEnvelope{}, err
		}
		if directmsg.IsLocalHistory(body) {
			h, err := directmsg.OpenLocalHistory(s.identity, ref, body)
			if err != nil || h.ReceiptPolicy != policy || h.Fingerprint.IsZero() {
				return receiptEnvelope{}, protocol.ErrReceiptSignature
			}
			if _, layered := h.Protection.LayerProfile(); !layered {
				return receiptEnvelope{}, protocol.ErrReceiptSignature
			}
			return receiptEnvelope{fingerprint: h.Fingerprint}, nil
		}
	} else {
		s.deliveryMu.RLock()
		sent := s.signedSentDMIDs[ref.Key()]
		id := messageIdentity{MessageID: protocol.MessageID(ref.ID), Sender: ref.Sender, Recipient: ref.Recipient}
		if sent.policy != domain.ReceiptSignatureLayeredStrict {
			sent.envelope = receiptEnvelope{}
		}
		if pending := s.awaitingDelivered[id]; pending != nil && sent.envelope.fingerprint.IsZero() {
			body = string(pending.Envelope.Payload)
		}
		s.deliveryMu.RUnlock()
		if body != "" {
			return s.layeredReceiptEnvelope(ref, body)
		}
		if !sent.envelope.fingerprint.IsZero() {
			return sent.envelope, nil
		}
		s.gossipMu.RLock()
		for _, msg := range s.topics[ref.Topic] {
			if envelopeRef(msg) == ref {
				body = string(msg.Payload)
				break
			}
		}
		s.gossipMu.RUnlock()
	}
	return s.layeredReceiptEnvelope(ref, body)
}

func (s *Service) layeredReceiptEnvelope(ref domain.MessageRef, body string) (receiptEnvelope, error) {
	pub := identity.PublicKeyBase64(s.identity.PublicKey)
	if ref.Sender != s.identity.Address {
		pub, _ = s.knownPubKey(ref.Sender)
	}
	inspection, err := directmsg.InspectEnvelope(ref.Sender, pub, ref.Recipient, body)
	if _, ok := inspection.Protection.LayerProfile(); err != nil || !ok || inspection.Fingerprint.IsZero() {
		return receiptEnvelope{}, protocol.ErrReceiptSignature
	}
	return receiptEnvelope{fingerprint: inspection.Fingerprint}, nil
}

// rememberSentReceiptPolicyLocked keeps the requirement alive as long as the
// sent id may admit a late receipt, even after delivered clears its retry.
// The caller holds deliveryMu, which also protects the sent-id LRU callback.
func (s *Service) rememberSentReceiptPolicyLocked(message protocol.Envelope) {
	// A repeated registration cannot replace the envelope of an active
	// retry. Late seen still needs this binding after delivered retires it.
	if active := s.awaitingDelivered[messageIdentityOf(message)]; active != nil {
		message = active.Envelope
	}
	key := envelopeRef(message).Key()
	cacheClassic := s.messageStore == nil && s.cfg.EnableDatagramV1 &&
		(message.ReceiptSignature == domain.ReceiptSignatureNegotiated || message.ReceiptSignature == domain.ReceiptSignatureUnsigned)
	if message.ReceiptSignature.RequiresSignature() || cacheClassic {
		if s.signedSentDMIDs == nil {
			s.signedSentDMIDs = make(map[string]sentReceiptBinding)
			s.sentDMIDs.onEvict = func(key string) { delete(s.signedSentDMIDs, key) }
		}
		binding := sentReceiptBinding{policy: message.ReceiptSignature}
		if s.messageStore == nil && binding.policy == domain.ReceiptSignatureLayeredStrict {
			// Keep the strict policy even if a damaged envelope has no usable fingerprint.
			binding.envelope, _ = s.layeredReceiptEnvelope(envelopeRef(message), string(message.Payload))
		}
		if cacheClassic {
			binding.envelope.fingerprint, _ = s.receiptDatagramFingerprint(envelopeRef(message), string(message.Payload), "")
		}
		s.signedSentDMIDs[key] = binding
	}
	s.sentDMIDs.Add(key)
}

// A retry may become visible between the policy read and taking deliveryMu,
// or be reseeded with a stricter policy than its persisted metadata.
func (s *Service) missingLiveEnvelopeBindingLocked(receipt protocol.DeliveryReceipt) bool {
	if receipt.Recipient != s.identity.Address || !receipt.EnvelopeFingerprint.IsZero() || receipt.Status == protocol.ReceiptStatusSeenAck {
		return false
	}
	id := madeByMessageRecipient(receipt)
	if pending := s.awaitingDelivered[id]; pending != nil && pending.Envelope.ReceiptSignature == domain.ReceiptSignatureLayeredStrict {
		return true
	}
	return s.signedSentDMIDs[deliveryMessageRef(id).Key()].policy == domain.ReceiptSignatureLayeredStrict
}

// requiresLiveReceiptSignatureLocked covers in-memory delivery queues and
// late receipts for recently sent messages.
// The caller holds peerMu and deliveryMu.
func (s *Service) requiresLiveReceiptSignatureLocked(receipt protocol.DeliveryReceipt, provedLegacyDirect bool) bool {
	id, ok := confirmedMessageOf(receipt)
	if !ok {
		return false
	}
	if receipt.Status == protocol.ReceiptStatusSeenAck {
		entry := s.awaitingSeenAck[id]
		return entry != nil && entry.Receipt.Signature != "" && (!provedLegacyDirect || !entry.Receipt.NegotiatedSignature)
	}
	if entry := s.awaitingDelivered[id]; entry != nil &&
		(directmsg.HasV2EnvelopePrefix(entry.Envelope.Payload) || !entry.Envelope.ReceiptSignature.AcceptsUnsignedReceipt(provedLegacyDirect)) {
		return true
	}
	policy, sent := s.signedSentDMIDs[deliveryMessageRef(id).Key()]
	return sent && !policy.policy.AcceptsUnsignedReceipt(provedLegacyDirect)
}

func (s *Service) sendNegotiatedSignedReceipt(receipt protocol.DeliveryReceipt) {
	if receipt.Signature == "" || receipt.Sender != s.identity.Address {
		return
	}
	peer, err := domain.ParsePeerIdentity(receipt.Recipient)
	if err != nil || peer.IsZero() {
		return
	}
	if !s.sendReceiptDirect(receipt, domain.CapSignedDirectReceiptsV1) {
		s.sendSignedReceiptControl(peer, receipt)
	} else if receipt.Status == protocol.ReceiptStatusSeen && s.dhtPrimary() {
		s.refreshAfterSeen(peer)
	}
}

func (s *Service) sendReceiptDirect(receipt protocol.DeliveryReceipt, capability domain.Capability) bool {
	peer, err := domain.ParsePeerIdentity(receipt.Recipient)
	if err != nil || peer.IsZero() {
		return false
	}
	data, err := protocol.MarshalFrameLineBytes(relayReceiptFrame(receipt))
	if err != nil {
		return false
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	writer := s.provenPeerWriterLocked(peer, capability)
	return writer != nil && writer.SendRaw(data) == netcore.SendOK
}

const (
	signedReceiptControlCommand = "signed_delivery_receipt"
	// Covers the canonical receipt (short JSON and one signature) and its
	// two sealed copies without admitting general control DMs at this size.
	maxSignedReceiptControlBody = 4 << 10
)

// Legacy relays preserve the sealed body of a control DM even though they do
// not preserve the extra fields of a receipt. The original retry owner sends
// a fresh carrier on the next attempt if this live route drops the packet.
func (s *Service) sendSignedReceiptControl(peer domain.PeerIdentity, receipt protocol.DeliveryReceipt) {
	s.knowledgeMu.RLock()
	box, pub, binding := s.boxKeys[receipt.Recipient], s.pubKeys[receipt.Recipient], s.boxSigs[receipt.Recipient]
	s.knowledgeMu.RUnlock()
	if identity.VerifyBoxKeyBinding(receipt.Recipient, pub, box, binding) != nil {
		return
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		return
	}
	payload, err := json.Marshal(receiptFrame(receipt))
	if err != nil {
		return
	}
	// One moment for the sealed copies and the frame around them.
	createdAt := time.Now().UTC().Truncate(time.Second)
	body, err := directmsg.EncryptForMessage(s.identity, domain.DMRecipient{Address: peer, BoxKeyBase64: box},
		domain.OutgoingDM{Command: signedReceiptControlCommand, CommandData: string(payload), CreatedAt: domain.TimeOf(createdAt)}, protocol.TopicControlDM, string(id))
	if err != nil || len(body) > maxSignedReceiptControlBody {
		return
	}
	// Keep the signed acknowledgment on the same D4 stream. A fresh
	// reverse lookup would consume a third relay slot for one exchange.
	if s.dhtPrimary() && receipt.Status == protocol.ReceiptStatusSeen {
		s.startD4Control(protocol.Envelope{
			Topic: protocol.TopicControlDM, ID: id, Sender: receipt.Sender, Recipient: receipt.Recipient,
			Flag: protocol.MessageFlagSenderDelete, Payload: []byte(body), CreatedAt: createdAt,
		}, receipt.MessageID)
		return
	}
	// The Service lifecycle owns this send: receipts are distributed by
	// background and retry work that no request outlives.
	s.storeMessageFrame(s.runCtx, protocol.Frame{
		Type: "send_control_message", Topic: protocol.TopicControlDM, ID: string(id), Address: receipt.Sender,
		Recipient: receipt.Recipient, Flag: string(protocol.MessageFlagSenderDelete), Body: body, CreatedAt: createdAt.Format(time.RFC3339),
	})
}

// openSignedReceiptControl checks the only control packet an opted-out node
// consumes. Failed probes are ordinary DM drops and do not trigger key sync.
func (s *Service) openSignedReceiptControl(message incomingMessage) *directmsg.PlainMessage {
	if message.Topic != protocol.TopicControlDM || len(message.Body) > maxSignedReceiptControlBody {
		return nil
	}
	pub, ok := s.knownPubKey(message.Sender)
	if !ok {
		if validateAttachedSenderPubKey(message) != nil {
			return nil
		}
		pub = message.SenderPubKey
	}
	plain, err := s.envelopeReader.DecryptForMessage(s.identity, admissionRef(message), pub, message.Body)
	if err != nil || plain.Command != signedReceiptControlCommand {
		return nil
	}
	return plain
}

func (s *Service) acceptSignedReceiptControl(ctx context.Context, message incomingMessage, plain *directmsg.PlainMessage) (bool, int, string) {
	if len(message.Body) > maxSignedReceiptControlBody {
		return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
	}
	var item protocol.ReceiptFrame
	if err := json.Unmarshal([]byte(plain.CommandData), &item); err != nil {
		return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
	}
	receipt, err := receiptFromReceiptFrame(item)
	if err != nil || receipt.Signature == "" || receipt.Sender != message.Sender || receipt.Recipient != message.Recipient {
		return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
	}
	id, ok := confirmedMessageOf(receipt)
	if !ok {
		return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
	}
	policy, err := s.localReceiptSignaturePolicy(ctx, deliveryMessageRef(id))
	if err != nil {
		return false, 0, protocol.ErrCodeStoreDeferred
	}
	if !policy.AllowsNegotiatedDelivery() {
		return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
	}
	if receipt.Status == protocol.ReceiptStatusSeen {
		if !s.authenticateReceiptSignature(ctx, &receipt) {
			return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
		}
		// The seen acknowledgment may need the same relay path even if
		// this peer's box key was absent or evicted from our cache.
		s.importVerifiedSenderKeys(message)
	}
	var reply func(protocol.DeliveryReceipt)
	if message.d4Receipt != nil {
		if receipt.Status != protocol.ReceiptStatusSeen {
			return false, 0, protocol.ErrCodeInvalidSendDeliveryReceipt
		}
		reply = func(ack protocol.DeliveryReceipt) { message.d4Receipt <- ack }
	}
	outcome := s.storeDeliveryReceiptWithSeenReply(ctx, receipt, reply)
	if !outcome.ackable {
		return false, outcome.count, protocol.ErrCodeStoreDeferred
	}
	return true, outcome.count, ""
}

// sendSignedDirectDelivery is only called for a locally generated delivered
// receipt. Its signed wire copy goes directly to the original message sender.
// relay_delivery_receipt has no hop ack, so the new copy needs no ack_delete
// capability and is never queued on a path through legacy peers.
func (s *Service) sendSignedDirectDelivery(ctx context.Context, receipt protocol.DeliveryReceipt) {
	if s.identity == nil || receipt.Sender != s.identity.Address || receipt.Signature != "" ||
		receipt.Status != protocol.ReceiptStatusDelivered {
		return
	}
	peer, err := domain.ParsePeerIdentity(receipt.Recipient)
	if err != nil || peer.IsZero() {
		return
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	writer := s.provenPeerWriterLocked(peer, domain.CapSignedDirectDeliveryV1)
	if writer == nil || !writer.HasCapability(domain.CapMeshRelayV1) {
		return
	}
	signed, ok := s.prepareOwnDeliveryReceipt(ctx, receipt, true)
	if !ok {
		return
	}
	data, err := protocol.MarshalFrameLineBytes(relayReceiptFrame(signed))
	if err == nil && writer.SendRaw(data) != netcore.SendOK {
		log.Debug().Str("message_id", string(receipt.MessageID)).Msg("signed_direct_delivery_queue_unavailable")
	}
}

// prepareOwnDeliveryReceipt is called only at local receipt creation sites.
// A frame received from a peer must never acquire our signature here.
func (s *Service) prepareOwnDeliveryReceipt(ctx context.Context, receipt protocol.DeliveryReceipt, required bool) (protocol.DeliveryReceipt, bool) {
	if receipt.Sender != s.identity.Address {
		return receipt, !required
	}
	id, ok := confirmedMessageOf(receipt)
	if !ok {
		return receipt, false
	}
	ref := deliveryMessageRef(id)
	var envelope receiptEnvelope
	if receipt.NegotiatedSignature || !required || receipt.Status == protocol.ReceiptStatusSeenAck {
		policy, err := s.localReceiptSignaturePolicy(ctx, ref)
		if err != nil {
			// An ended context is the node stopping, not the store failing:
			// the receipt is simply not made, and Warn would page an operator
			// for every receipt in flight at shutdown.
			event := log.Warn()
			if ctx.Err() != nil {
				event = log.Debug()
			}
			event.Str("message_id", ref.ID).Err(err).Msg("receipt_signing_policy_unavailable")
			return receipt, false
		}
		required = required || policy.RequiresSignature()
		envelope, err = s.receiptEnvelope(ctx, ref, policy)
		if err != nil {
			return receipt, false
		}
		receipt.NegotiatedSignature = receipt.NegotiatedSignature || policy.AllowsNegotiatedDelivery()
	}
	if !required && !receipt.NegotiatedSignature {
		return receipt, true
	}
	receipt.DeliveredAt = receipt.DeliveredAt.UTC().Truncate(time.Second)
	receipt.EnvelopeFingerprint = envelope.fingerprint
	signature, err := protocol.SignDeliveryReceipt(networkName, ref, receipt, s.identity)
	if err != nil {
		log.Warn().Str("message_id", ref.ID).Err(err).Msg("receipt_signing_failed")
		return receipt, false
	}
	receipt.Signature = signature
	receipt.SignerPublicKey = identity.PublicKeyBase64(s.identity.PublicKey)
	return receipt, true
}

// authenticateReceiptSignature verifies a signed copy using the attached
// self-certifying key, or a key already known to this node. Only a
// successful local v2 verification can leave a nonzero fingerprint.
func (s *Service) authenticateReceiptSignature(ctx context.Context, receipt *protocol.DeliveryReceipt) bool {
	// A locally created receipt goes through this same store door before
	// transmission. Preserve the digest prepared by the local signer only.
	if receipt.Sender != s.identity.Address || receipt.Recipient == s.identity.Address || receipt.Signature == "" {
		receipt.EnvelopeFingerprint = domain.EnvelopeFingerprint{}
	}
	if receipt.Signature == "" {
		return receipt.SignerPublicKey == ""
	}
	id, ok := confirmedMessageOf(*receipt)
	if !ok {
		return false
	}
	pubKey := receipt.SignerPublicKey
	if pubKey == "" {
		pubKey, _ = s.knownPubKey(receipt.Sender)
		if receipt.Sender == s.identity.Address {
			pubKey = identity.PublicKeyBase64(s.identity.PublicKey)
		}
	}
	ref := deliveryMessageRef(id)
	var envelope receiptEnvelope
	if receipt.Recipient == s.identity.Address || !receipt.EnvelopeFingerprint.IsZero() {
		policy, err := s.localReceiptSignaturePolicy(ctx, ref)
		if err != nil {
			return false
		}
		envelope, err = s.receiptEnvelope(ctx, ref, policy)
		if err != nil {
			return false
		}
		receipt.EnvelopeFingerprint = envelope.fingerprint
	}
	if protocol.VerifyDeliveryReceipt(networkName, ref, *receipt, pubKey, receipt.Signature) != nil {
		receipt.EnvelopeFingerprint = domain.EnvelopeFingerprint{}
		return false
	}
	return true
}
