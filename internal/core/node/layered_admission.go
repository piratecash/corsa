package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// newNodeEnvelopeReader binds the dm-v1 reader to the network this node
// speaks. The network is a build constant, so a failure here is a broken
// build, not a runtime condition; the constructors that call this return no
// error, so the broken build stops at the first construction.
func newNodeEnvelopeReader() directmsg.EnvelopeReader {
	reader, err := directmsg.NewEnvelopeReader(domain.NetworkID(networkName))
	if err != nil {
		panic(fmt.Errorf("direct message reader for network %q: %w", networkName, err))
	}
	return reader
}

// refusedByAuthor reports whether a read of an envelope addressed to this
// node failed because of what its author signed — the final class. An
// oversized layered envelope is in it already: the reader reports it as
// ErrLayerEnvelopeInvalid. Every other failure (authentication, a copy that
// does not open, a local reader failure) keeps today's handling.
func refusedByAuthor(err error) bool {
	return errors.Is(err, directmsg.ErrLayerEnvelopeInvalid)
}

// refuseLayeredEnvelope is the final refusal of an authentic envelope
// addressed to this node: no row, no receipt, no decrypt_failed. A network
// arrival acknowledges the previous hop so it stops retrying a message no
// attempt will change; a local import or send answers its caller with the
// refusal.
//
// The dedup set and the backlog scan are deliberately untouched: both are
// keyed by the message reference, which the author does not sign, so a
// mark here would let a forged frame with a genuine message's id poison
// that message. The envelope is named by its fingerprint instead — the one
// the admission read already computed, so the envelope is not verified a
// second time on the receive path.
//
// Called with no domain mutex held. The only domain mutex it takes is
// knowledgeMu, read-locked alone and briefly by authorBoxKey; the notice is
// sealed and sent by a background job.
func (s *Service) refuseLayeredEnvelope(msg incomingMessage, senderPubKey string, fingerprint domain.EnvelopeFingerprint, cause error) (bool, int, string) {
	if s.rememberLayeredRefusal(fingerprint) {
		s.logLayeredRefusal(msg, fingerprint, cause)
	} else {
		log.Debug().Str("node", s.identity.Address).Str("id", string(msg.ID)).Str("sender", msg.Sender).
			Str("fingerprint", fingerprint.String()).Msg("layered_envelope_refusal_repeated")
	}
	if msg.origin.answersRefusalToCaller() {
		// A local frame did not arrive from the author: the author is not
		// told, and the caller learns the refusal instead of being
		// answered as if the message were already known.
		return false, 0, protocol.ErrCodeLayeredEnvelopeRefused
	}
	s.dispatchLayerRejected(msg, senderPubKey, fingerprint)
	return false, 0, ""
}

// rememberLayeredRefusal reports whether a final refusal is a new one.
// Without a fingerprint — or on a Service without the component — every
// refusal is a new one.
func (s *Service) rememberLayeredRefusal(fingerprint domain.EnvelopeFingerprint) bool {
	if s.layerRejections == nil || fingerprint.IsZero() {
		return true
	}
	return s.layerRejections.rememberRefusal(fingerprint)
}

func (s *Service) logLayeredRefusal(msg incomingMessage, fingerprint domain.EnvelopeFingerprint, cause error) {
	refusals := s.layeredEnvelopeRefusals.Add(1)
	event := log.Warn().Err(cause).
		Str("node", s.identity.Address).
		Str("id", string(msg.ID)).
		Str("sender", msg.Sender).
		Uint64("refusals", refusals)
	if !fingerprint.IsZero() {
		event = event.Str("fingerprint", fingerprint.String())
	}
	event.Msg("layered_envelope_refused")
}

var (
	// errLayerRejectionNotOwed — no notice is owed for this refusal: it is
	// not a data DM addressed to this node by somebody else, or it names
	// no envelope, or this Service has no way to send one.
	errLayerRejectionNotOwed = errors.New("layer_rejected: no notice owed")
	// errLayerRejectionNoBoxKey — the author's box key is not known, so
	// the notice cannot be sealed to it.
	errLayerRejectionNoBoxKey = errors.New("layer_rejected: author box key unknown")
	// errLayerRejectionBudget — the notice budget refused it.
	errLayerRejectionBudget = errors.New("layer_rejected: notice budget spent")
	// errLayerRejectionSendBusy — every send slot is held by a notice
	// still being sent; this one is dropped without waiting.
	errLayerRejectionSendBusy = errors.New("layer_rejected: every notice send slot is busy")
	// errLayerRejectionSendRefused — the local control-DM send path
	// answered with an error.
	errLayerRejectionSendRefused = errors.New("layer_rejected: send path refused the notice")
)

// backgroundOpLayerRejected is one layer_rejected notice sealed and sent
// off the receive path.
const backgroundOpLayerRejected backgroundOp = "layer_rejected_send"

// layerRejectedNotice is a notice ready to be paid for and sent: what
// sealing and sending it needs, and nothing that has to be read again.
type layerRejectedNotice struct {
	author  domain.PeerIdentity
	boxKey  string
	payload string
	refusal envelopeRefusal
}

// dispatchLayerRejected decides on the receive path whether the author is
// told, and hands the sealing and the send to a background job. The budget
// bounds how fast jobs start; the send slots bound how many run at once,
// so a send path that stops returning holds at most
// maxLayerRejectedSendsInFlight of them. A slot is taken before the budget
// is asked, so a notice dropped for want of a slot spends no budget.
func (s *Service) dispatchLayerRejected(msg incomingMessage, senderPubKey string, fingerprint domain.EnvelopeFingerprint) {
	notice, err := s.prepareLayerRejected(msg, senderPubKey, fingerprint)
	if err == nil {
		err = s.reserveLayerRejectedSend(notice)
	}
	if err != nil {
		s.logLayerRejectedSend(msg, fingerprint, "", err)
		return
	}
	// A refused job is logged by goBackgroundOp itself; it happens only
	// after Run has returned, when there is nothing left to tell.
	started := s.goBackgroundOp(backgroundOpLayerRejected, func() {
		defer s.layerRejections.releaseSendSlot()
		noticeID, err := s.sendLayerRejected(notice)
		s.logLayerRejectedSend(msg, fingerprint, noticeID, err)
	})
	if !started {
		s.layerRejections.releaseSendSlot()
	}
}

// prepareLayerRejected builds the notice a refusal owes. It is owed only
// for a data DM addressed to this node from somebody else, never for a
// control DM — a refusal of a notice is not answered with another. The
// notice is sealed to the author's box key: the one knowledge holds, or
// the pair the frame carried when its binding verifies (a first contact).
func (s *Service) prepareLayerRejected(msg incomingMessage, senderPubKey string, fingerprint domain.EnvelopeFingerprint) (layerRejectedNotice, error) {
	if s.controlDMs == nil || s.layerRejections == nil || fingerprint.IsZero() ||
		msg.Topic != "dm" || msg.Recipient != s.identity.Address || msg.Sender == s.identity.Address {
		return layerRejectedNotice{}, errLayerRejectionNotOwed
	}
	payload, err := domain.MarshalLayerRejectedPayload(domain.LayerRejectedPayload{MessageID: domain.MessageID(msg.ID), Fingerprint: fingerprint})
	if err != nil {
		return layerRejectedNotice{}, err
	}
	boxKey, ok := s.authorBoxKey(msg, senderPubKey)
	if !ok {
		return layerRejectedNotice{}, errLayerRejectionNoBoxKey
	}
	refusal := envelopeRefusal{fingerprint: fingerprint, messageID: domain.MessageID(msg.ID)}
	return layerRejectedNotice{author: domain.PeerIdentityFromWire(msg.Sender), boxKey: boxKey, payload: payload, refusal: refusal}, nil
}

// reserveLayerRejectedSend takes a send slot and then pays the budget for
// a notice that can be sent. On success the caller owns the slot.
func (s *Service) reserveLayerRejectedSend(notice layerRejectedNotice) error {
	if !s.layerRejections.tryTakeSendSlot() {
		return errLayerRejectionSendBusy
	}
	if !s.layerRejections.grantNotice(notice.author, notice.refusal) {
		s.layerRejections.releaseSendSlot()
		return errLayerRejectionBudget
	}
	return nil
}

// sendLayerRejected hands off a paid notice without holding a domain
// mutex. Only a control DM has a message ID. A datagram is correlated
// by the original message ID and fingerprint inside the sealed payload.
func (s *Service) sendLayerRejected(notice layerRejectedNotice) (protocol.MessageID, error) {
	ctx := s.runCtx
	if ctx == nil {
		ctx = context.Background()
	}
	if queued, err := s.tryControlDatagram(ctx, notice.author, domain.DTypeDMRecovery, domain.DMCommandLayerRejected, notice.payload, notice.boxKey); queued || err != nil {
		return "", err
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		return "", fmt.Errorf("layer_rejected: notice id: %w", err)
	}
	// One moment for the sealed copies and the frame around them.
	createdAt := time.Now().UTC().Truncate(time.Second)
	body, err := directmsg.EncryptForMessage(s.identity, domain.DMRecipient{Address: notice.author, BoxKeyBase64: notice.boxKey},
		domain.OutgoingDM{Command: domain.DMCommandLayerRejected, CommandData: notice.payload, CreatedAt: domain.TimeOf(createdAt)}, protocol.TopicControlDM, string(id))
	if err != nil {
		return id, fmt.Errorf("layer_rejected: seal notice: %w", err)
	}
	reply := s.controlDMs.submitControlDM(protocol.Frame{
		Type: "send_control_message", Topic: protocol.TopicControlDM, ID: string(id), Address: s.identity.Address,
		Recipient: notice.author.String(), Flag: string(protocol.MessageFlagSenderDelete), Body: body, CreatedAt: createdAt.Format(time.RFC3339),
	})
	if reply.Type == "error" {
		return id, fmt.Errorf("%w: %s", errLayerRejectionSendRefused, reply.Code)
	}
	return id, nil
}

// logLayerRejectedSend records what became of the notice a refusal may
// owe. Nothing owed and a spent budget are the normal course and stay at
// debug; a missing box key is expected for a stranger; anything else is
// this node failing to send what it owes.
func (s *Service) logLayerRejectedSend(msg incomingMessage, fingerprint domain.EnvelopeFingerprint, noticeID protocol.MessageID, err error) {
	var event *zerolog.Event
	switch {
	case err == nil:
		event = log.Info()
	case errors.Is(err, errLayerRejectionNotOwed), errors.Is(err, errLayerRejectionBudget), errors.Is(err, errLayerRejectionNoBoxKey):
		event = log.Debug().Err(err)
	default:
		event = log.Warn().Err(err)
	}
	event = event.Str("id", string(msg.ID)).Str("sender", msg.Sender).Str("fingerprint", fingerprint.String())
	if noticeID != "" {
		event = event.Str("notice_id", string(noticeID))
	}
	if err != nil {
		event.Msg("layer_rejected_not_sent")
		return
	}
	event.Msg("layer_rejected_sent")
}

// authorBoxKey is the author's verified box key: the cached pair when its
// binding holds, otherwise the pair attached to the frame when its binding
// holds.
func (s *Service) authorBoxKey(msg incomingMessage, senderPubKey string) (string, bool) {
	s.knowledgeMu.RLock()
	box, binding := s.boxKeys[msg.Sender], s.boxSigs[msg.Sender]
	s.knowledgeMu.RUnlock()
	if identity.VerifyBoxKeyBinding(msg.Sender, senderPubKey, box, binding) == nil {
		return box, true
	}
	if attachedBoxPairValid(msg, senderPubKey) {
		return msg.SenderBoxKey, true
	}
	return "", false
}

// reseededReceiptSignature is the receipt policy of an own dm-v1 envelope
// restored from the durable outbox: the stricter of the stored policy and
// what the envelope itself says. The envelope's own answer is the author's
// signed content — a layer profile decides it even when the own copy no
// longer opens — so a row whose metadata was lost or predates the policy
// does not come back weaker than it was sent, and a stricter stored policy
// is never lowered by it. A lost stored policy is replaced by the
// envelope's answer; a read that classifies nothing leaves the stored
// policy as it is, lost included.
func (s *Service) reseededReceiptSignature(envelope protocol.Envelope, localKey string) domain.ReceiptSignaturePolicy {
	read := s.envelopeReceiptAnswer(envelope, localKey)
	switch stored := envelope.ReceiptSignature; {
	case !read.Valid():
		return stored
	case !stored.Valid():
		return read
	default:
		return domain.StricterReceiptSignature(stored, read)
	}
}

// envelopeReceiptAnswer is the receipt policy an own dm-v1 envelope states
// by itself, or Unset when it states none. A layer profile is visible
// without opening anything; a classic envelope states its policy only in
// the sealed copy, so a classic copy that does not open has said nothing —
// reading that silence as unsigned would let a lost stored policy come back
// weaker than the author sent it.
func (s *Service) envelopeReceiptAnswer(envelope protocol.Envelope, localKey string) domain.ReceiptSignaturePolicy {
	_, read, err := s.envelopeReader.ReadForMessage(s.identity, envelopeRef(envelope), localKey, string(envelope.Payload))
	outcome, sealedUnreadable := directmsg.SealedUnreadableOutcome(err)
	switch {
	case err == nil:
		return read
	case sealedUnreadable && outcome == domain.LayerOpenNotLayered:
		return domain.ReceiptSignatureUnset
	case sealedUnreadable:
		return read
	default:
		log.Debug().Err(err).Str("id", string(envelope.ID)).Msg("delivery_retry_reseed_envelope_unread")
		return read
	}
}

// EnvelopeReader is the dm-v1 reader this node admits envelopes with. The
// application reads its stored copies through the same reader, so a layered
// envelope is never bound to one network on admission and to another on
// display. A client without a node reads classic envelopes alone.
func (s *Service) EnvelopeReader() directmsg.EnvelopeReader {
	if s == nil {
		return directmsg.ClassicEnvelopeReader()
	}
	return s.envelopeReader
}
