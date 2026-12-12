package service

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// dm_router_layer_recovery.go is what decrypt recovery does differently for
// messages under a layer profile (docs/protocol/layered-encryption.md): the
// receiver states what it learned about the outer layer, and the author never
// answers a notice about a layered message with a classic re-send.

// errLayerOutcomeUnobserved — a row flagged before its reader stored the
// layer outcome, whose envelope does not show the outcome by itself.
var errLayerOutcomeUnobserved = errors.New("decrypt recovery: layer outcome of the flagged row was never observed")

// errNoticeSenderKeyUnknown — the row's outcome is read from its envelope,
// which needs the sender's key, and this node does not know the key yet.
// The job's own lookup is what brings it, so such a row waits for the
// lookup instead of being passed over.
var errNoticeSenderKeyUnknown = errors.New("decrypt recovery: sender key of the flagged row is not known yet")

// decryptFailedNoticeFor is the notice the receiver sends about one flagged
// row. The outcome is copied from the row, where the reader that flagged it
// stored it. A row flagged by a build that predates the stored outcome gets
// it from its envelope when the envelope alone settles it — a classic
// envelope has no layer — and gets no notice otherwise: an outcome nobody
// observed is not reported. Reading the envelope needs the sender's key;
// without it the answer is errNoticeSenderKeyUnknown, not a refusal.
func (m *recoveryManager) decryptFailedNoticeFor(entry chatlog.Entry) (domain.DecryptFailedPayload, error) {
	notice := domain.DecryptFailedPayload{MessageID: domain.MessageID(entry.ID)}
	outcome, stored, err := chatlog.LayerOpenOutcomeFromMetadata(entry.Metadata)
	if err != nil {
		return domain.DecryptFailedPayload{}, err
	}
	if stored {
		notice.LayerOutcome = outcome
		return notice, nil
	}
	senderKey, known := m.router.client.dm.resolveSenderPubKey(entry.Sender)
	if !known {
		return domain.DecryptFailedPayload{}, errNoticeSenderKeyUnknown
	}
	inspection, err := directmsg.InspectEnvelope(entry.Sender, senderKey, entry.Recipient, entry.Body)
	if err != nil || !inspection.Protection.IsClassic() {
		return domain.DecryptFailedPayload{}, errLayerOutcomeUnobserved
	}
	notice.LayerOutcome = domain.LayerOpenNotLayered
	return notice, nil
}

// noticeCandidate is the oldest flagged row that may be owed a notice: one
// whose outcome is known, or one whose envelope shows it once the job's
// lookup brings the sender's key. A row whose outcome nobody observed is
// passed over, so it never holds back the notice a younger row is owed.
func (m *recoveryManager) noticeCandidate(flagged []chatlog.Entry) (chatlog.Entry, bool) {
	for _, entry := range flagged {
		_, err := m.decryptFailedNoticeFor(entry)
		if err == nil || errors.Is(err, errNoticeSenderKeyUnknown) {
			return entry, true
		}
		log.Debug().Err(err).Str("peer", entry.Sender).Str("message_id", entry.ID).Msg("decrypt_recovery_notice_outcome_unknown")
	}
	return chatlog.Entry{}, false
}

// ownEnvelopeProtection classifies an envelope this node authored, from its
// own stored copy and without decrypting it.
func (r *DMRouter) ownEnvelopeProtection(entry chatlog.Entry) (directmsg.EnvelopeInspection, error) {
	self := r.client.id
	return directmsg.InspectEnvelope(self.Address, identity.PublicKeyBase64(self.PublicKey), entry.Recipient, entry.Body)
}

// ownOriginalForm is what an own stored row is, as far as decrypt recovery
// is concerned: only a classic dm-v1 envelope is answered with a classic
// re-send.
type ownOriginalForm uint8

const (
	ownOriginalClassic ownOriginalForm = iota + 1
	// ownOriginalLayered — a dm-v1 envelope under a layer profile; its
	// re-send belongs to the layered send path.
	ownOriginalLayered
	// ownOriginalV2 — a dm-v2 message, which is not a dm-v1 envelope at
	// all; this path never re-sent one.
	ownOriginalV2
	// ownOriginalUnclassified — a dm-v1 body the author's own copy does not
	// classify.
	ownOriginalUnclassified
)

// classifyOwnOriginal tells what an own row is, from the stored copy alone
// and without decrypting it. A dm-v2 body is recognised by its prefix
// before the dm-v1 classifier is asked, which would only fail to parse it.
func (r *DMRouter) classifyOwnOriginal(entry chatlog.Entry) ownOriginalForm {
	if directmsg.HasV2EnvelopePrefix([]byte(entry.Body)) {
		return ownOriginalV2
	}
	inspection, err := r.ownEnvelopeProtection(entry)
	switch {
	case err != nil:
		log.Warn().Err(err).Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_recovery_original_unclassified")
		return ownOriginalUnclassified
	case inspection.Protection.IsClassic():
		return ownOriginalClassic
	default:
		return ownOriginalLayered
	}
}

// settleNonClassicDecryptFailed is where an authenticated decrypt_failed
// about an own row that is not classic lands: no classic re-send is made
// for it, whatever the notice says. An unclassified row was already named
// by classifyOwnOriginal.
func (r *DMRouter) settleNonClassicDecryptFailed(entry chatlog.Entry, form ownOriginalForm, outcome domain.LayerOpenOutcome) {
	switch form {
	case ownOriginalLayered:
		r.settleLayeredDecryptFailed(entry, outcome)
	case ownOriginalV2:
		log.Info().Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_failed_v2_original_held")
	}
}

// settleLayeredDecryptFailed is where an authenticated decrypt_failed about
// one of this node's layered messages lands. No classic re-send is made for
// it. The outcome tells the two cases apart: outer_opened is a recipient
// whose box key changed, Absent a recipient whose build cannot read layers
// at all. Both end in a status of the message (a re-send under the layer,
// or "unreadable by the recipient"), which needs the delivery statuses this
// release does not have yet; until then the notice is recorded in the log.
func (r *DMRouter) settleLayeredDecryptFailed(entry chatlog.Entry, outcome domain.LayerOpenOutcome) {
	log.Info().
		Str("message_id", entry.ID).
		Str("peer", entry.Recipient).
		Str("layer_open_outcome", outcome.String()).
		Msg("decrypt_failed_layered_original_held")
}

// layerRejectionCounters are the layer_rejected notices an author received:
// accepted names its own layered envelope exactly, refused does not. Their
// running values ride the accepted and refused log lines, which are the
// author's whole view of them.
type layerRejectionCounters struct {
	accepted atomic.Uint64
	refused  atomic.Uint64
}

// errLayerRejectionMismatch — a layer_rejected notice that does not name an
// own layered envelope of the peer that sent it.
var errLayerRejectionMismatch = errors.New("layer_rejected: notice does not name an own layered envelope of its sender")

// handleInboundLayerRejected is the author's side of layer_rejected: the
// recipient refused one of this node's layered envelopes for what its
// author signed. The notice is accepted only when it names, by id and by
// fingerprint, an own envelope addressed to the peer that sent it and that
// is not classic: the id alone is not signed by the author and the
// fingerprint is, so a notice about another envelope under the same id is
// somebody else's message.
func (r *DMRouter) handleInboundLayerRejected(sender domain.PeerIdentity, payloadJSON string) {
	entry, err := r.layerRejectedEnvelope(sender, payloadJSON)
	if err != nil {
		refused := r.layerRejections.refused.Add(1)
		log.Warn().Err(err).Str("peer", sender.String()).Uint64("refused", refused).Msg("layer_rejected_notice_refused")
		return
	}
	accepted := r.layerRejections.accepted.Add(1)
	r.settleLayerRejected(entry, accepted)
}

// layerRejectedEnvelope resolves the own row a layer_rejected notice names,
// or says why the notice names none.
func (r *DMRouter) layerRejectedEnvelope(sender domain.PeerIdentity, payloadJSON string) (chatlog.Entry, error) {
	payload, err := domain.UnmarshalLayerRejectedPayload(payloadJSON)
	if err != nil {
		return chatlog.Entry{}, err
	}
	store := r.client.chatLog
	if store == nil {
		return chatlog.Entry{}, fmt.Errorf("%w: message %s: no chat log", errLayerRejectionMismatch, payload.MessageID)
	}
	self := r.client.id.Address
	entry, found, err := store.EntryByRef(r.opContext(), domain.MessageRef{Topic: "dm", ID: string(payload.MessageID), Sender: self, Recipient: sender.String()})
	if err != nil {
		return chatlog.Entry{}, fmt.Errorf("layer_rejected: message %s: %w", payload.MessageID, err)
	}
	if !found || entry.Sender != self || entry.Recipient != sender.String() {
		return chatlog.Entry{}, fmt.Errorf("%w: message %s", errLayerRejectionMismatch, payload.MessageID)
	}
	inspection, err := r.ownEnvelopeProtection(entry)
	refusedByClassifier := errors.Is(err, directmsg.ErrLayerEnvelopeInvalid)
	if err != nil && !refusedByClassifier {
		return chatlog.Entry{}, fmt.Errorf("layer_rejected: message %s: %w", payload.MessageID, err)
	}
	if inspection.Fingerprint != payload.Fingerprint {
		return chatlog.Entry{}, fmt.Errorf("%w: message %s: fingerprint %s", errLayerRejectionMismatch, payload.MessageID, payload.Fingerprint)
	}
	if !refusedByClassifier && inspection.Protection.IsClassic() {
		return chatlog.Entry{}, fmt.Errorf("%w: message %s is classic", errLayerRejectionMismatch, payload.MessageID)
	}
	return entry, nil
}

// settleLayerRejected is where an accepted layer_rejected lands. The
// message will never be read by this recipient in this form, which ends in
// an "undeliverable" status and in stopping its outgoing delivery; both
// need the delivery statuses this release does not have yet, so until then
// the refusal is recorded in the log and in the counters.
func (r *DMRouter) settleLayerRejected(entry chatlog.Entry, accepted uint64) {
	log.Info().
		Str("message_id", entry.ID).
		Str("peer", entry.Recipient).
		Uint64("accepted", accepted).
		Msg("layer_rejected_notice_accepted")
}
