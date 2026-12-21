package service

import (
	"context"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_router_terminal_status.go settles the author's own messages that an
// authenticated signal of their recipient made undeliverable
// (docs/protocol/layered-encryption.md, "Terminal status"): layer_rejected
// about one message, and a decrypt_failed without an outer-layer outcome
// about a layered one. The status is stored first; the node's delivery of
// each settled message is stopped next, so nothing puts it on the wire
// again; and only then is the settlement announced. No domain mutex of the
// node is held here: the stop takes the node's own, one message at a time.

// settleLayerRejected settles the message an accepted layer_rejected names:
// sent becomes undeliverable(layer_rejected). A message already settled, or
// one the recipient confirmed after all, is left as it is — the notice is
// repeated for every retry the recipient saw. A store failure leaves the
// message sent, and the next notice, which the author's own delivery retry
// brings, settles it.
func (r *DMRouter) settleLayerRejected(entry chatlog.Entry, accepted uint64) error {
	ctx := r.opContext()
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	changed, err := r.client.chatLog.MarkUndeliverable(ctx, ref, domain.DeliveryStatusSent, domain.UndeliverableLayerRejected)
	if err != nil {
		log.Warn().Err(err).Str("message_id", entry.ID).Str("peer", entry.Recipient).Uint64("accepted", accepted).Msg("layer_rejected_not_settled")
		return err
	}
	log.Info().Str("message_id", entry.ID).Str("peer", entry.Recipient).Uint64("accepted", accepted).
		Bool("settled", changed).Msg("layer_rejected_notice_accepted")
	if changed {
		r.announceOwnUndeliverable(ctx, []domain.MessageRef{ref}, domain.UndeliverableLayerRejected)
	}
	return nil
}

// settleLayeredDecryptFailed is where an authenticated decrypt_failed about
// one of this node's layered messages lands when it admits no re-send. Only
// the absent outcome settles anything: it comes from a build that cannot
// read the layer at all, so the contact downgraded and none of the layered
// messages still on their way to it will be read. Any other outcome was
// stated by a build that has the layer, and is recorded in the log only.
func (r *DMRouter) settleLayeredDecryptFailed(entry chatlog.Entry, outcome domain.LayerOpenOutcome) {
	if outcome != domain.LayerOpenAbsent {
		log.Info().Str("message_id", entry.ID).Str("peer", entry.Recipient).
			Str("layer_open_outcome", outcome.String()).Msg("decrypt_failed_layered_original_held")
		return
	}
	r.settleContactDowngrade(entry)
}

// settleContactDowngrade is the author's side of a decrypt_failed that
// says the contact can no longer read the layer:
//
//  1. the contact is marked downgraded first, so a message sealed from now
//     on is held instead of sealed under a layer it cannot read;
//  2. every layered message to it still sent is settled
//     (settleLayeredSentToDowngraded);
//  3. the message the notice named, when the recipient confirmed it before,
//     keeps its status and gets only a mark.
//
// The steps fail on their own. A failed mark leaves the messages to settle
// (they are unreadable whatever is stored about the contact); a failed
// settlement leaves them sent, and the recipient's next notice about any of
// them — its build answers every retry — repeats the whole of it.
func (r *DMRouter) settleContactDowngrade(entry chatlog.Entry) {
	ctx := r.opContext()
	peer := domain.PeerIdentityFromWire(entry.Recipient)
	// The notice's message id ties the settlement logged below to the
	// notice that caused it.
	log.Info().Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_failed_unreadable_notice")
	if err := r.markContactDowngraded(ctx, peer); err != nil {
		log.Warn().Err(err).Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_failed_downgrade_not_stored")
	}
	if !r.settleLayeredSentToDowngraded(ctx, peer, downgradeByUnreadableNotice) {
		return
	}
	r.noteUnreadableAfterConfirmation(ctx, entry)
}

// downgradeEvidence names, for the log, what a contact's downgrade was
// concluded from.
type downgradeEvidence string

const (
	// downgradeByUnreadableNotice — an authenticated decrypt_failed without
	// an outer-layer outcome about a layered message.
	downgradeByUnreadableNotice downgradeEvidence = "decrypt_failed"
	// downgradeByLiveRecord — the contact's own live record without the
	// layer, above the seq the requirement was set at.
	downgradeByLiveRecord downgradeEvidence = "live_record"
)

// settleLayeredSentToDowngraded is the one settlement of a contact that can
// no longer read the layer, whatever said so: every layered message to it
// still sent becomes undeliverable(unreadable_by_recipient) in one write,
// and only then is each one's delivery stopped and announced. Messages it
// already confirmed, classic ones and messages to anybody else are left
// alone, and a repeat settles nothing more. Reports whether the store took
// the settlement; a failure leaves the messages sent for the next signal.
func (r *DMRouter) settleLayeredSentToDowngraded(ctx context.Context, peer domain.PeerIdentity, evidence downgradeEvidence) bool {
	refs, err := r.client.chatLog.MarkLayeredSentUndeliverable(ctx, peer, domain.UndeliverableUnreadableByRecipient)
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Str("evidence", string(evidence)).Msg("layered_sent_to_downgraded_not_settled")
		return false
	}
	log.Info().Str("peer", peer.String()).Str("evidence", string(evidence)).Int("settled", len(refs)).Msg("layered_sent_to_downgraded_settled")
	r.announceOwnUndeliverable(ctx, refs, domain.UndeliverableUnreadableByRecipient)
	return true
}

// markContactDowngraded stores the downgrade through the protection gate. A
// client without a gate keeps no requirements, and so has nothing to mark.
func (r *DMRouter) markContactDowngraded(ctx context.Context, peer domain.PeerIdentity) error {
	protection, err := r.client.protectionGate()
	if err != nil {
		return err
	}
	return protection.noteContactDowngraded(ctx, peer)
}

// noteUnreadableAfterConfirmation marks the named message when its recipient
// had confirmed it: too late to change the status, kept for the record.
func (r *DMRouter) noteUnreadableAfterConfirmation(ctx context.Context, entry chatlog.Entry) {
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	marked, err := r.client.chatLog.NoteUnreadableAfterConfirmation(ctx, ref)
	if err != nil {
		log.Warn().Err(err).Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_failed_late_mark_failed")
		return
	}
	if marked {
		log.Info().Str("message_id", entry.ID).Str("peer", entry.Recipient).Msg("decrypt_failed_after_confirmation")
	}
}

// announceOwnUndeliverable runs after the store settled refs: each one's
// delivery is stopped, then the bubble and the bus are told. The stop is not
// bound by the router's shutdown: the status is already stored, and a
// delivery left running would put a settled message on the wire. A failed
// stop is logged and the announcement still goes out — the status stands,
// and the stored row no longer feeds the node's retries after a restart.
func (r *DMRouter) announceOwnUndeliverable(ctx context.Context, refs []domain.MessageRef, reason domain.UndeliverableReason) {
	for _, ref := range refs {
		if err := r.stopOwnDelivery(context.WithoutCancel(ctx), ref, reason); err != nil {
			log.Warn().Err(err).Str("message_id", ref.ID).Str("peer", ref.Recipient).Str("reason", reason.String()).Msg("terminal_status_delivery_not_stopped")
		}
		if r.client != nil {
			r.client.store.archiveSettled(ctx, ref)
		}
		event := ebus.MessageUndeliverable{Ref: ref, Reason: reason}
		r.showUndeliverable(event)
		ebus.PublishMessageUndeliverable(r.eventBus, event)
	}
}

// stopOwnDelivery asks the node to end the delivery of ref. A client built
// without a node delivers nothing, so there is nothing to stop.
func (r *DMRouter) stopOwnDelivery(ctx context.Context, ref domain.MessageRef, reason domain.UndeliverableReason) error {
	if r.deliveryStopper == nil {
		return nil
	}
	result, err := r.deliveryStopper.StopOutgoingDelivery(ctx, ref, reason)
	if err != nil {
		return err
	}
	log.Debug().Str("message_id", ref.ID).Str("peer", ref.Recipient).Str("reason", reason.String()).
		Bool("stopped", result.Stopped()).Msg("terminal_status_delivery_stopped")
	return nil
}
