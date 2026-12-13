package node

import (
	"context"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/logid"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// unsigned_receipt_limit.go is the node's half of the limit on unsigned
// receipts for a layered message (docs/protocol/layered-encryption.md,
// no_signed_receipt).
//
// A layered message is confirmed only by a signed receipt. A recipient whose
// build answers it with unsigned delivered receipts, over and over, has the
// message and will never sign: without a limit the author would retry it for
// as long as the retry budget lasts and show "sent" forever. So each such
// refused receipt is counted in the row, and at the limit
// (domain.UnsignedDeliveredTally) the message is settled
// undeliverable(no_signed_receipt) and its delivery stopped. It is a local
// verdict, not the recipient's word, which is why a signed receipt arriving
// later still moves the message on to delivered.
//
// What counts is decided here and nowhere else: an unsigned delivered for a
// layered_strict message, over the recipient's own proved session. One
// without that session — refused before the policy check, or relayed — is
// anybody's word, and counting it would let a stranger settle the message.

// UnsignedDeliveredVerdict is the store's answer to one refused unsigned
// delivered receipt.
type UnsignedDeliveredVerdict uint8

const (
	// UnsignedDeliveredNotApplicable — the row is gone, no longer sent, or
	// not of a layer profile: nothing was counted and nothing is owed.
	UnsignedDeliveredNotApplicable UnsignedDeliveredVerdict = iota + 1
	// UnsignedDeliveredNotCounted — too soon after the previous counted
	// receipt; the tally is unchanged.
	UnsignedDeliveredNotCounted
	// UnsignedDeliveredCounted — counted, and the limit is not reached.
	UnsignedDeliveredCounted
	// UnsignedDeliveredSettled — the limit is reached and this call moved
	// the row to undeliverable(no_signed_receipt). Returned once per row.
	UnsignedDeliveredSettled
)

var unsignedDeliveredVerdictText = map[UnsignedDeliveredVerdict]string{
	UnsignedDeliveredNotApplicable: "not_applicable",
	UnsignedDeliveredNotCounted:    "not_counted",
	UnsignedDeliveredCounted:       "counted",
	UnsignedDeliveredSettled:       "settled",
}

// String returns the text form, or "unset" for a value that is not a
// verdict.
func (v UnsignedDeliveredVerdict) String() string {
	if text, ok := unsignedDeliveredVerdictText[v]; ok {
		return text
	}
	return "unset"
}

// countsTowardsUnsignedLimit reports whether a receipt refused by its
// message's policy is one the limit counts.
func countsTowardsUnsignedLimit(receipt protocol.DeliveryReceipt, policy domain.ReceiptSignaturePolicy, provedSession bool) bool {
	return provedSession &&
		policy == domain.ReceiptSignatureLayeredStrict &&
		receipt.Status == protocol.ReceiptStatusDelivered
}

// countRefusedUnsignedReceipt reports an unsigned receipt its message's
// policy refused to the limit, and settles the message when the store says
// the limit is reached: the delivery is stopped first, and only then is the
// settlement announced, so a subscriber never sees a settled message that is
// still being sent.
//
// Locking: the caller holds no domain mutex. The store call is disk I/O,
// StopOutgoingDelivery takes peerMu(R) → deliveryMu → gossipMu → statusMu
// itself, and the event is published after it has released them all.
func (s *Service) countRefusedUnsignedReceipt(ctx context.Context, receipt protocol.DeliveryReceipt, policy domain.ReceiptSignaturePolicy, provedSession bool) {
	if s.messageStore == nil || !countsTowardsUnsignedLimit(receipt, policy, provedSession) {
		return
	}
	ref := deliveryMessageRef(madeByMessageRecipient(receipt))
	verdict, err := s.messageStore.RecordUnsignedDelivered(ctx, ref, s.deliveryNow())
	if err != nil {
		// Not counted. The recipient's node re-sends its receipt with every
		// retry of the message, so the next one is counted instead.
		log.Warn().Err(err).Str("message_id", logid.Of(ref.ID)).Str("recipient", logid.Of(ref.Recipient)).
			Msg("unsigned_delivered_not_recorded")
		return
	}
	log.Debug().Str("message_id", logid.Of(ref.ID)).Str("verdict", verdict.String()).Msg("unsigned_delivered_recorded")
	if verdict != UnsignedDeliveredSettled {
		return
	}
	s.stopSettledDelivery(ctx, ref, domain.UndeliverableNoSignedReceipt)
}

// stopSettledDelivery is the node's step after the store settled one of its
// own messages undeliverable: stop its delivery, then announce it.
//
// The stop runs on a context that ignores the caller's cancellation. The row
// is already settled, and the store answers "settled" exactly once: a stop
// skipped because the receipt's caller went away would leave a message that
// nothing will ever stop again re-sent for the rest of its retry budget.
// The stop itself is in-memory work that ends promptly.
//
// A stop that fails anyway is logged and the settlement is still announced:
// the row is the truth, and the subscriber reads it.
func (s *Service) stopSettledDelivery(ctx context.Context, ref domain.MessageRef, reason domain.UndeliverableReason) {
	if _, err := s.StopOutgoingDelivery(context.WithoutCancel(ctx), ref, reason); err != nil {
		log.Error().Err(err).Str("message_id", logid.Of(ref.ID)).Str("reason", reason.String()).
			Msg("settled_message_delivery_not_stopped")
	}
	ebus.PublishMessageUndeliverable(s.eventBus, ebus.MessageUndeliverable{Ref: ref, Reason: reason})
}
