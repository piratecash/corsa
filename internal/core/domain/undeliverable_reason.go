package domain

import "errors"

// ErrInvalidUndeliverableReason marks a value that is not a reason for the
// undeliverable status, on encode or decode.
var ErrInvalidUndeliverableReason = errors.New("domain: invalid undeliverable reason")

// UndeliverableReason is why an outgoing direct message reached the terminal
// undeliverable status. It is stored next to the status and decides the one
// way out of it (DeliveryTransitionAllowed), so it is a type, not free text.
//
// It starts at one: the zero value is no reason, and an undeliverable status
// without a reason is not a state (DeliveryState.Valid).
type UndeliverableReason uint8

const (
	// UndeliverableLayerRejected — the recipient's node refused the
	// envelope for good and said so in an authenticated layer_rejected.
	UndeliverableLayerRejected UndeliverableReason = iota + 1
	// UndeliverableUnreadableByRecipient — the recipient authenticated a
	// decrypt_failed that names no outer-layer outcome: a build that cannot
	// read the layer. It settles every layered message still sent to it.
	UndeliverableUnreadableByRecipient
	// UndeliverablePendingOpenFailed — the sealed pending message did not
	// open locally, so nothing was signed or sent.
	UndeliverablePendingOpenFailed
	// UndeliverableNoSignedReceipt — the local limit on unsigned receipts
	// for a layered message was reached. It is not an authenticated signal,
	// which is why a late signed receipt still moves the message on.
	UndeliverableNoSignedReceipt
	// UndeliverableRecipientRefusedDM — the recipient's authoritative
	// identity record turned direct messages off while a pending message
	// waited for its key: the message was never sealed or sent, and no key
	// that may still arrive would make it welcome.
	UndeliverableRecipientRefusedDM
	// UndeliverableFileMissing — a file announce waited for the recipient's
	// key, and when the key arrived the file it announces was no longer on
	// disk: announcing it would hand the recipient a file card nobody can
	// serve, so the announce was never sealed or sent.
	UndeliverableFileMissing
)

var undeliverableReasonText = textEnum[UndeliverableReason]{
	UndeliverableLayerRejected:         "layer_rejected",
	UndeliverableUnreadableByRecipient: "unreadable_by_recipient",
	UndeliverablePendingOpenFailed:     "pending_open_failed",
	UndeliverableNoSignedReceipt:       "no_signed_receipt",
	UndeliverableRecipientRefusedDM:    "recipient_refused_dm",
	UndeliverableFileMissing:           "file_missing",
}

// Valid reports whether r is one of the reasons.
func (r UndeliverableReason) Valid() bool { return undeliverableReasonText.valid(r) }

// String returns the text form, or "unset" for a value that is not a reason.
func (r UndeliverableReason) String() string { return undeliverableReasonText.name(r) }

// MarshalText refuses a value that is not a reason.
func (r UndeliverableReason) MarshalText() ([]byte, error) {
	return undeliverableReasonText.marshal(r, ErrInvalidUndeliverableReason)
}

// UnmarshalText accepts exactly the texts MarshalText produces. The receiver
// is left untouched on failure.
func (r *UndeliverableReason) UnmarshalText(text []byte) error {
	reason, err := undeliverableReasonText.unmarshal(text, ErrInvalidUndeliverableReason)
	if err != nil {
		return err
	}
	*r = reason
	return nil
}

// ReachedNetwork reports whether a message settled for r had been put on
// the wire: the recipient's side answered about it. A message settled while
// it still waited for its recipient's key never left this node. The two are
// shown apart — "not delivered" and "not sent" — because they ask different
// things of the author. A value that is not a reason reached nothing.
func (r UndeliverableReason) ReachedNetwork() bool {
	switch r {
	case UndeliverableLayerRejected, UndeliverableUnreadableByRecipient, UndeliverableNoSignedReceipt:
		return true
	default:
		return false
	}
}

// OffersResendWithoutLayer reports whether the author may send the text of
// a message settled for r again, as a new message without the post-quantum
// layer: the recipient's build cannot read the layer. A recipient that
// refused the envelope on its own grounds (layer_rejected) would refuse the
// layer of any new message too, and a message that never left this node has
// nothing to be resent after.
func (r UndeliverableReason) OffersResendWithoutLayer() bool {
	return r == UndeliverableUnreadableByRecipient || r == UndeliverableNoSignedReceipt
}
