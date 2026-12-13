package domain

import "errors"

// ErrInvalidClassicSendReason marks a value that is not a reason for sending
// a message without the post-quantum layer, on encode or decode.
var ErrInvalidClassicSendReason = errors.New("domain: invalid classic send reason")

// ClassicSendReason is why one of the author's own direct messages was
// sealed classic, without the post-quantum layer. It is stored with the
// message when it is sent, because the state that decided it — a fresh
// answer of the contact, the contact's mark — moves on, and the author is
// shown later why that one message went without the layer.
//
// It starts at one: the zero value is no reason.
type ClassicSendReason uint8

const (
	// ClassicRecipientHasNoLayer — the contact's own node answered live,
	// within the freshness window, with a record that lists no layer key.
	ClassicRecipientHasNoLayer ClassicSendReason = iota + 1
	// ClassicSentByUser — the author chose to send the message without the
	// layer: the one-off action on a waiting message or a resend.
	ClassicSentByUser
	// ClassicContactMarked — the contact was marked "classic until it has
	// keys" by the author.
	ClassicContactMarked
)

var classicSendReasonText = textEnum[ClassicSendReason]{
	ClassicRecipientHasNoLayer: "recipient_has_no_layer",
	ClassicSentByUser:          "sent_by_user",
	ClassicContactMarked:       "contact_marked_classic",
}

// Valid reports whether r is one of the reasons.
func (r ClassicSendReason) Valid() bool { return classicSendReasonText.valid(r) }

// String returns the text form, or "unset" for a value that is not a reason.
func (r ClassicSendReason) String() string { return classicSendReasonText.name(r) }

// MarshalText refuses a value that is not a reason.
func (r ClassicSendReason) MarshalText() ([]byte, error) {
	return classicSendReasonText.marshal(r, ErrInvalidClassicSendReason)
}

// UnmarshalText accepts exactly the texts MarshalText produces. The receiver
// is left untouched on failure.
func (r *ClassicSendReason) UnmarshalText(text []byte) error {
	reason, err := classicSendReasonText.unmarshal(text, ErrInvalidClassicSendReason)
	if err != nil {
		return err
	}
	*r = reason
	return nil
}
