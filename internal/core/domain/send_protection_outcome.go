package domain

import "errors"

// ErrInvalidSendProtectionOutcome marks a value that is not a send
// protection outcome, on encode or decode.
var ErrInvalidSendProtectionOutcome = errors.New("domain: invalid send protection outcome")

// SendProtectionOutcome is what a send told its caller about the message it
// accepted: handed on for delivery now, or held until the recipient's layer
// key is known. It is returned over RPC next to the message id, so a client
// learns at once that its message is waiting instead of guessing from a
// missing receipt.
//
// It starts at one: the zero value is no answer.
type SendProtectionOutcome uint8

const (
	// SendProtectionQueued — the message was sealed and handed on for
	// delivery.
	SendProtectionQueued SendProtectionOutcome = iota + 1
	// SendProtectionAwaitingKey — the message is stored as pending and is
	// sealed once the recipient's layer key is known.
	SendProtectionAwaitingKey
)

var sendProtectionOutcomeText = textEnum[SendProtectionOutcome]{
	SendProtectionQueued:      "queued",
	SendProtectionAwaitingKey: "awaiting_key",
}

// Valid reports whether o is one of the outcomes.
func (o SendProtectionOutcome) Valid() bool { return sendProtectionOutcomeText.valid(o) }

// String returns the text form, or "unset" for a value that is not an outcome.
func (o SendProtectionOutcome) String() string { return sendProtectionOutcomeText.name(o) }

// MarshalText refuses a value that is not an outcome.
func (o SendProtectionOutcome) MarshalText() ([]byte, error) {
	return sendProtectionOutcomeText.marshal(o, ErrInvalidSendProtectionOutcome)
}

// UnmarshalText accepts exactly the texts MarshalText produces. The receiver
// is left untouched on failure.
func (o *SendProtectionOutcome) UnmarshalText(text []byte) error {
	outcome, err := sendProtectionOutcomeText.unmarshal(text, ErrInvalidSendProtectionOutcome)
	if err != nil {
		return err
	}
	*o = outcome
	return nil
}
