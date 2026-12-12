package domain

import (
	"errors"
	"fmt"
)

// ErrInvalidDeliveryStatus marks text that is not a stored delivery status.
var ErrInvalidDeliveryStatus = errors.New("domain: invalid delivery status")

// DeliveryStatus is the stored delivery status of a direct message, exactly
// the set the chatlog CHECK constraint admits. It is a string type because
// that text is what SQLite stores and compares; ParseDeliveryStatus and
// Valid are what keep an arbitrary string from passing for one.
//
// "queued" is not here: it is how the application shows a sent message no
// sink has confirmed yet, and nothing stores it.
type DeliveryStatus string

const (
	// DeliveryStatusSent — an outgoing message accepted for delivery.
	DeliveryStatusSent DeliveryStatus = "sent"
	// DeliveryStatusDelivered — confirmed by the recipient's receipt; also
	// the status every incoming message is stored with.
	DeliveryStatusDelivered DeliveryStatus = "delivered"
	// DeliveryStatusSeen — the recipient opened the conversation.
	DeliveryStatusSeen DeliveryStatus = "seen"
	// DeliveryStatusAwaitingKey — an outgoing message held, sealed locally,
	// until the recipient's layer key is known. It never reaches the node.
	DeliveryStatusAwaitingKey DeliveryStatus = "awaiting_key"
	// DeliveryStatusUndeliverable — the terminal status of an outgoing
	// message; its UndeliverableReason is stored with it.
	DeliveryStatusUndeliverable DeliveryStatus = "undeliverable"
)

var deliveryStatuses = map[DeliveryStatus]struct{}{
	DeliveryStatusSent:          {},
	DeliveryStatusDelivered:     {},
	DeliveryStatusSeen:          {},
	DeliveryStatusAwaitingKey:   {},
	DeliveryStatusUndeliverable: {},
}

// ParseDeliveryStatus accepts exactly the stored statuses.
func ParseDeliveryStatus(text string) (DeliveryStatus, error) {
	status := DeliveryStatus(text)
	if !status.Valid() {
		return "", fmt.Errorf("%w: %q", ErrInvalidDeliveryStatus, text)
	}
	return status, nil
}

// Valid reports whether s is one of the stored statuses.
func (s DeliveryStatus) Valid() bool {
	_, ok := deliveryStatuses[s]
	return ok
}

// MarshalText refuses a value that is not a stored status.
func (s DeliveryStatus) MarshalText() ([]byte, error) {
	if !s.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidDeliveryStatus, string(s))
	}
	return []byte(s), nil
}

// UnmarshalText accepts exactly the stored statuses. The receiver is left
// untouched on failure.
func (s *DeliveryStatus) UnmarshalText(text []byte) error {
	status, err := ParseDeliveryStatus(string(text))
	if err != nil {
		return err
	}
	*s = status
	return nil
}
