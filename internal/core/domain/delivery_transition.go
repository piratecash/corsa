package domain

import (
	"errors"
	"fmt"
)

// ErrDeliveryTransitionRefused marks a status change the transition table
// does not allow.
var ErrDeliveryTransitionRefused = errors.New("domain: delivery status transition refused")

// DeliveryState is a stored delivery status together with the reason of a
// terminal one. The reason is part of the state because it decides the way
// out: undeliverable(no_signed_receipt) can still become delivered, the
// other terminal states cannot.
//
// The zero value, an unknown status and undeliverable without a reason are
// not states: they take part in no transition.
type DeliveryState struct {
	status DeliveryStatus
	reason UndeliverableReason
}

// DeliveryStateOf is the state of a status that carries no reason. For
// undeliverable it returns a state that is not Valid: that status is only a
// state together with its reason (UndeliverableDeliveryState).
func DeliveryStateOf(status DeliveryStatus) DeliveryState {
	return DeliveryState{status: status}
}

// UndeliverableDeliveryState is the terminal state for reason.
func UndeliverableDeliveryState(reason UndeliverableReason) DeliveryState {
	return DeliveryState{status: DeliveryStatusUndeliverable, reason: reason}
}

// Status returns the stored status.
func (s DeliveryState) Status() DeliveryStatus { return s.status }

// Reason returns the reason of a terminal state; false for every other one.
func (s DeliveryState) Reason() (UndeliverableReason, bool) {
	if s.status != DeliveryStatusUndeliverable || !s.reason.Valid() {
		return 0, false
	}
	return s.reason, true
}

// Valid reports whether s is a state: a stored status, with a reason exactly
// when it is undeliverable.
func (s DeliveryState) Valid() bool {
	if !s.status.Valid() {
		return false
	}
	if s.status == DeliveryStatusUndeliverable {
		return s.reason.Valid()
	}
	return s.reason == 0
}

// String returns the status, with the reason of a terminal state in
// parentheses.
func (s DeliveryState) String() string {
	if s.status == DeliveryStatusUndeliverable {
		return fmt.Sprintf("%s(%s)", s.status, s.reason)
	}
	if s.status == "" {
		return "unset"
	}
	return string(s.status)
}

// DeliveryOperation names the one path allowed to make a status change. The
// table pairs every change with its operation, so a path that may move a
// message forward cannot also move it somewhere it has no business: a
// receipt never touches a pending or a terminal message, and only the
// in-place replacement ever takes a message out of awaiting_key.
type DeliveryOperation uint8

const (
	// DeliveryOpReceipt — a delivery or seen receipt for a sent message.
	DeliveryOpReceipt DeliveryOperation = iota + 1
	// DeliveryOpReplaceAwaitingKey — the in-place replacement of a pending
	// message by its sealed envelope.
	DeliveryOpReplaceAwaitingKey
	// DeliveryOpSettleUndeliverable — the explicit terminal verdict: an
	// authenticated refusal from the recipient, or a local one.
	DeliveryOpSettleUndeliverable
	// DeliveryOpLateSignedReceipt — a signed receipt from the recipient for
	// a message held undeliverable for want of one.
	DeliveryOpLateSignedReceipt
)

var deliveryOperationNames = map[DeliveryOperation]string{
	DeliveryOpReceipt:             "receipt",
	DeliveryOpReplaceAwaitingKey:  "replace_awaiting_key",
	DeliveryOpSettleUndeliverable: "settle_undeliverable",
	DeliveryOpLateSignedReceipt:   "late_signed_receipt",
}

// String returns the log label of the operation.
func (o DeliveryOperation) String() string {
	if name, ok := deliveryOperationNames[o]; ok {
		return name
	}
	return fmt.Sprintf("unknown(%d)", uint8(o))
}

// deliveryTransition is one row of the table: from, to and the only
// operation that makes that change.
type deliveryTransition struct {
	from DeliveryState
	to   DeliveryState
	op   DeliveryOperation
}

// deliveryTransitions is the whole table. A change not listed here is
// refused; in particular:
//
//   - nothing moves a message INTO awaiting_key — such a row is only ever
//     inserted, and only the replacement and a local verdict take it out;
//   - delivered and seen never become undeliverable: a late decrypt_failed
//     about a confirmed message leaves only a mark in its metadata;
//   - undeliverable is final, except no_signed_receipt → delivered. That
//     one was set without an authenticated signal, so a signed receipt from
//     the recipient still proves the message arrived by another route.
var deliveryTransitions = []deliveryTransition{
	{DeliveryStateOf(DeliveryStatusAwaitingKey), DeliveryStateOf(DeliveryStatusSent), DeliveryOpReplaceAwaitingKey},
	{DeliveryStateOf(DeliveryStatusAwaitingKey), UndeliverableDeliveryState(UndeliverablePendingOpenFailed), DeliveryOpSettleUndeliverable},
	{DeliveryStateOf(DeliveryStatusAwaitingKey), UndeliverableDeliveryState(UndeliverableRecipientRefusedDM), DeliveryOpSettleUndeliverable},
	{DeliveryStateOf(DeliveryStatusAwaitingKey), UndeliverableDeliveryState(UndeliverableFileMissing), DeliveryOpSettleUndeliverable},
	{DeliveryStateOf(DeliveryStatusSent), DeliveryStateOf(DeliveryStatusDelivered), DeliveryOpReceipt},
	{DeliveryStateOf(DeliveryStatusSent), DeliveryStateOf(DeliveryStatusSeen), DeliveryOpReceipt},
	{DeliveryStateOf(DeliveryStatusDelivered), DeliveryStateOf(DeliveryStatusSeen), DeliveryOpReceipt},
	{DeliveryStateOf(DeliveryStatusSent), UndeliverableDeliveryState(UndeliverableLayerRejected), DeliveryOpSettleUndeliverable},
	{DeliveryStateOf(DeliveryStatusSent), UndeliverableDeliveryState(UndeliverableUnreadableByRecipient), DeliveryOpSettleUndeliverable},
	{DeliveryStateOf(DeliveryStatusSent), UndeliverableDeliveryState(UndeliverableNoSignedReceipt), DeliveryOpSettleUndeliverable},
	{UndeliverableDeliveryState(UndeliverableNoSignedReceipt), DeliveryStateOf(DeliveryStatusDelivered), DeliveryOpLateSignedReceipt},
}

// DeliveryTransitionAllowed reports whether op may change a message from
// one state to another.
func DeliveryTransitionAllowed(from, to DeliveryState, op DeliveryOperation) bool {
	for _, row := range deliveryTransitions {
		if row.from == from && row.to == to && row.op == op {
			return true
		}
	}
	return false
}

// RequireDeliveryTransition is DeliveryTransitionAllowed as an error, for
// the methods that refuse a request the table does not allow.
func RequireDeliveryTransition(from, to DeliveryState, op DeliveryOperation) error {
	if DeliveryTransitionAllowed(from, to, op) {
		return nil
	}
	return fmt.Errorf("%w: %s -> %s by %s", ErrDeliveryTransitionRefused, from, to, op)
}

// DeliveryTransitionSources returns, in table order, every state op may
// change into to. It is the table read the way a conditional UPDATE needs
// it: the statuses its WHERE clause may match.
func DeliveryTransitionSources(to DeliveryState, op DeliveryOperation) []DeliveryState {
	var sources []DeliveryState
	for _, row := range deliveryTransitions {
		if row.to == to && row.op == op {
			sources = append(sources, row.from)
		}
	}
	return sources
}
