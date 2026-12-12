package domain

import (
	"errors"
	"fmt"
	"time"
)

// ErrInvalidUnsignedDeliveredTally marks a stored tally that cannot be one.
var ErrInvalidUnsignedDeliveredTally = errors.New("domain: invalid unsigned delivered tally")

// The limit on unsigned receipts for a layered message.
//
// A build that cannot read the layer stores the message as unreadable and
// answers every retry with an unsigned delivered, and never sends
// decrypt_failed without an application. Such a receipt does not confirm a
// layered message, so without a limit the message would stay sent and be
// retried forever. Counted are not attempts — a recipient that is merely
// offline answers none, and its message waits without a deadline like a
// classic one — but unsigned delivered receipts from the recipient.
const (
	// UnsignedDeliveredLimitCount is how many counted receipts the limit
	// needs.
	UnsignedDeliveredLimitCount = 3
	// UnsignedDeliveredLimitAge is how long after the first counted receipt
	// the limit can be reached at the earliest.
	UnsignedDeliveredLimitAge = 24 * time.Hour
	// UnsignedDeliveredMinInterval is how long after the previous counted
	// receipt the next one counts: one receipt multiplied by the transit
	// must not speed the limit up.
	UnsignedDeliveredMinInterval = 10 * time.Minute
)

// UnsignedDeliveredTally is the count of unsigned delivered receipts a
// layered message has received, with the moments of the first and the last
// counted one. It survives a restart in the message's metadata.
//
// The empty tally has counted nothing, and its moments are absent rather
// than zero times.
type UnsignedDeliveredTally struct {
	count uint32
	first time.Time
	last  time.Time
}

// NewUnsignedDeliveredTally is the tally of a message that has received no
// unsigned receipt yet.
func NewUnsignedDeliveredTally() UnsignedDeliveredTally {
	return UnsignedDeliveredTally{}
}

// RestoreUnsignedDeliveredTally rebuilds a stored tally. A stored tally has
// counted at least one receipt, and its last receipt is not before its first.
func RestoreUnsignedDeliveredTally(count uint32, first, last time.Time) (UnsignedDeliveredTally, error) {
	switch {
	case count == 0:
		return UnsignedDeliveredTally{}, fmt.Errorf("%w: no receipt counted", ErrInvalidUnsignedDeliveredTally)
	case last.Before(first):
		return UnsignedDeliveredTally{}, fmt.Errorf("%w: last receipt precedes the first", ErrInvalidUnsignedDeliveredTally)
	default:
		return UnsignedDeliveredTally{count: count, first: first, last: last}, nil
	}
}

// Count returns how many receipts were counted.
func (t UnsignedDeliveredTally) Count() uint32 { return t.count }

// First returns the moment of the first counted receipt, absent when none
// was counted.
func (t UnsignedDeliveredTally) First() OptionalTime {
	if t.count == 0 {
		return OptionalTime{}
	}
	return TimeOf(t.first)
}

// Last returns the moment of the last counted receipt, absent when none was
// counted.
func (t UnsignedDeliveredTally) Last() OptionalTime {
	if t.count == 0 {
		return OptionalTime{}
	}
	return TimeOf(t.last)
}

// Record counts a receipt that arrived at, and reports whether it counted.
// A receipt less than UnsignedDeliveredMinInterval after the previous counted
// one — or before it, on a clock that went back — leaves the tally as is.
func (t UnsignedDeliveredTally) Record(at time.Time) (UnsignedDeliveredTally, bool) {
	if t.count == 0 {
		return UnsignedDeliveredTally{count: 1, first: at, last: at}, true
	}
	if at.Sub(t.last) < UnsignedDeliveredMinInterval {
		return t, false
	}
	return UnsignedDeliveredTally{count: t.count + 1, first: t.first, last: at}, true
}

// LimitReached reports whether, at now, the message has received enough
// unsigned receipts over long enough to be settled as no_signed_receipt.
func (t UnsignedDeliveredTally) LimitReached(now time.Time) bool {
	return t.count >= UnsignedDeliveredLimitCount && now.Sub(t.first) >= UnsignedDeliveredLimitAge
}
