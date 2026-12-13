package desktop

import (
	"errors"
	"fmt"
)

// upgrade_notice.go is the one-time notice after the run that migrated the
// state database through the layered-delivery format: from then on an
// earlier release no longer opens the file, and going back loses what came
// since. It is said once, after the migration that made it true, and never
// on a fresh install, which had nothing to go back to.

// errInvalidLayeredDeliveryNotice marks a stored notice state that is
// neither of the two.
var errInvalidLayeredDeliveryNotice = errors.New("desktop: invalid layered-delivery notice state")

// layeredDeliveryNotice is where the notice stands. A profile that has never
// had one due stores no state at all (Preferences.LayeredDeliveryNotice is
// nil), so neither value below doubles as "never due".
type layeredDeliveryNotice string

const (
	// layeredDeliveryNoticeDue — the database was migrated and the notice
	// has not been shown yet.
	layeredDeliveryNoticeDue layeredDeliveryNotice = "due"
	// layeredDeliveryNoticeShown — the user has seen it.
	layeredDeliveryNoticeShown layeredDeliveryNotice = "shown"
)

func (n layeredDeliveryNotice) valid() bool {
	return n == layeredDeliveryNoticeDue || n == layeredDeliveryNoticeShown
}

// MarshalText refuses a state that is neither.
func (n layeredDeliveryNotice) MarshalText() ([]byte, error) {
	if !n.valid() {
		return nil, fmt.Errorf("%w: %q", errInvalidLayeredDeliveryNotice, string(n))
	}
	return []byte(n), nil
}

// UnmarshalText accepts exactly the texts MarshalText produces.
func (n *layeredDeliveryNotice) UnmarshalText(text []byte) error {
	decoded := layeredDeliveryNotice(text)
	if !decoded.valid() {
		return fmt.Errorf("%w: %q", errInvalidLayeredDeliveryNotice, string(text))
	}
	*n = decoded
	return nil
}

// noteLayeredDeliveryUpgrade makes the notice due when this run's open
// migrated the database through the format (crossed) and none was due or
// shown before. Reports whether it changed the preferences, which the caller
// then saves.
func (p *Preferences) noteLayeredDeliveryUpgrade(crossed bool) bool {
	if !crossed || p.LayeredDeliveryNotice != nil {
		return false
	}
	due := layeredDeliveryNoticeDue
	p.LayeredDeliveryNotice = &due
	return true
}

// layeredDeliveryNoticeDue reports whether the notice is still to be shown.
func (p *Preferences) layeredDeliveryNoticeDue() bool {
	return p != nil && p.LayeredDeliveryNotice != nil && *p.LayeredDeliveryNotice == layeredDeliveryNoticeDue
}

// markLayeredDeliveryNoticeShown records that the user has seen it.
func (p *Preferences) markLayeredDeliveryNoticeShown() {
	shown := layeredDeliveryNoticeShown
	p.LayeredDeliveryNotice = &shown
}
