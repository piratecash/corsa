package desktop

import (
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// pq_contact.go decides what the contact menu says about the contact's
// post-quantum protection and which of its two changes it offers. It draws
// nothing.

// pqContactLine is one line of the contact's protection state: an i18n key
// and its arguments.
type pqContactLine struct {
	key  string
	args []any
	// hint is a dim explanation of the line before it rather than a state.
	hint bool
}

// contactProtectionLines is the contact's protection state as the contact
// menu lists it; empty for a contact with nothing to remark on.
func contactProtectionLines(view service.ContactProtectionView) []pqContactLine {
	var lines []pqContactLine
	if view.RequiredSince.Present() {
		lines = append(lines, pqContactLine{key: "contact.pq.required"})
	}
	if view.Downgraded {
		lines = append(lines, pqContactLine{key: "contact.pq.downgraded"})
	}
	if view.ClassicUntilKeys {
		lines = append(lines, pqContactLine{key: "contact.pq.classic_until_keys"})
	}
	if view.KeyConflicts > 0 {
		lines = append(lines,
			pqContactLine{key: "contact.pq.key_conflicts", args: []any{int(view.KeyConflicts)}},
			pqContactLine{key: "contact.pq.key_conflicts_hint", hint: true},
		)
	}
	return lines
}

// pqMarkChange is the contact menu's item for the mark "no PQ until keys".
// It starts at one so the zero value is no item.
type pqMarkChange uint8

const (
	// pqMarkClassic sets the mark; it asks first.
	pqMarkClassic pqMarkChange = iota + 1
	// pqUnmarkClassic takes it back at once.
	pqUnmarkClassic
)

// pqMarkItems names each change's menu item.
var pqMarkItems = map[pqMarkChange]string{
	pqMarkClassic:   "context.pq_mark",
	pqUnmarkClassic: "context.pq_unmark",
}

// contactPQMenu is which of the two protection items the contact menu shows.
type contactPQMenu struct {
	// mark is absent while the contact's layer is required: the mark would
	// not act there.
	mark domain.Optional[pqMarkChange]
	// release offers to take the requirement back, only while there is one.
	release bool
}

// contactPQItems is the contact menu's protection items for view.
func contactPQItems(view service.ContactProtectionView) contactPQMenu {
	if view.RequiredSince.Present() {
		return contactPQMenu{release: true}
	}
	if view.ClassicUntilKeys {
		return contactPQMenu{mark: domain.Some(pqUnmarkClassic)}
	}
	return contactPQMenu{mark: domain.Some(pqMarkClassic)}
}
