package domain

import (
	"errors"
	"fmt"
)

// ErrInvalidLayerOpenOutcome marks a value that is not a layer open outcome,
// or one that has no wire form.
var ErrInvalidLayerOpenOutcome = errors.New("domain: invalid layer open outcome")

// LayerOpenOutcome is what the recipient of a direct message learned about
// its outer layer before the message turned out unreadable. A decrypt_failed
// notice carries it, so the author can tell a recipient that opened the
// outer layer from one that never read it.
//
// It starts at one: the zero value is no outcome at all and is never sent.
type LayerOpenOutcome uint8

const (
	// LayerOpenAbsent — the notice carried no outcome: it comes from a
	// build that predates the field and so cannot read a layered envelope.
	// It is produced only by decoding such a notice, never chosen.
	LayerOpenAbsent LayerOpenOutcome = iota + 1
	// LayerOpenOuterOpened — the envelope is layered, its outer layer
	// opened with the recipient's layer key and the inner one did not: the
	// recipient's box key changed.
	LayerOpenOuterOpened
	// LayerOpenNotLayered — the envelope has no outer layer.
	LayerOpenNotLayered
)

// layerOpenOutcomeText is the wire form of the outcomes that have one.
// Absent is the absence of the field and has none.
var layerOpenOutcomeText = map[LayerOpenOutcome]string{
	LayerOpenOuterOpened: "outer_opened",
	LayerOpenNotLayered:  "not_layered",
}

// Valid reports whether o is one of the outcomes, Absent included.
func (o LayerOpenOutcome) Valid() bool {
	switch o {
	case LayerOpenAbsent, LayerOpenOuterOpened, LayerOpenNotLayered:
		return true
	default:
		return false
	}
}

// Reported reports whether o is an outcome a reader states: every outcome
// but Absent, which only a decoder produces.
func (o LayerOpenOutcome) Reported() bool {
	_, ok := layerOpenOutcomeText[o]
	return ok
}

// String returns the wire form, "absent" for Absent and "unset" otherwise.
func (o LayerOpenOutcome) String() string {
	if text, ok := layerOpenOutcomeText[o]; ok {
		return text
	}
	if o == LayerOpenAbsent {
		return "absent"
	}
	return "unset"
}

// MarshalText encodes a reported outcome. Absent and the zero value are
// refused: the first is written by leaving the field out, the second is no
// outcome.
func (o LayerOpenOutcome) MarshalText() ([]byte, error) {
	text, ok := layerOpenOutcomeText[o]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrInvalidLayerOpenOutcome, uint8(o))
	}
	return []byte(text), nil
}

// UnmarshalText accepts exactly the texts MarshalText produces.
func (o *LayerOpenOutcome) UnmarshalText(text []byte) error {
	for outcome, wire := range layerOpenOutcomeText {
		if wire == string(text) {
			*o = outcome
			return nil
		}
	}
	return fmt.Errorf("%w: %q", ErrInvalidLayerOpenOutcome, text)
}
