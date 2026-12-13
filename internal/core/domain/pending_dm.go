package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// ErrInvalidPendingDMDecision marks a decision snapshot that cannot be one:
// no policy, or a layer kind that publishes no key.
var ErrInvalidPendingDMDecision = errors.New("domain: invalid pending dm decision")

// PendingDMDecision is the decision a pending direct message was held
// under: the author's protection policy and the layer kinds the contact
// required at that moment. It is bound into the sealed pending message, so
// a stored row cannot be moved under a weaker decision without the seal
// failing, and it is stored next to it so the queue can decide again
// without opening anything.
//
// The kinds are kept sorted and without repeats: two snapshots of the same
// decision must encode to the same bytes, or a row sealed under one would
// not open under the other.
type PendingDMDecision struct {
	policy   DMProtectionPolicy
	required []LayerKind
}

// NewPendingDMDecision builds a validated snapshot. An empty set of
// required kinds is a real decision — the contact required nothing yet —
// not an absence of one.
func NewPendingDMDecision(policy DMProtectionPolicy, required ...LayerKind) (PendingDMDecision, error) {
	if !policy.Valid() {
		return PendingDMDecision{}, fmt.Errorf("%w: policy %d", ErrInvalidPendingDMDecision, uint8(policy))
	}
	kinds := make([]LayerKind, 0, len(required))
	for _, kind := range required {
		if !kind.PublishesKeys() {
			return PendingDMDecision{}, fmt.Errorf("%w: %s publishes no layer key", ErrInvalidPendingDMDecision, kind)
		}
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	return PendingDMDecision{policy: policy, required: slices.Compact(kinds)}, nil
}

// Valid reports whether d was built by NewPendingDMDecision; the zero value
// is no decision.
func (d PendingDMDecision) Valid() bool { return d.policy.Valid() }

// Policy returns the author's protection policy.
func (d PendingDMDecision) Policy() DMProtectionPolicy { return d.policy }

// RequiredKinds returns the kinds the contact required, sorted ascending.
// The slice is a copy.
func (d PendingDMDecision) RequiredKinds() []LayerKind { return slices.Clone(d.required) }

// pendingDMDecisionJSON is the stored form. The policy goes through its own
// text encoder, so a value that is not a policy is never written.
type pendingDMDecisionJSON struct {
	Policy        DMProtectionPolicy `json:"policy"`
	RequiredKinds []LayerKind        `json:"required_kinds"`
}

// MarshalJSON writes the snapshot; the zero value is refused rather than
// stored as a decision nobody made.
func (d PendingDMDecision) MarshalJSON() ([]byte, error) {
	if !d.Valid() {
		return nil, fmt.Errorf("%w: no decision", ErrInvalidPendingDMDecision)
	}
	required := d.required
	if required == nil {
		required = []LayerKind{}
	}
	return json.Marshal(pendingDMDecisionJSON{Policy: d.policy, RequiredKinds: required})
}

// UnmarshalJSON reads exactly what MarshalJSON writes and validates it the
// way the constructor does. The receiver is left untouched on failure.
func (d *PendingDMDecision) UnmarshalJSON(data []byte) error {
	var stored struct {
		Policy        *DMProtectionPolicy `json:"policy"`
		RequiredKinds *[]LayerKind        `json:"required_kinds"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPendingDMDecision, err)
	}
	if stored.Policy == nil || stored.RequiredKinds == nil {
		return fmt.Errorf("%w: incomplete snapshot", ErrInvalidPendingDMDecision)
	}
	decision, err := NewPendingDMDecision(*stored.Policy, *stored.RequiredKinds...)
	if err != nil {
		return err
	}
	*d = decision
	return nil
}
