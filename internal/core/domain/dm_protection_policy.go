package domain

import "errors"

// ErrInvalidDMProtectionPolicy marks a value that is not a protection
// policy, on encode or decode.
var ErrInvalidDMProtectionPolicy = errors.New("domain: invalid dm protection policy")

// DMProtectionPolicy is what the author of a direct message accepts when the
// recipient's post-quantum layer cannot be used right away. It is snapshotted
// into a pending message, so it is stored and must read back exactly.
//
// It starts at one: the zero value is no decision. A send that states no
// policy takes DefaultDMProtectionPolicy explicitly at its entry point,
// rather than letting zero stand for a policy deep inside the decision.
type DMProtectionPolicy uint8

const (
	// DMProtectionPreferLayered sends under both layers whenever the
	// recipient's layer key is known, waits for it while the recipient may
	// have one, and sends classic to a recipient known to have none. The
	// author may send a waiting message classic by an explicit action.
	DMProtectionPreferLayered DMProtectionPolicy = iota + 1
	// DMProtectionRequireLayered never sends classic: without the
	// recipient's layer key the message waits.
	DMProtectionRequireLayered
)

// DefaultDMProtectionPolicy is the policy of a send whose caller states none.
const DefaultDMProtectionPolicy = DMProtectionPreferLayered

var dmProtectionPolicyText = textEnum[DMProtectionPolicy]{
	DMProtectionPreferLayered:  "prefer_layered",
	DMProtectionRequireLayered: "require_layered",
}

// Valid reports whether p is one of the policies.
func (p DMProtectionPolicy) Valid() bool { return dmProtectionPolicyText.valid(p) }

// String returns the text form, or "unset" for a value that is not a policy.
func (p DMProtectionPolicy) String() string { return dmProtectionPolicyText.name(p) }

// MarshalText refuses a value that is not a policy: a stored snapshot is
// always a decision.
func (p DMProtectionPolicy) MarshalText() ([]byte, error) {
	return dmProtectionPolicyText.marshal(p, ErrInvalidDMProtectionPolicy)
}

// UnmarshalText accepts exactly the texts MarshalText produces. The receiver
// is left untouched on failure.
func (p *DMProtectionPolicy) UnmarshalText(text []byte) error {
	policy, err := dmProtectionPolicyText.unmarshal(text, ErrInvalidDMProtectionPolicy)
	if err != nil {
		return err
	}
	*p = policy
	return nil
}
