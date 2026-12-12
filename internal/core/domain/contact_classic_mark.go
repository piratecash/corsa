package domain

import "errors"

// contact_classic_mark.go names the outcomes of the user's mark "classic
// until it has keys" (ContactLayerRequirement.ClassicUntilKeys) that a
// caller across a transport boundary must tell apart: the RPC maps them to
// its status codes, the SDK re-exports them.

var (
	// ErrContactLayerRequired: the contact's post-quantum layer is
	// required, so the mark "classic until it has keys" would change
	// nothing — the mark applies only while the layer is not required — and
	// it is refused rather than stored as a setting that silently does not
	// act.
	ErrContactLayerRequired = errors.New("domain: the contact's post-quantum layer is required; it cannot be marked classic until it has keys")
	// ErrContactLayerMarkUnavailable: the client has no protection gate
	// (no node or no state database), so there is no stored requirement to
	// put the mark on.
	ErrContactLayerMarkUnavailable = errors.New("domain: contact layer marks are unavailable without the protection gate")
)
