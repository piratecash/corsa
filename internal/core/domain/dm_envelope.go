package domain

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// DirectMessageTopic is the wire topic of data direct messages.
const DirectMessageTopic MessageTopic = "dm"

// envelopeProtectionKind starts at one so the zero EnvelopeProtection is
// visibly unclassified instead of passing as "classic".
type envelopeProtectionKind uint8

const (
	envelopeProtectionClassic envelopeProtectionKind = iota + 1
	envelopeProtectionLayered
)

// EnvelopeProtection is the classification of a verified dm-v1 envelope:
// classic, or layered under a registered profile. It is decided from the
// signed copies without decrypting anything, so every holder of the envelope
// (author, recipient, a history reader) reaches the same answer.
type EnvelopeProtection struct {
	kind    envelopeProtectionKind
	profile LayerProfileID
}

// ClassicEnvelopeProtection is an envelope without an outer layer.
func ClassicEnvelopeProtection() EnvelopeProtection {
	return EnvelopeProtection{kind: envelopeProtectionClassic}
}

// LayeredEnvelopeProtection is an envelope whose copies carry the outer layer
// of profile.
func LayeredEnvelopeProtection(profile LayerProfileID) (EnvelopeProtection, error) {
	if !profile.Valid() {
		return EnvelopeProtection{}, fmt.Errorf("%w: %d", ErrInvalidLayerProfile, uint8(profile))
	}
	return EnvelopeProtection{kind: envelopeProtectionLayered, profile: profile}, nil
}

// Valid reports whether p was produced by a classification.
func (p EnvelopeProtection) Valid() bool {
	switch p.kind {
	case envelopeProtectionClassic:
		return true
	case envelopeProtectionLayered:
		return p.profile.Valid()
	default:
		return false
	}
}

// IsClassic reports whether the envelope has no outer layer.
func (p EnvelopeProtection) IsClassic() bool { return p.kind == envelopeProtectionClassic }

// LayerProfile returns the profile of a layered envelope; ok is false for a
// classic or unclassified one.
func (p EnvelopeProtection) LayerProfile() (LayerProfileID, bool) {
	if p.kind != envelopeProtectionLayered {
		return 0, false
	}
	return p.profile, true
}

// String returns a log-friendly name.
func (p EnvelopeProtection) String() string {
	switch p.kind {
	case envelopeProtectionClassic:
		return "classic"
	case envelopeProtectionLayered:
		return fmt.Sprintf("layered-profile-%d", uint8(p.profile))
	default:
		return "unset"
	}
}

// EnvelopeFingerprint identifies one signed dm-v1 envelope independently of
// its byte form: SHA-256 of the canonical unsigned encoding and the decoded
// signature. Transit may re-encode an envelope without touching the
// signature, so a hash of the received bytes would name one envelope many
// ways. The zero value means "not computed".
type EnvelopeFingerprint [32]byte

// IsZero reports whether the fingerprint is the zero value.
func (f EnvelopeFingerprint) IsZero() bool { return f == EnvelopeFingerprint{} }

// String returns lowercase hex, or the empty string for the zero value.
func (f EnvelopeFingerprint) String() string {
	if f.IsZero() {
		return ""
	}
	return hex.EncodeToString(f[:])
}

// ErrInvalidEnvelopeFingerprint marks a fingerprint that is not computed
// (the zero value) or whose text is not 64 lowercase hex digits.
var ErrInvalidEnvelopeFingerprint = errors.New("domain: invalid envelope fingerprint")

// MarshalText is the String form. The zero value is refused: a fingerprint
// on the wire always names an envelope.
func (f EnvelopeFingerprint) MarshalText() ([]byte, error) {
	if f.IsZero() {
		return nil, ErrInvalidEnvelopeFingerprint
	}
	return []byte(f.String()), nil
}

// UnmarshalText accepts exactly what MarshalText produces: one spelling per
// fingerprint, so two notices about one envelope compare equal as text too.
func (f *EnvelopeFingerprint) UnmarshalText(text []byte) error {
	var decoded EnvelopeFingerprint
	if len(text) != hex.EncodedLen(len(decoded)) {
		return fmt.Errorf("%w: %d characters", ErrInvalidEnvelopeFingerprint, len(text))
	}
	if _, err := hex.Decode(decoded[:], text); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidEnvelopeFingerprint, err)
	}
	if decoded.IsZero() || decoded.String() != string(text) {
		return fmt.Errorf("%w: not the canonical form", ErrInvalidEnvelopeFingerprint)
	}
	*f = decoded
	return nil
}
