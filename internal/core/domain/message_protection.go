package domain

import "fmt"

// messageProtectionKind starts at one so the zero MessageProtection is
// visibly undetermined instead of passing as "classic".
type messageProtectionKind uint8

const (
	messageProtectionClassic messageProtectionKind = iota + 1
	messageProtectionLayered
)

// MessageProtection is the encryption a direct message was read under, in
// the terms the application shows it: one classic layer, or the layers of a
// registered profile. It is a property of the message as opened, whatever
// format carried it.
//
// It is a separate type from EnvelopeProtection on purpose. That one
// classifies a dm-v1 envelope and decides receipt policy from it; a dm-v2
// message has no dm-v1 envelope, so describing it as a "classic envelope"
// would hand the receipt rules an answer they were never asked about.
// MessageProtection only says which layers protected the content.
//
// The zero value is "undetermined": nothing classified the message. It is
// never shown as classic.
type MessageProtection struct {
	kind    messageProtectionKind
	profile LayerProfileID
}

// ClassicMessageProtection is a message under the classic layer alone:
// X25519 + AES-256-GCM to the identity box keys, with no outer layer.
func ClassicMessageProtection() MessageProtection {
	return MessageProtection{kind: messageProtectionClassic}
}

// LayeredMessageProtection is a message under the layers of profile.
func LayeredMessageProtection(profile LayerProfileID) (MessageProtection, error) {
	if !profile.Valid() {
		return MessageProtection{}, fmt.Errorf("%w: %d", ErrInvalidLayerProfile, uint8(profile))
	}
	return MessageProtection{kind: messageProtectionLayered, profile: profile}, nil
}

// MessageProtectionOfEnvelope is the protection of a message read from a
// dm-v1 envelope of protection p. An unclassified envelope stays
// undetermined.
func MessageProtectionOfEnvelope(p EnvelopeProtection) MessageProtection {
	if !p.Valid() {
		return MessageProtection{}
	}
	if profile, layered := p.LayerProfile(); layered {
		return MessageProtection{kind: messageProtectionLayered, profile: profile}
	}
	return ClassicMessageProtection()
}

// Determined reports whether a read classified the message.
func (p MessageProtection) Determined() bool {
	switch p.kind {
	case messageProtectionClassic:
		return true
	case messageProtectionLayered:
		return p.profile.Valid()
	default:
		return false
	}
}

// IsClassic reports whether the message is under the classic layer alone.
func (p MessageProtection) IsClassic() bool { return p.kind == messageProtectionClassic }

// LayerProfile returns the profile of a layered message; ok is false for a
// classic or undetermined one.
func (p MessageProtection) LayerProfile() (LayerProfileID, bool) {
	if p.kind != messageProtectionLayered {
		return 0, false
	}
	return p.profile, true
}

// String returns a log-friendly name.
func (p MessageProtection) String() string {
	switch p.kind {
	case messageProtectionClassic:
		return "classic"
	case messageProtectionLayered:
		return fmt.Sprintf("layered-profile-%d", uint8(p.profile))
	default:
		return "undetermined"
	}
}
