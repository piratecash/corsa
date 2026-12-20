package domain

import (
	"errors"
	"fmt"
)

// ErrInvalidReceiptSignaturePolicy marks a value that is not one of the
// receipt signature policies, on encode or decode.
var ErrInvalidReceiptSignaturePolicy = errors.New("domain: invalid receipt signature policy")

// ReceiptSignaturePolicy is what a direct message demands of the delivery
// receipts that confirm it. It starts at one: the zero value is "unset" and
// is not a policy — Valid reports false and it cannot be encoded. Every
// carrier states its policy explicitly (transit envelopes, broadcast
// messages and a classic row without metadata are unsigned, a dm-v2
// envelope strict, a dm-v1 envelope what its layer profile or opened copy
// says), so an unset value is a lost answer, and the predicates read it as
// the strictest policy: a lost answer must not let an unsigned receipt
// confirm a message that may have demanded a signature.
type ReceiptSignaturePolicy uint8

// DTypeDeliveryReceipt carries encrypted, envelope-bound DM receipts.
const DTypeDeliveryReceipt DType = "delivery_receipt"

// ReceiptSignatureUnset names the lost answer where code produces one on
// purpose (a stored policy that no longer parses), so a reader sees the
// decision instead of a bare zero. It is not a policy.
const ReceiptSignatureUnset ReceiptSignaturePolicy = 0

const (
	// ReceiptSignatureUnsigned — a legacy DM: any authentic-by-transport
	// receipt confirms it.
	ReceiptSignatureUnsigned ReceiptSignaturePolicy = iota + 1
	// ReceiptSignatureNegotiated — a classic dm-v1 whose author asked for
	// signed receipts. The receipt may travel through the negotiated channel
	// (a proved direct writer or a control DM), and an unsigned receipt is
	// still accepted from a proved direct session with a legacy build.
	ReceiptSignatureNegotiated
	// ReceiptSignatureStrict — dm-v2: a signed receipt only, and never
	// through the negotiated channel, which an old relay would strip.
	ReceiptSignatureStrict
	// ReceiptSignatureLayeredStrict — a dm-v1 envelope under a layer
	// profile. A signed receipt only, delivered through the negotiated
	// channel; the legacy-direct relaxation does not apply, because every
	// build that reads the profile signs its receipts.
	ReceiptSignatureLayeredStrict
)

// receiptSignatureRule is what one policy allows. strictness orders the
// policies by the receipts they accept: each one accepts a subset of what
// the one below it accepts.
type receiptSignatureRule struct {
	text                string
	strictness          uint8
	requiresSignature   bool
	negotiatedDelivery  bool
	unsignedOnProvedOld bool
}

var receiptSignatureRules = map[ReceiptSignaturePolicy]receiptSignatureRule{
	ReceiptSignatureUnsigned:      {text: "unsigned", strictness: 0, unsignedOnProvedOld: true},
	ReceiptSignatureNegotiated:    {text: "negotiated", strictness: 1, requiresSignature: true, negotiatedDelivery: true, unsignedOnProvedOld: true},
	ReceiptSignatureLayeredStrict: {text: "layered_strict", strictness: 2, requiresSignature: true, negotiatedDelivery: true},
	ReceiptSignatureStrict:        {text: "strict", strictness: 3, requiresSignature: true},
}

// unsetReceiptSignatureStrictness ranks a value that is not a policy above
// every policy: combined with a known answer, a lost one never weakens it.
const unsetReceiptSignatureStrictness = 4

// rule is the policy's rule, or the strictest rule for a value that is not
// a policy. Predicates answer through it, which is what makes an unset value
// fail closed instead of reading as "demands nothing".
func (p ReceiptSignaturePolicy) rule() receiptSignatureRule {
	if rule, ok := receiptSignatureRules[p]; ok {
		return rule
	}
	return receiptSignatureRules[ReceiptSignatureStrict]
}

func (p ReceiptSignaturePolicy) strictness() uint8 {
	if rule, ok := receiptSignatureRules[p]; ok {
		return rule.strictness
	}
	return unsetReceiptSignatureStrictness
}

// Valid reports whether p is one of the policies.
func (p ReceiptSignaturePolicy) Valid() bool {
	_, ok := receiptSignatureRules[p]
	return ok
}

// RequiresSignature reports whether the receipt must carry the recipient's
// signature, apart from the legacy-direct relaxation of AcceptsUnsignedReceipt.
// An unset value requires one.
func (p ReceiptSignaturePolicy) RequiresSignature() bool {
	return p.rule().requiresSignature
}

// AllowsNegotiatedDelivery reports whether the signed receipt may travel
// through the negotiated channel — a proved direct writer or a control DM —
// and stay out of the relay receipt backlog. An unset value does not allow
// it, as the strict policy does not.
func (p ReceiptSignaturePolicy) AllowsNegotiatedDelivery() bool {
	return p.rule().negotiatedDelivery
}

// AcceptsUnsignedReceipt reports whether an unsigned receipt confirms the
// message. provedLegacyDirect is a receipt delivered over a proved direct
// session with a build that cannot sign. An unset value accepts none.
func (p ReceiptSignaturePolicy) AcceptsUnsignedReceipt(provedLegacyDirect bool) bool {
	rule := p.rule()
	return !rule.requiresSignature || provedLegacyDirect && rule.unsignedOnProvedOld
}

// StricterReceiptSignature returns whichever of a and b accepts fewer
// receipts. A value that is not a policy is stricter than every policy, so
// it is returned as is: the caller decides what a lost answer is replaced
// with, never this comparison.
func StricterReceiptSignature(a, b ReceiptSignaturePolicy) ReceiptSignaturePolicy {
	if b.strictness() > a.strictness() {
		return b
	}
	return a
}

// String returns the text form, or "unset" for a value that is not a policy.
func (p ReceiptSignaturePolicy) String() string {
	if rule, ok := receiptSignatureRules[p]; ok {
		return rule.text
	}
	return "unset"
}

// MarshalText refuses the unset value: a stored policy is always a decision.
func (p ReceiptSignaturePolicy) MarshalText() ([]byte, error) {
	rule, ok := receiptSignatureRules[p]
	if !ok {
		return nil, fmt.Errorf("%w: %d", ErrInvalidReceiptSignaturePolicy, uint8(p))
	}
	return []byte(rule.text), nil
}

// UnmarshalText accepts exactly the texts MarshalText produces.
func (p *ReceiptSignaturePolicy) UnmarshalText(text []byte) error {
	for policy, rule := range receiptSignatureRules {
		if rule.text == string(text) {
			*p = policy
			return nil
		}
	}
	return fmt.Errorf("%w: %q", ErrInvalidReceiptSignaturePolicy, text)
}
