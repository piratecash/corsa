package domain

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestReceiptSignaturePolicyRules(t *testing.T) {
	cases := map[string]struct {
		policy                     ReceiptSignaturePolicy
		requires, negotiated       bool
		unsignedProved, unsignedAt bool
	}{
		"unsigned":       {ReceiptSignatureUnsigned, false, false, true, true},
		"negotiated":     {ReceiptSignatureNegotiated, true, true, true, false},
		"strict":         {ReceiptSignatureStrict, true, false, false, false},
		"layered strict": {ReceiptSignatureLayeredStrict, true, true, false, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if !tc.policy.Valid() {
				t.Fatal("Valid() = false")
			}
			if got := tc.policy.RequiresSignature(); got != tc.requires {
				t.Fatalf("RequiresSignature() = %v, want %v", got, tc.requires)
			}
			if got := tc.policy.AllowsNegotiatedDelivery(); got != tc.negotiated {
				t.Fatalf("AllowsNegotiatedDelivery() = %v, want %v", got, tc.negotiated)
			}
			if got := tc.policy.AcceptsUnsignedReceipt(true); got != tc.unsignedProved {
				t.Fatalf("AcceptsUnsignedReceipt(proved legacy direct) = %v, want %v", got, tc.unsignedProved)
			}
			if got := tc.policy.AcceptsUnsignedReceipt(false); got != tc.unsignedAt {
				t.Fatalf("AcceptsUnsignedReceipt(other transport) = %v, want %v", got, tc.unsignedAt)
			}
		})
	}
}

func TestReceiptSignaturePolicyUnsetIsNotAPolicy(t *testing.T) {
	var unset ReceiptSignaturePolicy
	if unset.Valid() || ReceiptSignaturePolicy(5).Valid() {
		t.Fatal("unset or unknown value reported as a policy")
	}
	// A value that is not a policy is a lost answer, and a lost answer must
	// not confirm a message that may have demanded a signature: every
	// predicate answers as the strictest policy does.
	for _, lost := range []ReceiptSignaturePolicy{unset, ReceiptSignaturePolicy(9)} {
		if !lost.RequiresSignature() {
			t.Fatalf("%d: RequiresSignature() = false, want true", uint8(lost))
		}
		if lost.AllowsNegotiatedDelivery() {
			t.Fatalf("%d: AllowsNegotiatedDelivery() = true, want false", uint8(lost))
		}
		if lost.AcceptsUnsignedReceipt(true) || lost.AcceptsUnsignedReceipt(false) {
			t.Fatalf("%d: an unsigned receipt confirms a message whose policy was lost", uint8(lost))
		}
	}
	if _, err := unset.MarshalText(); !errors.Is(err, ErrInvalidReceiptSignaturePolicy) {
		t.Fatalf("MarshalText(unset) = %v, want ErrInvalidReceiptSignaturePolicy", err)
	}
	for _, raw := range []string{"", "LayeredStrict", "layered-strict", "1"} {
		var policy ReceiptSignaturePolicy
		if err := policy.UnmarshalText([]byte(raw)); !errors.Is(err, ErrInvalidReceiptSignaturePolicy) {
			t.Fatalf("UnmarshalText(%q) = %v, want ErrInvalidReceiptSignaturePolicy", raw, err)
		}
	}
}

// TestReceiptSignaturePolicyRoundTrip covers the bare value and a structure
// that carries it the way chatlog metadata does, so a decoder that can read
// the value but not its container is caught here.
func TestReceiptSignaturePolicyRoundTrip(t *testing.T) {
	type metadata struct {
		NeverEmitted bool                   `json:"never_emitted,omitempty"`
		Policy       ReceiptSignaturePolicy `json:"receipt_signature_policy"`
	}
	wire := map[ReceiptSignaturePolicy]string{
		ReceiptSignatureUnsigned:      "unsigned",
		ReceiptSignatureNegotiated:    "negotiated",
		ReceiptSignatureStrict:        "strict",
		ReceiptSignatureLayeredStrict: "layered_strict",
	}
	for policy, text := range wire {
		raw, err := policy.MarshalText()
		if err != nil || string(raw) != text {
			t.Fatalf("MarshalText(%s) = %q, %v; want %q", policy, raw, err, text)
		}
		var back ReceiptSignaturePolicy
		if err := back.UnmarshalText(raw); err != nil || back != policy {
			t.Fatalf("UnmarshalText(%q) = %s, %v", raw, back, err)
		}
		encoded, err := json.Marshal(metadata{NeverEmitted: true, Policy: policy})
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		var decoded metadata
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.Policy != policy || !decoded.NeverEmitted {
			t.Fatalf("round trip of %s = %+v, %v", encoded, decoded, err)
		}
	}
	if _, err := json.Marshal(metadata{}); !errors.Is(err, ErrInvalidReceiptSignaturePolicy) {
		t.Fatalf("json.Marshal with an unset policy = %v, want ErrInvalidReceiptSignaturePolicy", err)
	}
}

// TestStricterReceiptSignature: the policies form a chain by the receipts
// they accept, and the stricter of two is the one accepting fewer. A value
// that is not a policy is stricter than every policy, so combining a lost
// answer with a known one never weakens it.
func TestStricterReceiptSignature(t *testing.T) {
	chain := []ReceiptSignaturePolicy{
		ReceiptSignatureUnsigned,
		ReceiptSignatureNegotiated,
		ReceiptSignatureLayeredStrict,
		ReceiptSignatureStrict,
		ReceiptSignaturePolicy(0),
	}
	for i, weaker := range chain {
		for _, stricter := range chain[i:] {
			if got := StricterReceiptSignature(weaker, stricter); got != stricter {
				t.Fatalf("StricterReceiptSignature(%s, %s) = %s, want %s", weaker, stricter, got, stricter)
			}
			if got := StricterReceiptSignature(stricter, weaker); got != stricter {
				t.Fatalf("StricterReceiptSignature(%s, %s) = %s, want %s", stricter, weaker, got, stricter)
			}
		}
	}
}
