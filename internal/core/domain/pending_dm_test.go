package domain

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
)

func TestPendingDMDecisionIsCanonical(t *testing.T) {
	one, err := NewPendingDMDecision(DMProtectionRequireLayered, LayerKindMLKEM768, LayerKindMLKEM768)
	if err != nil {
		t.Fatalf("NewPendingDMDecision: %v", err)
	}
	other, err := NewPendingDMDecision(DMProtectionRequireLayered, LayerKindMLKEM768)
	if err != nil {
		t.Fatalf("NewPendingDMDecision: %v", err)
	}
	if !slices.Equal(one.RequiredKinds(), other.RequiredKinds()) {
		t.Fatalf("one decision, two forms: %v and %v", one.RequiredKinds(), other.RequiredKinds())
	}
	kinds := one.RequiredKinds()
	kinds[0] = LayerKindClassic
	if one.RequiredKinds()[0] != LayerKindMLKEM768 {
		t.Fatal("RequiredKinds hands out the snapshot's own slice")
	}
}

func TestPendingDMDecisionRefusesWhatIsNoDecision(t *testing.T) {
	cases := map[string]func() error{
		"no policy": func() error { _, err := NewPendingDMDecision(0); return err },
		"classic kind": func() error {
			_, err := NewPendingDMDecision(DMProtectionPreferLayered, LayerKindClassic)
			return err
		},
		"unknown kind": func() error {
			_, err := NewPendingDMDecision(DMProtectionPreferLayered, LayerKind(9))
			return err
		},
		"marshal zero": func() error { _, err := json.Marshal(PendingDMDecision{}); return err },
	}
	for name, run := range cases {
		if err := run(); !errors.Is(err, ErrInvalidPendingDMDecision) {
			t.Errorf("%s: %v, want ErrInvalidPendingDMDecision", name, err)
		}
	}
	if (PendingDMDecision{}).Valid() {
		t.Error("the zero value claims to be a decision")
	}
}

func TestPendingDMDecisionJSONRoundTrip(t *testing.T) {
	for _, required := range [][]LayerKind{nil, {LayerKindMLKEM768}} {
		decision, err := NewPendingDMDecision(DMProtectionPreferLayered, required...)
		if err != nil {
			t.Fatalf("NewPendingDMDecision: %v", err)
		}
		// Inside the structure a reader really decodes, not only bare.
		type row struct {
			Decision PendingDMDecision `json:"decision"`
		}
		encoded, err := json.Marshal(row{Decision: decision})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var decoded row
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("unmarshal %s: %v", encoded, err)
		}
		if decoded.Decision.Policy() != decision.Policy() || !slices.Equal(decoded.Decision.RequiredKinds(), decision.RequiredKinds()) {
			t.Fatalf("round trip changed the decision: %s", encoded)
		}
	}
}

func TestPendingDMDecisionUnmarshalRefusesPartialOrInvalid(t *testing.T) {
	for _, text := range []string{
		`{}`,
		`{"policy":"prefer_layered"}`,
		`{"required_kinds":[1]}`,
		`{"policy":"weak","required_kinds":[]}`,
		`{"policy":"prefer_layered","required_kinds":[0]}`,
		`[]`,
	} {
		decision, _ := NewPendingDMDecision(DMProtectionRequireLayered, LayerKindMLKEM768)
		if err := json.Unmarshal([]byte(text), &decision); !errors.Is(err, ErrInvalidPendingDMDecision) {
			t.Errorf("%s: %v, want ErrInvalidPendingDMDecision", text, err)
		}
		if decision.Policy() != DMProtectionRequireLayered {
			t.Errorf("%s: a refused decode changed the receiver", text)
		}
	}
}
