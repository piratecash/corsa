package domain

import (
	"errors"
	"testing"
)

// TestMessageProtectionUndeterminedIsExplicit: the zero value is the one
// state a reader that learned nothing can be in, and it must not pass for
// classic — the two read the same on screen only by the absence of a mark,
// and the message menu tells them apart.
func TestMessageProtectionUndeterminedIsExplicit(t *testing.T) {
	var unset MessageProtection
	if unset.Determined() || unset.IsClassic() {
		t.Fatalf("zero MessageProtection = %v: determined=%v classic=%v", unset, unset.Determined(), unset.IsClassic())
	}
	if _, ok := unset.LayerProfile(); ok {
		t.Fatal("zero MessageProtection names a layer profile")
	}

	classic := ClassicMessageProtection()
	if !classic.Determined() || !classic.IsClassic() {
		t.Fatalf("ClassicMessageProtection = %v", classic)
	}
	if _, ok := classic.LayerProfile(); ok {
		t.Fatal("classic protection names a layer profile")
	}

	layered, err := LayeredMessageProtection(LayerProfile1)
	if err != nil {
		t.Fatalf("LayeredMessageProtection(1): %v", err)
	}
	if !layered.Determined() || layered.IsClassic() {
		t.Fatalf("LayeredMessageProtection(1) = %v", layered)
	}
	if profile, ok := layered.LayerProfile(); !ok || profile != LayerProfile1 {
		t.Fatalf("LayerProfile() = %d, %v; want 1, true", profile, ok)
	}

	for _, p := range []LayerProfileID{0, 2, 255} {
		if _, err := LayeredMessageProtection(p); !errors.Is(err, ErrInvalidLayerProfile) {
			t.Fatalf("LayeredMessageProtection(%d) = %v, want ErrInvalidLayerProfile", p, err)
		}
	}
}

// TestMessageProtectionOfEnvelope: a classified dm-v1 envelope maps onto the
// same answer, and an unclassified one stays undetermined instead of
// degrading to classic.
func TestMessageProtectionOfEnvelope(t *testing.T) {
	layeredEnvelope, err := LayeredEnvelopeProtection(LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	layered, err := LayeredMessageProtection(LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		envelope EnvelopeProtection
		want     MessageProtection
	}{
		{"classic", ClassicEnvelopeProtection(), ClassicMessageProtection()},
		{"layered profile 1", layeredEnvelope, layered},
		{"unclassified", EnvelopeProtection{}, MessageProtection{}},
	} {
		if got := MessageProtectionOfEnvelope(tc.envelope); got != tc.want {
			t.Errorf("%s: MessageProtectionOfEnvelope(%v) = %v, want %v", tc.name, tc.envelope, got, tc.want)
		}
	}
}

func TestMessageProtectionString(t *testing.T) {
	layered, err := LayeredMessageProtection(LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		protection MessageProtection
		want       string
	}{
		{MessageProtection{}, "undetermined"},
		{ClassicMessageProtection(), "classic"},
		{layered, "layered-profile-1"},
	} {
		if got := tc.protection.String(); got != tc.want {
			t.Errorf("String() = %q, want %q", got, tc.want)
		}
	}
}
