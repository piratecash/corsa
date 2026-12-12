package domain

import (
	"errors"
	"strings"
	"testing"
)

func TestEnvelopeProtectionIsExplicit(t *testing.T) {
	var unset EnvelopeProtection
	if unset.Valid() {
		t.Fatal("zero EnvelopeProtection reports Valid: an unclassified envelope would pass as classic")
	}
	if unset.IsClassic() {
		t.Fatal("zero EnvelopeProtection reports classic")
	}
	if _, ok := unset.LayerProfile(); ok {
		t.Fatal("zero EnvelopeProtection reports a layer profile")
	}

	classic := ClassicEnvelopeProtection()
	if !classic.Valid() || !classic.IsClassic() {
		t.Fatalf("classic protection = %+v", classic)
	}
	if _, ok := classic.LayerProfile(); ok {
		t.Fatal("classic protection reports a layer profile")
	}

	layered, err := LayeredEnvelopeProtection(LayerProfile1)
	if err != nil {
		t.Fatalf("LayeredEnvelopeProtection(1): %v", err)
	}
	if !layered.Valid() || layered.IsClassic() {
		t.Fatalf("layered protection = %+v", layered)
	}
	if profile, ok := layered.LayerProfile(); !ok || profile != LayerProfile1 {
		t.Fatalf("LayerProfile = %v, %v; want 1, true", profile, ok)
	}
	if layered == classic {
		t.Fatal("layered and classic protections compare equal")
	}
	for _, p := range []LayerProfileID{0, 2} {
		if _, err := LayeredEnvelopeProtection(p); err == nil {
			t.Fatalf("LayeredEnvelopeProtection(%d) accepted an unregistered profile", p)
		}
	}
	for want, p := range map[string]EnvelopeProtection{"unset": unset, "classic": classic, "layered-profile-1": layered} {
		if got := p.String(); got != want {
			t.Fatalf("String = %q, want %q", got, want)
		}
	}
}

func TestEnvelopeFingerprintText(t *testing.T) {
	var zero EnvelopeFingerprint
	if !zero.IsZero() || zero.String() != "" {
		t.Fatalf("zero fingerprint: IsZero=%v String=%q", zero.IsZero(), zero.String())
	}
	var fp EnvelopeFingerprint
	fp[0], fp[31] = 0xAB, 0x01
	text := fp.String()
	if fp.IsZero() || len(text) != 64 || !strings.HasPrefix(text, "ab") || !strings.HasSuffix(text, "01") {
		t.Fatalf("fingerprint text = %q", text)
	}
}

// TestEnvelopeFingerprintTextRoundTrip: the wire form is exactly the 64
// lowercase hex digits String prints; the zero value, a wrong length and
// any other spelling are refused on both sides.
func TestEnvelopeFingerprintTextRoundTrip(t *testing.T) {
	var fp EnvelopeFingerprint
	fp[0], fp[31] = 0xAB, 0x01
	text, err := fp.MarshalText()
	if err != nil || string(text) != fp.String() {
		t.Fatalf("MarshalText = %q, %v; want %q", text, err, fp.String())
	}
	var back EnvelopeFingerprint
	if err := back.UnmarshalText(text); err != nil || back != fp {
		t.Fatalf("UnmarshalText(%q) = %x, %v", text, back, err)
	}
	if _, err := (EnvelopeFingerprint{}).MarshalText(); !errors.Is(err, ErrInvalidEnvelopeFingerprint) {
		t.Fatalf("MarshalText(zero) = %v, want ErrInvalidEnvelopeFingerprint", err)
	}
	for _, raw := range []string{
		"",
		strings.Repeat("0", 64),
		strings.ToUpper(fp.String()),
		fp.String()[:62],
		fp.String() + "00",
		"zz" + fp.String()[2:],
	} {
		var decoded EnvelopeFingerprint
		if err := decoded.UnmarshalText([]byte(raw)); !errors.Is(err, ErrInvalidEnvelopeFingerprint) {
			t.Fatalf("UnmarshalText(%q) = %v, want ErrInvalidEnvelopeFingerprint", raw, err)
		}
	}
}

func TestLayerProfileAllowsTopic(t *testing.T) {
	if DirectMessageTopic != "dm" {
		t.Fatalf("DirectMessageTopic = %q, want dm", DirectMessageTopic)
	}
	if !LayerProfile1.AllowsTopic(DirectMessageTopic) {
		t.Fatal("profile 1 refuses the dm topic")
	}
	for _, topic := range []MessageTopic{"", "dm-control", "DM", GlobalMessageTopic} {
		if LayerProfile1.AllowsTopic(topic) {
			t.Fatalf("profile 1 allows topic %q", topic)
		}
	}
	if LayerProfileID(2).AllowsTopic(DirectMessageTopic) {
		t.Fatal("an unregistered profile allows a topic")
	}
}
