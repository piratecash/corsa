package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func testFingerprint(first byte) EnvelopeFingerprint {
	var fp EnvelopeFingerprint
	fp[0], fp[31] = first, 0x01
	return fp
}

const testLayerMessageID MessageID = "0b7d81f2-9c48-4a6e-9d10-00000000aa01"

// TestLayerRejectedIsAControlCommand: layer_rejected is a recognised command
// of the control class, so it travels on the control topic and is never
// stored in a chat thread.
func TestLayerRejectedIsAControlCommand(t *testing.T) {
	if !DMCommandLayerRejected.Valid() || !DMCommandLayerRejected.IsControl() {
		t.Fatalf("layer_rejected: Valid=%v IsControl=%v; want both true",
			DMCommandLayerRejected.Valid(), DMCommandLayerRejected.IsControl())
	}
	if DMCommandLayerRejected != "layer_rejected" {
		t.Fatalf("wire name = %q", DMCommandLayerRejected)
	}
}

// TestLayerRejectedPayloadRoundTrip covers the payload alone and inside the
// structure a control DM carries it in, the way the author decodes it.
func TestLayerRejectedPayloadRoundTrip(t *testing.T) {
	payload := LayerRejectedPayload{MessageID: testLayerMessageID, Fingerprint: testFingerprint(0xAB)}
	if !payload.Valid() {
		t.Fatal("a payload with an id and a fingerprint is not valid")
	}
	encoded, err := MarshalLayerRejectedPayload(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(encoded, `"message_id":"`+string(testLayerMessageID)+`"`) ||
		!strings.Contains(encoded, `"fingerprint":"`+payload.Fingerprint.String()+`"`) {
		t.Fatalf("wire form = %s", encoded)
	}
	decoded, err := UnmarshalLayerRejectedPayload(encoded)
	if err != nil || decoded != payload {
		t.Fatalf("UnmarshalLayerRejectedPayload = %+v, %v; want %+v", decoded, err, payload)
	}

	type controlBody struct {
		Command     DMCommand            `json:"command"`
		CommandData LayerRejectedPayload `json:"command_data"`
	}
	raw, err := json.Marshal(controlBody{Command: DMCommandLayerRejected, CommandData: payload})
	if err != nil {
		t.Fatal(err)
	}
	var back controlBody
	if err := json.Unmarshal(raw, &back); err != nil || back.CommandData != payload || back.Command != DMCommandLayerRejected {
		t.Fatalf("container round trip = %+v, %v", back, err)
	}
}

func TestLayerRejectedPayloadRefusesIncompleteNotices(t *testing.T) {
	for name, payload := range map[string]LayerRejectedPayload{
		"no fingerprint": {MessageID: testLayerMessageID},
		"no id":          {Fingerprint: testFingerprint(0xAB)},
		"malformed id":   {MessageID: "not-a-uuid", Fingerprint: testFingerprint(0xAB)},
	} {
		if payload.Valid() {
			t.Fatalf("%s: Valid() = true", name)
		}
		if _, err := MarshalLayerRejectedPayload(payload); !errors.Is(err, ErrInvalidLayerRejectedPayload) {
			t.Fatalf("%s: MarshalLayerRejectedPayload = %v; want ErrInvalidLayerRejectedPayload", name, err)
		}
	}
	for _, raw := range []string{
		``,
		`{}`,
		`{"message_id":"` + string(testLayerMessageID) + `"}`,
		`{"message_id":"` + string(testLayerMessageID) + `","fingerprint":"` + strings.Repeat("0", 64) + `"}`,
		`{"message_id":"` + string(testLayerMessageID) + `","fingerprint":"abc"}`,
	} {
		if _, err := UnmarshalLayerRejectedPayload(raw); !errors.Is(err, ErrInvalidLayerRejectedPayload) {
			t.Fatalf("UnmarshalLayerRejectedPayload(%s) = %v; want ErrInvalidLayerRejectedPayload", raw, err)
		}
	}
}

// TestLayerOpenOutcomeIsExplicit: the zero value is no outcome at all, and
// Absent is a decoded fact, not a default — it has no wire form.
func TestLayerOpenOutcomeIsExplicit(t *testing.T) {
	var zero LayerOpenOutcome
	if zero.Valid() {
		t.Fatal("the zero outcome is valid")
	}
	for _, outcome := range []LayerOpenOutcome{LayerOpenAbsent, LayerOpenOuterOpened, LayerOpenNotLayered} {
		if !outcome.Valid() {
			t.Fatalf("%s: Valid() = false", outcome)
		}
	}
	for outcome, text := range map[LayerOpenOutcome]string{
		LayerOpenOuterOpened: "outer_opened",
		LayerOpenNotLayered:  "not_layered",
	} {
		raw, err := outcome.MarshalText()
		if err != nil || string(raw) != text {
			t.Fatalf("MarshalText(%s) = %q, %v; want %q", outcome, raw, err, text)
		}
		var back LayerOpenOutcome
		if err := back.UnmarshalText(raw); err != nil || back != outcome {
			t.Fatalf("UnmarshalText(%q) = %s, %v", raw, back, err)
		}
	}
	for _, outcome := range []LayerOpenOutcome{zero, LayerOpenAbsent, LayerOpenOutcome(9)} {
		if _, err := outcome.MarshalText(); !errors.Is(err, ErrInvalidLayerOpenOutcome) {
			t.Fatalf("MarshalText(%d) = %v, want ErrInvalidLayerOpenOutcome", uint8(outcome), err)
		}
	}
	for _, raw := range []string{"", "absent", "Outer_Opened", "1"} {
		var outcome LayerOpenOutcome
		if err := outcome.UnmarshalText([]byte(raw)); !errors.Is(err, ErrInvalidLayerOpenOutcome) {
			t.Fatalf("UnmarshalText(%q) = %v, want ErrInvalidLayerOpenOutcome", raw, err)
		}
	}
}

// TestDecryptFailedPayloadCarriesTheLayerOutcome: a new build always names
// the outcome; a notice without the field is an old build's and decodes to
// Absent; the zero value is never sent.
func TestDecryptFailedPayloadCarriesTheLayerOutcome(t *testing.T) {
	for _, outcome := range []LayerOpenOutcome{LayerOpenOuterOpened, LayerOpenNotLayered} {
		payload := DecryptFailedPayload{MessageID: testLayerMessageID, LayerOutcome: outcome}
		encoded, err := MarshalDecryptFailedPayload(payload)
		if err != nil {
			t.Fatalf("%s: %v", outcome, err)
		}
		var back DecryptFailedPayload
		if err := json.Unmarshal([]byte(encoded), &back); err != nil || back != payload {
			t.Fatalf("%s: round trip of %s = %+v, %v", outcome, encoded, back, err)
		}
	}

	var legacy DecryptFailedPayload
	if err := json.Unmarshal([]byte(`{"message_id":"`+string(testLayerMessageID)+`"}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy.LayerOutcome != LayerOpenAbsent || !legacy.Valid() {
		t.Fatalf("old build's notice decodes as %+v (valid=%v); want Absent", legacy, legacy.Valid())
	}

	for name, payload := range map[string]DecryptFailedPayload{
		"zero outcome":   {MessageID: testLayerMessageID},
		"absent outcome": {MessageID: testLayerMessageID, LayerOutcome: LayerOpenAbsent},
		"unknown":        {MessageID: testLayerMessageID, LayerOutcome: LayerOpenOutcome(9)},
		"no id":          {LayerOutcome: LayerOpenNotLayered},
	} {
		if _, err := MarshalDecryptFailedPayload(payload); err == nil {
			t.Fatalf("%s: a new build sent it", name)
		}
	}

	var unknown DecryptFailedPayload
	if err := json.Unmarshal([]byte(`{"message_id":"`+string(testLayerMessageID)+`","layer_open_outcome":"sideways"}`), &unknown); err == nil {
		t.Fatalf("an unknown outcome decoded as %+v", unknown)
	}
}

// TestOldBuildReadsTheNewDecryptFailedPayload pins the compatibility claim:
// a build that predates the field decodes the notice the way it always did
// — plain json.Unmarshal into a struct with only the id — and its validity
// check looks at nothing but the id.
func TestOldBuildReadsTheNewDecryptFailedPayload(t *testing.T) {
	type oldDecryptFailedPayload struct {
		MessageID MessageID `json:"message_id"`
	}
	encoded, err := MarshalDecryptFailedPayload(DecryptFailedPayload{MessageID: testLayerMessageID, LayerOutcome: LayerOpenOuterOpened})
	if err != nil {
		t.Fatal(err)
	}
	var old oldDecryptFailedPayload
	if err := json.Unmarshal([]byte(encoded), &old); err != nil || old.MessageID != testLayerMessageID || !old.MessageID.IsValid() {
		t.Fatalf("old build decodes %s as %+v, %v", encoded, old, err)
	}
}
