package domain

import (
	"encoding"
	"encoding/json"
	"errors"
	"testing"
)

// textCodec is one enumeration of the layered-delivery vocabulary seen
// through its encoder pair, so every one of them is held to the same rules:
// every value round-trips, unknown text is an error, and a value that is not
// one of them cannot be written.
type textCodec struct {
	name    string
	field   string
	invalid error
	values  map[string]func() encoding.TextMarshaler
	decode  func(text []byte) (any, error)
	unset   encoding.TextMarshaler
	inside  func(text string) ([]byte, error)
	outside func(data []byte) (string, error)
}

func deliveryVocabulary() []textCodec {
	return []textCodec{
		{
			name:    "DMProtectionPolicy",
			field:   "protection_policy",
			invalid: ErrInvalidDMProtectionPolicy,
			values: map[string]func() encoding.TextMarshaler{
				"prefer_layered":  func() encoding.TextMarshaler { return DMProtectionPreferLayered },
				"require_layered": func() encoding.TextMarshaler { return DMProtectionRequireLayered },
			},
			decode: func(text []byte) (any, error) {
				var p DMProtectionPolicy
				err := p.UnmarshalText(text)
				return p, err
			},
			unset: DMProtectionPolicy(0),
			inside: func(text string) ([]byte, error) {
				var p DMProtectionPolicy
				if err := p.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(pendingSnapshotForTest{Policy: p, Kinds: []LayerKind{LayerKindMLKEM768}})
			},
			outside: func(data []byte) (string, error) {
				var decoded pendingSnapshotForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Policy.MarshalText()
				return string(text), err
			},
		},
		{
			name:    "UndeliverableReason",
			field:   "undeliverable_reason",
			invalid: ErrInvalidUndeliverableReason,
			values: map[string]func() encoding.TextMarshaler{
				"layer_rejected":          func() encoding.TextMarshaler { return UndeliverableLayerRejected },
				"unreadable_by_recipient": func() encoding.TextMarshaler { return UndeliverableUnreadableByRecipient },
				"pending_open_failed":     func() encoding.TextMarshaler { return UndeliverablePendingOpenFailed },
				"no_signed_receipt":       func() encoding.TextMarshaler { return UndeliverableNoSignedReceipt },
				"recipient_refused_dm":    func() encoding.TextMarshaler { return UndeliverableRecipientRefusedDM },
				"file_missing":            func() encoding.TextMarshaler { return UndeliverableFileMissing },
			},
			decode: func(text []byte) (any, error) {
				var r UndeliverableReason
				err := r.UnmarshalText(text)
				return r, err
			},
			unset: UndeliverableReason(0),
			inside: func(text string) ([]byte, error) {
				var r UndeliverableReason
				if err := r.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(undeliverableRowForTest{Status: DeliveryStatusUndeliverable, Reason: r})
			},
			outside: func(data []byte) (string, error) {
				var decoded undeliverableRowForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Reason.MarshalText()
				return string(text), err
			},
		},
		{
			name:    "SendProtectionOutcome",
			field:   "protection",
			invalid: ErrInvalidSendProtectionOutcome,
			values: map[string]func() encoding.TextMarshaler{
				"queued":       func() encoding.TextMarshaler { return SendProtectionQueued },
				"awaiting_key": func() encoding.TextMarshaler { return SendProtectionAwaitingKey },
			},
			decode: func(text []byte) (any, error) {
				var o SendProtectionOutcome
				err := o.UnmarshalText(text)
				return o, err
			},
			unset: SendProtectionOutcome(0),
			inside: func(text string) ([]byte, error) {
				var o SendProtectionOutcome
				if err := o.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(sendResultForTest{Status: "pending", ID: "m-1", Protection: o})
			},
			outside: func(data []byte) (string, error) {
				var decoded sendResultForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Protection.MarshalText()
				return string(text), err
			},
		},
		{
			name:    "ClassicSendReason",
			field:   "classic_reason",
			invalid: ErrInvalidClassicSendReason,
			values: map[string]func() encoding.TextMarshaler{
				"recipient_has_no_layer": func() encoding.TextMarshaler { return ClassicRecipientHasNoLayer },
				"sent_by_user":           func() encoding.TextMarshaler { return ClassicSentByUser },
				"contact_marked_classic": func() encoding.TextMarshaler { return ClassicContactMarked },
			},
			decode: func(text []byte) (any, error) {
				var r ClassicSendReason
				err := r.UnmarshalText(text)
				return r, err
			},
			unset: ClassicSendReason(0),
			inside: func(text string) ([]byte, error) {
				var r ClassicSendReason
				if err := r.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(classicNoteForTest{Reason: r})
			},
			outside: func(data []byte) (string, error) {
				var decoded classicNoteForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Reason.MarshalText()
				return string(text), err
			},
		},
		{
			name:    "LayerWaitReason",
			field:   "wait_reason",
			invalid: ErrInvalidLayerWaitReason,
			values: map[string]func() encoding.TextMarshaler{
				"contact_downgraded":      func() encoding.TextMarshaler { return LayerWaitContactDowngraded },
				"awaiting_key":            func() encoding.TextMarshaler { return LayerWaitAwaitingKey },
				"key_channel_unavailable": func() encoding.TextMarshaler { return LayerWaitKeyChannelUnavailable },
				"layer_unknown":           func() encoding.TextMarshaler { return LayerWaitLayerUnknown },
				"policy_requires_layer":   func() encoding.TextMarshaler { return LayerWaitPolicyRequiresLayer },
				"behind_earlier_message":  func() encoding.TextMarshaler { return LayerWaitBehindEarlierMessage },
			},
			decode: func(text []byte) (any, error) {
				var r LayerWaitReason
				err := r.UnmarshalText(text)
				return r, err
			},
			unset: LayerWaitReason(0),
			inside: func(text string) ([]byte, error) {
				var r LayerWaitReason
				if err := r.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(waitReasonForTest{Reason: r})
			},
			outside: func(data []byte) (string, error) {
				var decoded waitReasonForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Reason.MarshalText()
				return string(text), err
			},
		},
		{
			name:    "DeliveryStatus",
			field:   "delivery_status",
			invalid: ErrInvalidDeliveryStatus,
			values: map[string]func() encoding.TextMarshaler{
				"sent":          func() encoding.TextMarshaler { return DeliveryStatusSent },
				"delivered":     func() encoding.TextMarshaler { return DeliveryStatusDelivered },
				"seen":          func() encoding.TextMarshaler { return DeliveryStatusSeen },
				"awaiting_key":  func() encoding.TextMarshaler { return DeliveryStatusAwaitingKey },
				"undeliverable": func() encoding.TextMarshaler { return DeliveryStatusUndeliverable },
			},
			decode: func(text []byte) (any, error) {
				var s DeliveryStatus
				err := s.UnmarshalText(text)
				return s, err
			},
			unset: DeliveryStatus(""),
			inside: func(text string) ([]byte, error) {
				var s DeliveryStatus
				if err := s.UnmarshalText([]byte(text)); err != nil {
					return nil, err
				}
				return json.Marshal(undeliverableRowForTest{Status: s, Reason: UndeliverableNoSignedReceipt})
			},
			outside: func(data []byte) (string, error) {
				var decoded undeliverableRowForTest
				if err := json.Unmarshal(data, &decoded); err != nil {
					return "", err
				}
				text, err := decoded.Status.MarshalText()
				return string(text), err
			},
		},
	}
}

// pendingSnapshotForTest has the shape of the decision snapshot a pending
// message keeps in its row: the policy and the required kinds at the moment
// it was composed.
type pendingSnapshotForTest struct {
	Policy DMProtectionPolicy `json:"protection_policy"`
	Kinds  []LayerKind        `json:"required_kinds"`
}

type classicNoteForTest struct {
	Reason ClassicSendReason `json:"classic_reason"`
}

type waitReasonForTest struct {
	Reason LayerWaitReason `json:"wait_reason"`
}

type undeliverableRowForTest struct {
	Status DeliveryStatus      `json:"delivery_status"`
	Reason UndeliverableReason `json:"undeliverable_reason"`
}

type sendResultForTest struct {
	Status     string                `json:"status"`
	ID         string                `json:"id"`
	Protection SendProtectionOutcome `json:"protection"`
}

func TestDeliveryVocabularyRoundTrips(t *testing.T) {
	for _, codec := range deliveryVocabulary() {
		for text, value := range codec.values {
			t.Run(codec.name+"/"+text, func(t *testing.T) {
				encoded, err := value().MarshalText()
				if err != nil || string(encoded) != text {
					t.Fatalf("MarshalText = %q, %v; want %q", encoded, err, text)
				}
				decoded, err := codec.decode(encoded)
				if err != nil {
					t.Fatalf("UnmarshalText(%q): %v", encoded, err)
				}
				if decoded != any(value()) {
					t.Fatalf("round trip = %v, want %v", decoded, value())
				}

				// The containing structure is what a reader really decodes:
				// one field that cannot be read back breaks the whole value.
				data, err := codec.inside(text)
				if err != nil {
					t.Fatalf("encode containing structure: %v", err)
				}
				back, err := codec.outside(data)
				if err != nil || back != text {
					t.Fatalf("containing structure round trip = %q, %v; want %q (%s)", back, err, text, data)
				}
			})
		}
	}
}

func TestDeliveryVocabularyRefusesWhatItDoesNotKnow(t *testing.T) {
	for _, codec := range deliveryVocabulary() {
		t.Run(codec.name, func(t *testing.T) {
			for _, text := range []string{"", "unknown", "SENT", "Prefer_Layered", " queued"} {
				if _, err := codec.decode([]byte(text)); !errors.Is(err, codec.invalid) {
					t.Fatalf("UnmarshalText(%q) = %v, want %v", text, err, codec.invalid)
				}
				if _, err := codec.outside([]byte(`{"` + codec.field + `":"` + text + `"}`)); !errors.Is(err, codec.invalid) {
					t.Fatalf("containing structure with %q = %v, want %v", text, err, codec.invalid)
				}
			}
			if _, err := codec.unset.MarshalText(); !errors.Is(err, codec.invalid) {
				t.Fatalf("MarshalText of the unset value = %v, want %v", err, codec.invalid)
			}
		})
	}
}

func TestParseDeliveryStatus(t *testing.T) {
	for _, status := range []DeliveryStatus{DeliveryStatusSent, DeliveryStatusDelivered, DeliveryStatusSeen, DeliveryStatusAwaitingKey, DeliveryStatusUndeliverable} {
		parsed, err := ParseDeliveryStatus(string(status))
		if err != nil || parsed != status || !parsed.Valid() {
			t.Fatalf("ParseDeliveryStatus(%q) = %q, %v", status, parsed, err)
		}
	}
	// queued is a view of a sent message, not a stored status.
	for _, text := range []string{"", "queued", "retrying", "invalid-status"} {
		if _, err := ParseDeliveryStatus(text); !errors.Is(err, ErrInvalidDeliveryStatus) {
			t.Fatalf("ParseDeliveryStatus(%q) = %v, want ErrInvalidDeliveryStatus", text, err)
		}
		if DeliveryStatus(text).Valid() {
			t.Fatalf("%q reports itself valid", text)
		}
	}
}

func TestDefaultDMProtectionPolicyIsPreferLayered(t *testing.T) {
	if DefaultDMProtectionPolicy != DMProtectionPreferLayered || !DefaultDMProtectionPolicy.Valid() {
		t.Fatalf("default policy = %v", DefaultDMProtectionPolicy)
	}
	if DMProtectionPolicy(0).Valid() || UndeliverableReason(0).Valid() || SendProtectionOutcome(0).Valid() {
		t.Fatal("a zero value reports itself as a decision")
	}
}
