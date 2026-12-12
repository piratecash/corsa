package protocol

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// identity_record_layer_keys_test.go pins how the layer_keys field of a
// record body is read: element by element, with a damaged element costing
// its own kind only, and a field that cannot be read at all costing every
// kind — never the record.

func testLayerKeyID(seed string) domain.LayerKeyID {
	return domain.LayerKeyIDOf([]byte(seed))
}

func layerKeyElement(kind any, gen any, kid any) map[string]any {
	element := map[string]any{}
	if kind != nil {
		element["kind"] = kind
	}
	if gen != nil {
		element["gen"] = gen
	}
	if kid != nil {
		element["kid"] = kid
	}
	return element
}

func verifiedLayerKeys(t *testing.T, field any) domain.RecordLayerKeys {
	t.Helper()
	owner := newTestRecordOwner(t)
	record := signedBodyWithFields(t, owner, map[string]any{"layer_keys": field})
	body, err := VerifyIdentityRecord(record, testRecordNetwork, ownerPeerIdentity(t, owner))
	if err != nil {
		t.Fatalf("a record with layer_keys %v was refused: %v", field, err)
	}
	return body.LayerKeys
}

func TestIdentityRecordWithoutLayerKeysReadsAsAbsent(t *testing.T) {
	owner := newTestRecordOwner(t)
	record := buildTestRecord(t, owner, defaultRecordSpec())
	body, err := VerifyIdentityRecord(record, testRecordNetwork, ownerPeerIdentity(t, owner))
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if got := body.LayerKeys.Presence(); got != domain.RecordLayerKeysAbsent {
		t.Fatalf("presence = %v, want absent", got)
	}
	if got := body.LayerKeys.ForKind(domain.LayerKindMLKEM768).State(); got != domain.LayerKindKeysNone {
		t.Fatalf("kind 1 = %v, want none", got)
	}
	if strings.Contains(string(record.Body), "layer_keys") {
		t.Fatal("this build published layer_keys; publication is not enabled yet")
	}
}

func TestIdentityRecordLayerKeysListed(t *testing.T) {
	kid := testLayerKeyID("ek-1")
	keys := verifiedLayerKeys(t, []any{layerKeyElement(1, 1, kid.String())})
	if keys.Presence() != domain.RecordLayerKeysDeclared {
		t.Fatalf("presence = %v, want declared", keys.Presence())
	}
	kind := keys.ForKind(domain.LayerKindMLKEM768)
	best, ok := kind.BestSupported()
	if kind.State() != domain.LayerKindKeysListed || !ok {
		t.Fatalf("kind 1 = %v (best %v), want listed", kind.State(), ok)
	}
	want := domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: 1, KID: kid}
	if best != want {
		t.Fatalf("best = %+v, want %+v", best, want)
	}
}

// TestIdentityRecordLayerKeysElementRules covers every per-element rule of
// docs/protocol/identity-lookup.md: what is skipped, what damages one kind
// and what damages the whole field. The record verifies in every case.
func TestIdentityRecordLayerKeysElementRules(t *testing.T) {
	kid := testLayerKeyID("ek-1").String()
	other := testLayerKeyID("ek-2").String()
	cases := map[string]struct {
		field    any
		presence domain.RecordLayerKeysPresence
		state    domain.LayerKindKeysState
	}{
		"empty list": {[]any{}, domain.RecordLayerKeysDeclared, domain.LayerKindKeysNone},
		"unknown kind skipped": {
			[]any{layerKeyElement(9, 1, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysNone,
		},
		"unknown kind beside a key": {
			[]any{layerKeyElement(9, "garbage", nil), layerKeyElement(1, 1, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysListed,
		},
		"classic kind skipped": {
			[]any{layerKeyElement(0, 1, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysNone,
		},
		"unknown element fields ignored": {
			[]any{map[string]any{"kind": 1, "gen": 1, "kid": kid, "future": []int{1}}},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysListed,
		},
		"zero gen": {
			[]any{layerKeyElement(1, 0, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"gen above the protocol range": {
			[]any{layerKeyElement(1, uint64(domain.LastLayerGeneration)+1, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"gen not an integer": {
			[]any{layerKeyElement(1, "1", kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"gen missing": {
			[]any{layerKeyElement(1, nil, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"kid missing": {
			[]any{layerKeyElement(1, 1, nil)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"kid padded": {
			[]any{layerKeyElement(1, 1, kid+"=")},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"kid of the wrong length": {
			[]any{layerKeyElement(1, 1, kid[:42])},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"duplicate generation": {
			[]any{layerKeyElement(1, 1, kid), layerKeyElement(1, 1, other)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"damaged element beside a good one": {
			[]any{layerKeyElement(1, 1, kid), layerKeyElement(1, 2, "not-a-kid")},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysUnknown,
		},
		"newer generation only": {
			[]any{layerKeyElement(1, uint64(domain.MaxSupportedLayerGen)+1, kid)},
			domain.RecordLayerKeysDeclared, domain.LayerKindKeysListed,
		},
		"field not a list":         {map[string]any{"kind": 1}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"field null":               {"null-marker", domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"element not an object":    {[]any{1}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"element without a kind":   {[]any{layerKeyElement(nil, 1, kid)}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"kind not an integer":      {[]any{layerKeyElement("1", 1, kid)}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"kind outside a byte":      {[]any{layerKeyElement(256, 1, kid)}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"kind negative":            {[]any{layerKeyElement(-1, 1, kid)}, domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
		"oversized field (bounds)": {oversizedLayerKeysField(kid), domain.RecordLayerKeysDamaged, domain.LayerKindKeysUnknown},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			field := tc.field
			if field == "null-marker" {
				field = rawJSON("null")
			}
			keys := verifiedLayerKeys(t, field)
			if got := keys.Presence(); got != tc.presence {
				t.Fatalf("presence = %v, want %v", got, tc.presence)
			}
			if got := keys.ForKind(domain.LayerKindMLKEM768).State(); got != tc.state {
				t.Fatalf("kind 1 = %v, want %v", got, tc.state)
			}
		})
	}
}

// oversizedLayerKeysField is a list of valid elements whose JSON exceeds the
// 512-byte field cap while the body stays inside its own cap.
func oversizedLayerKeysField(kid string) []any {
	var field []any
	for gen := 1; gen <= 8; gen++ {
		field = append(field, layerKeyElement(1, gen, kid))
	}
	return field
}

// rawJSON lets a test put a literal JSON token into a body.
type rawJSON string

func (r rawJSON) MarshalJSON() ([]byte, error) { return []byte(r), nil }

// TestIdentityRecordLayerKeysFieldCapIsExact: a field of exactly the cap is
// read, one byte more is damaged. The field is spliced into the body bytes
// verbatim, because json.Marshal would compact the padding away.
func TestIdentityRecordLayerKeysFieldCapIsExact(t *testing.T) {
	kid := testLayerKeyID("ek-1").String()
	element := `{"kind":1,"gen":1,"kid":"` + kid + `"}`
	pad := domain.MaxRecordLayerKeysFieldBytes - len(element) - 2
	atCap := "[" + element + strings.Repeat(" ", pad) + "]"
	if len(atCap) != domain.MaxRecordLayerKeysFieldBytes {
		t.Fatalf("fixture is %d bytes, want %d", len(atCap), domain.MaxRecordLayerKeysFieldBytes)
	}
	if got := splicedLayerKeys(t, atCap).ForKind(domain.LayerKindMLKEM768).State(); got != domain.LayerKindKeysListed {
		t.Fatalf("a field at the cap = %v, want listed", got)
	}
	overCap := "[" + element + strings.Repeat(" ", pad+1) + "]"
	if got := splicedLayerKeys(t, overCap).Presence(); got != domain.RecordLayerKeysDamaged {
		t.Fatalf("a field one byte over the cap = %v, want damaged", got)
	}
}

// splicedLayerKeys signs a body whose layer_keys value is exactly field.
func splicedLayerKeys(t *testing.T, field string) domain.RecordLayerKeys {
	t.Helper()
	owner := newTestRecordOwner(t)
	base := signedBodyWithFields(t, owner, map[string]any{"layer_keys": []any{}}).Body
	body := bytes.Replace(base, []byte(`"layer_keys":[]`), []byte(`"layer_keys":`+field), 1)
	if bytes.Equal(body, base) {
		t.Fatal("fixture did not splice the field")
	}
	parsed, err := VerifyIdentityRecord(signRawBody(owner, body), testRecordNetwork, ownerPeerIdentity(t, owner))
	if err != nil {
		t.Fatalf("verify spliced body: %v", err)
	}
	return parsed.LayerKeys
}

// TestIdentityRecordLayerKeysAreSigned: the field lives in the signed body
// bytes, so changing a kid after the owner signed breaks the signature —
// nobody but the owner can announce or alter a layer key.
func TestIdentityRecordLayerKeysAreSigned(t *testing.T) {
	owner := newTestRecordOwner(t)
	kid := testLayerKeyID("ek-1").String()
	forged := testLayerKeyID("attacker").String()
	record := signedBodyWithFields(t, owner, map[string]any{
		"layer_keys": []any{layerKeyElement(1, 1, kid)},
	})
	tampered := record
	tampered.Body = bytes.Replace(record.Body, []byte(kid), []byte(forged), 1)
	if bytes.Equal(tampered.Body, record.Body) {
		t.Fatal("fixture did not change the kid")
	}
	_, err := VerifyIdentityRecord(tampered, testRecordNetwork, ownerPeerIdentity(t, owner))
	if !errors.Is(err, ErrIdentityRecordSignature) {
		t.Fatalf("verify tampered layer_keys = %v, want ErrIdentityRecordSignature", err)
	}
}

// TestIdentityRecordLayerKeysDuplicateKeyRejectsTheRecord: the body-wide
// duplicate-key rule applies inside elements too — that is the record's
// rule, not the field's, and it is not softened to "damaged".
func TestIdentityRecordLayerKeysDuplicateKeyRejectsTheRecord(t *testing.T) {
	owner := newTestRecordOwner(t)
	kid := testLayerKeyID("ek-1").String()
	record := signedBodyWithFields(t, owner, map[string]any{
		"layer_keys": rawJSON(`[{"kind":1,"gen":1,"gen":2,"kid":"` + kid + `"}]`),
	})
	_, err := VerifyIdentityRecord(record, testRecordNetwork, ownerPeerIdentity(t, owner))
	if !errors.Is(err, ErrIdentityRecordMalformed) {
		t.Fatalf("verify = %v, want ErrIdentityRecordMalformed", err)
	}
}
