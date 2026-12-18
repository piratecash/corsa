package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestLayerKindValid(t *testing.T) {
	cases := map[string]struct {
		kind LayerKind
		want bool
	}{
		"classic":  {LayerKindClassic, true},
		"mlkem768": {LayerKindMLKEM768, true},
		"unknown":  {LayerKind(2), false},
		"max":      {LayerKind(255), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := tc.kind.Valid(); got != tc.want {
				t.Fatalf("Valid() = %v, want %v", got, tc.want)
			}
			_, err := ParseLayerKind(uint8(tc.kind))
			if tc.want && err != nil {
				t.Fatalf("ParseLayerKind(%d) = %v, want nil", tc.kind, err)
			}
			if !tc.want && !errors.Is(err, ErrInvalidLayerKind) {
				t.Fatalf("ParseLayerKind(%d) = %v, want ErrInvalidLayerKind", tc.kind, err)
			}
		})
	}
}

// TestLayerKindWireValues pins the numeric registry: the kind byte is inside
// every layered ciphertext and key derivation, so renumbering would make the
// whole history unreadable.
func TestLayerKindWireValues(t *testing.T) {
	if LayerKindClassic != 0 || LayerKindMLKEM768 != 1 {
		t.Fatalf("layer kinds renumbered: classic=%d mlkem768=%d", LayerKindClassic, LayerKindMLKEM768)
	}
}

func TestLayerGenerationBounds(t *testing.T) {
	cases := map[string]struct {
		gen       LayerGeneration
		valid     bool
		supported error
	}{
		"zero":            {0, false, ErrInvalidLayerGeneration},
		"first":           {1, true, nil},
		"above supported": {MaxSupportedLayerGen + 1, true, ErrUnsupportedLayerGeneration},
		"last":            {1 << 32, true, ErrUnsupportedLayerGeneration},
		"past last":       {1<<32 + 1, false, ErrInvalidLayerGeneration},
		"max uint64":      {LayerGeneration(^uint64(0)), false, ErrInvalidLayerGeneration},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := tc.gen.Valid(); got != tc.valid {
				t.Fatalf("Valid() = %v, want %v", got, tc.valid)
			}
			err := tc.gen.RequireSupported()
			if tc.supported == nil && err != nil {
				t.Fatalf("RequireSupported() = %v, want nil", err)
			}
			if tc.supported != nil && !errors.Is(err, tc.supported) {
				t.Fatalf("RequireSupported() = %v, want %v", err, tc.supported)
			}
		})
	}
}

// TestMaxSupportedLayerGenIncludesMainnet pins the first build's acceptance boundary.
// Raising it is a protocol decision with its own key-derivation review, not a
// constant bump.
func TestMaxSupportedLayerGenIncludesMainnet(t *testing.T) {
	if MaxSupportedLayerGen != MainnetLayerGeneration {
		t.Fatalf("MaxSupportedLayerGen = %d, want 2", MaxSupportedLayerGen)
	}
}

func TestLayerKeyIDOf(t *testing.T) {
	ek := []byte("encapsulation key bytes")
	want := sha256.Sum256(ek)
	if got := LayerKeyIDOf(ek); got != LayerKeyID(want) {
		t.Fatalf("LayerKeyIDOf = %x, want %x", got, want)
	}
}

func TestLayerKeyIDTextRoundTrip(t *testing.T) {
	id := LayerKeyIDOf([]byte("ek"))
	text, err := id.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText: %v", err)
	}
	if string(text) != base64.RawURLEncoding.EncodeToString(id[:]) {
		t.Fatalf("MarshalText = %q, want unpadded base64url", text)
	}
	if len(text) != 43 {
		t.Fatalf("text length = %d, want 43", len(text))
	}
	if id.String() != string(text) {
		t.Fatalf("String() = %q, want %q", id.String(), text)
	}
	var back LayerKeyID
	if err := back.UnmarshalText(text); err != nil {
		t.Fatalf("UnmarshalText: %v", err)
	}
	if back != id {
		t.Fatalf("round trip = %x, want %x", back, id)
	}
	parsed, err := ParseLayerKeyID(string(text))
	if err != nil || parsed != id {
		t.Fatalf("ParseLayerKeyID = %x, %v", parsed, err)
	}
}

// TestLayerKeyIDStrictParse: one key id has exactly one textual form. The
// standard decoder silently skips line breaks and tolerates non-zero trailing
// bits, which would give one id several spellings.
func TestLayerKeyIDStrictParse(t *testing.T) {
	id := LayerKeyIDOf([]byte("ek"))
	canonical := base64.RawURLEncoding.EncodeToString(id[:])

	// Flip the low bits of the last character: same decoded bytes under a
	// lenient decoder, different text.
	alphabet := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, canonical[len(canonical)-1])
	nonCanonicalTail := canonical[:len(canonical)-1] + string(alphabet[last|0x03])
	if nonCanonicalTail == canonical {
		nonCanonicalTail = canonical[:len(canonical)-1] + string(alphabet[last&^0x03|0x01])
	}

	cases := map[string]string{
		"empty":              "",
		"padded":             base64.URLEncoding.EncodeToString(id[:]),
		"std alphabet":       base64.RawStdEncoding.EncodeToString(bytes.Repeat([]byte{0xfb}, 32)),
		"line break":         canonical[:20] + "\n" + canonical[20:],
		"carriage return":    canonical[:20] + "\r" + canonical[20:],
		"trailing bits":      nonCanonicalTail,
		"short":              base64.RawURLEncoding.EncodeToString(id[:31]),
		"long":               base64.RawURLEncoding.EncodeToString(append(id[:], 0)),
		"hex":                strings.Repeat("ab", 32),
		"zero id":            base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		"surrounding spaces": " " + canonical + " ",
	}
	for name, text := range cases {
		t.Run(name, func(t *testing.T) {
			var got LayerKeyID
			err := got.UnmarshalText([]byte(text))
			if !errors.Is(err, ErrInvalidLayerKeyID) {
				t.Fatalf("UnmarshalText(%q) = %v, want ErrInvalidLayerKeyID", text, err)
			}
			if !got.IsZero() {
				t.Fatalf("a refused parse still wrote %x", got)
			}
		})
	}
}

// TestLayerKeyIDZeroIsNotAnID: the zero value means "not derived", never a
// real key id, so it has no textual form to leak into a record.
func TestLayerKeyIDZeroIsNotAnID(t *testing.T) {
	var zero LayerKeyID
	if !zero.IsZero() {
		t.Fatal("zero LayerKeyID reports IsZero() = false")
	}
	if _, err := zero.MarshalText(); !errors.Is(err, ErrInvalidLayerKeyID) {
		t.Fatalf("MarshalText(zero) = %v, want ErrInvalidLayerKeyID", err)
	}
	if _, err := json.Marshal(struct {
		KID LayerKeyID `json:"kid"`
	}{}); !errors.Is(err, ErrInvalidLayerKeyID) {
		t.Fatalf("json.Marshal of a struct with a zero kid = %v, want ErrInvalidLayerKeyID", err)
	}
}

// TestLayerPublicKeyJSONRoundTrip drives the codec through the struct that
// carries it, not just the bare type: a custom encoder without a working
// decoder breaks every reader of the containing struct.
func TestLayerPublicKeyJSONRoundTrip(t *testing.T) {
	ek := bytes.Repeat([]byte{0x42}, 1184)
	key, err := NewLayerPublicKey(LayerKindMLKEM768, 1, ek)
	if err != nil {
		t.Fatalf("NewLayerPublicKey: %v", err)
	}
	payload, err := json.Marshal(key)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	wantKID := `"kid":"` + LayerKeyIDOf(ek).String() + `"`
	if !strings.Contains(string(payload), wantKID) || !strings.Contains(string(payload), `"kind":1`) || !strings.Contains(string(payload), `"gen":1`) {
		t.Fatalf("payload %s does not carry the documented field shape", payload)
	}
	var back LayerPublicKey
	if err := json.Unmarshal(payload, &back); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if back.Kind != key.Kind || back.Gen != key.Gen || back.KID != key.KID || !bytes.Equal(back.EK, key.EK) {
		t.Fatalf("round trip = %+v, want %+v", back, key)
	}
	if err := back.Validate(); err != nil {
		t.Fatalf("decoded key does not validate: %v", err)
	}

	// The decoder of the containing struct must refuse a malformed kid
	// rather than leave a zero value that looks like "absent".
	broken := strings.Replace(string(payload), wantKID, `"kid":"not-a-kid"`, 1)
	if err := json.Unmarshal([]byte(broken), &back); !errors.Is(err, ErrInvalidLayerKeyID) {
		t.Fatalf("json.Unmarshal of a malformed kid = %v, want ErrInvalidLayerKeyID", err)
	}
}

// TestLayerPublicKeyJSONShape pins the documented wire form: ek in standard
// padded base64 (encoding/json's []byte form), kid in unpadded base64url.
func TestLayerPublicKeyJSONShape(t *testing.T) {
	ek := []byte{0xfb, 0xff, 0x01}
	key, err := NewLayerPublicKey(LayerKindMLKEM768, 1, ek)
	if err != nil {
		t.Fatalf("NewLayerPublicKey: %v", err)
	}
	payload, err := json.Marshal(key)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	want := `{"kind":1,"gen":1,"ek":"` + base64.StdEncoding.EncodeToString(ek) + `","kid":"` + base64.RawURLEncoding.EncodeToString(key.KID[:]) + `"}`
	if string(payload) != want {
		t.Fatalf("payload = %s, want %s", payload, want)
	}
}

// TestLayerPublicKeyUnmarshalValidates: a decoded key is untrusted input, so
// decoding fails closed on every invariant Validate checks instead of handing
// the caller a key whose id does not name its bytes.
func TestLayerPublicKeyUnmarshalValidates(t *testing.T) {
	ek := []byte("encapsulation-key")
	other := []byte("another-key")
	good := `"ek":"` + base64.StdEncoding.EncodeToString(ek) + `","kid":"` + LayerKeyIDOf(ek).String() + `"`
	cases := map[string]struct {
		payload string
		want    error
	}{
		"kid of another key": {`{"kind":1,"gen":1,"ek":"` + base64.StdEncoding.EncodeToString(ek) + `","kid":"` + LayerKeyIDOf(other).String() + `"}`, ErrInvalidLayerPublicKey},
		"gen zero":           {`{"kind":1,"gen":0,` + good + `}`, ErrInvalidLayerGeneration},
		"gen missing":        {`{"kind":1,` + good + `}`, ErrInvalidLayerGeneration},
		"gen past 2^32":      {`{"kind":1,"gen":4294967297,` + good + `}`, ErrInvalidLayerGeneration},
		"kind unknown":       {`{"kind":7,"gen":1,` + good + `}`, ErrInvalidLayerKind},
		"ek missing":         {`{"kind":1,"gen":1,"kid":"` + LayerKeyIDOf(ek).String() + `"}`, ErrInvalidLayerPublicKey},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var key LayerPublicKey
			if err := json.Unmarshal([]byte(tc.payload), &key); !errors.Is(err, tc.want) {
				t.Fatalf("json.Unmarshal = %v, want %v", err, tc.want)
			}
		})
	}
	var key LayerPublicKey
	if err := json.Unmarshal([]byte(`{"kind":1,"gen":1,`+good+`}`), &key); err != nil {
		t.Fatalf("valid key refused: %v", err)
	}
	if !bytes.Equal(key.EK, ek) || key.KID != LayerKeyIDOf(ek) {
		t.Fatalf("decoded key = %+v", key)
	}
}

func TestNewLayerPublicKeyCopiesAndBindsKID(t *testing.T) {
	ek := []byte{1, 2, 3}
	key, err := NewLayerPublicKey(LayerKindMLKEM768, 1, ek)
	if err != nil {
		t.Fatalf("NewLayerPublicKey: %v", err)
	}
	ek[0] = 9
	if key.EK[0] != 1 {
		t.Fatal("NewLayerPublicKey aliases the caller's slice")
	}
	if key.KID != LayerKeyIDOf([]byte{1, 2, 3}) {
		t.Fatal("KID is not SHA-256 of the encapsulation key")
	}
}

func TestLayerPublicKeyValidate(t *testing.T) {
	good, err := NewLayerPublicKey(LayerKindMLKEM768, 1, []byte("ek"))
	if err != nil {
		t.Fatalf("NewLayerPublicKey: %v", err)
	}
	cases := map[string]struct {
		mutate func(*LayerPublicKey)
		want   error
	}{
		"bad kind":     {func(k *LayerPublicKey) { k.Kind = 7 }, ErrInvalidLayerKind},
		"zero gen":     {func(k *LayerPublicKey) { k.Gen = 0 }, ErrInvalidLayerGeneration},
		"empty ek":     {func(k *LayerPublicKey) { k.EK = nil }, ErrInvalidLayerPublicKey},
		"kid mismatch": {func(k *LayerPublicKey) { k.EK = []byte("other") }, ErrInvalidLayerPublicKey},
		"zero kid":     {func(k *LayerPublicKey) { k.KID = LayerKeyID{} }, ErrInvalidLayerPublicKey},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			k := good
			k.EK = bytes.Clone(good.EK)
			tc.mutate(&k)
			if err := k.Validate(); !errors.Is(err, tc.want) {
				t.Fatalf("Validate() = %v, want %v", err, tc.want)
			}
		})
	}
	if _, err := NewLayerPublicKey(LayerKind(9), 1, []byte("ek")); !errors.Is(err, ErrInvalidLayerKind) {
		t.Fatalf("NewLayerPublicKey(bad kind) = %v", err)
	}
	if _, err := NewLayerPublicKey(LayerKindMLKEM768, 0, []byte("ek")); !errors.Is(err, ErrInvalidLayerGeneration) {
		t.Fatalf("NewLayerPublicKey(gen 0) = %v", err)
	}
}

func TestLayerProfile1(t *testing.T) {
	if LayerProfile1 != 1 {
		t.Fatalf("LayerProfile1 = %d, want 1", LayerProfile1)
	}
	prefix, err := LayerProfile1.WirePrefix()
	if err != nil || prefix != "lp1." {
		t.Fatalf("WirePrefix = %q, %v; want lp1.", prefix, err)
	}
	layers, err := LayerProfile1.Layers()
	if err != nil {
		t.Fatalf("Layers: %v", err)
	}
	if len(layers) != 2 || layers[0] != LayerKindClassic || layers[1] != LayerKindMLKEM768 {
		t.Fatalf("Layers = %v, want [classic mlkem768]", layers)
	}
	layers[0] = LayerKindMLKEM768
	again, _ := LayerProfile1.Layers()
	if again[0] != LayerKindClassic {
		t.Fatal("Layers exposes the registry's backing array")
	}
	for kind, want := range map[LayerKind]uint8{LayerKindClassic: 0, LayerKindMLKEM768: 1} {
		index, err := LayerProfile1.LayerIndex(kind)
		if err != nil || index != want {
			t.Fatalf("LayerIndex(%v) = %d, %v; want %d", kind, index, err, want)
		}
	}
	if _, err := LayerProfile1.LayerIndex(LayerKind(5)); !errors.Is(err, ErrInvalidLayerKind) {
		t.Fatalf("LayerIndex(unknown kind) = %v, want ErrInvalidLayerKind", err)
	}
	outer, err := LayerProfile1.OuterKind()
	if err != nil || outer != LayerKindMLKEM768 {
		t.Fatalf("OuterKind = %v, %v; want mlkem768", outer, err)
	}
}

func TestLayerProfileUnknown(t *testing.T) {
	for _, p := range []LayerProfileID{0, 2, 255} {
		if p.Valid() {
			t.Fatalf("profile %d reports Valid", p)
		}
		if _, err := p.WirePrefix(); !errors.Is(err, ErrInvalidLayerProfile) {
			t.Fatalf("WirePrefix(%d) = %v", p, err)
		}
		if _, err := p.Layers(); !errors.Is(err, ErrInvalidLayerProfile) {
			t.Fatalf("Layers(%d) = %v", p, err)
		}
		if _, err := p.LayerIndex(LayerKindMLKEM768); !errors.Is(err, ErrInvalidLayerProfile) {
			t.Fatalf("LayerIndex(%d) = %v", p, err)
		}
		if _, err := p.OuterKind(); !errors.Is(err, ErrInvalidLayerProfile) {
			t.Fatalf("OuterKind(%d) = %v", p, err)
		}
	}
}

func TestLayerRole(t *testing.T) {
	if LayerRoleRecipient != 1 || LayerRoleAuthor != 2 {
		t.Fatalf("roles renumbered: recipient=%d author=%d", LayerRoleRecipient, LayerRoleAuthor)
	}
	for role, want := range map[LayerRole]bool{0: false, LayerRoleRecipient: true, LayerRoleAuthor: true, 3: false} {
		if role.Valid() != want {
			t.Fatalf("LayerRole(%d).Valid() = %v, want %v", role, role.Valid(), want)
		}
	}
}

func TestAppendLayerNetworkID(t *testing.T) {
	got, err := AppendLayerNetworkID([]byte{0xAA}, NetworkID("сеть"))
	if err != nil {
		t.Fatalf("AppendLayerNetworkID: %v", err)
	}
	// Length counts UTF-8 bytes, not runes: "сеть" is 8 bytes.
	want := append([]byte{0xAA, 0x00, 0x08}, []byte("сеть")...)
	if !bytes.Equal(got, want) {
		t.Fatalf("AppendLayerNetworkID = %x, want %x", got, want)
	}
	for name, network := range map[string]NetworkID{
		"empty":    "",
		"bom":      "\ufeffcorsa",
		"invalid":  NetworkID([]byte{0xff, 0xfe}),
		"too long": NetworkID(strings.Repeat("n", 1<<16)),
	} {
		if _, err := AppendLayerNetworkID(nil, network); !errors.Is(err, ErrInvalidNetworkID) {
			t.Fatalf("%s: AppendLayerNetworkID = %v, want ErrInvalidNetworkID", name, err)
		}
	}
	if _, err := AppendLayerNetworkID(nil, NetworkID(strings.Repeat("n", 1<<16-1))); err != nil {
		t.Fatalf("maximal network id refused: %v", err)
	}
}
