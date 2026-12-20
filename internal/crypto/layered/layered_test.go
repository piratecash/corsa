package layered

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// The identity is the production Opener; the package itself only knows the
// interface.
var _ Opener = (*identity.Identity)(nil)

const testNetwork = domain.NetworkID("corsa-layer-test")

func newIdentity(t *testing.T) *identity.Identity {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	return id
}

func identityFromSeed(t *testing.T, seed []byte) *identity.Identity {
	t.Helper()
	id, err := identity.FromPrivateKeyBase64(base64.StdEncoding.EncodeToString(ed25519.NewKeyFromSeed(seed)))
	if err != nil {
		t.Fatalf("restore identity: %v", err)
	}
	return id
}

func peerOf(t *testing.T, id *identity.Identity) domain.PeerIdentity {
	t.Helper()
	peer, err := domain.ParsePeerIdentity(id.Address)
	if err != nil {
		t.Fatalf("parse address: %v", err)
	}
	return peer
}

func testBinding(t *testing.T, from, to *identity.Identity, role domain.LayerRole) Binding {
	t.Helper()
	var ephemeral InnerEphemeral
	var nonce InnerNonce
	for i := range ephemeral {
		ephemeral[i] = byte(i + 1)
	}
	for i := range nonce {
		nonce[i] = byte(0xA0 + i)
	}
	return Binding{
		Tag:       ContextTagDM,
		Network:   testNetwork,
		Profile:   domain.LayerProfile1,
		From:      peerOf(t, from),
		To:        peerOf(t, to),
		Role:      role,
		Ephemeral: ephemeral,
		Nonce:     nonce,
	}
}

func recipientKey(t *testing.T, id *identity.Identity) domain.LayerPublicKey {
	t.Helper()
	key, err := id.LayerEncapsulationKey(testNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	return key
}

func TestSealOpenRoundTrip(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	inner := []byte("inner dm-v1 ciphertext with tag")
	for name, tc := range map[string]struct {
		role   domain.LayerRole
		opener *identity.Identity
	}{
		"recipient copy": {domain.LayerRoleRecipient, bob},
		"author copy":    {domain.LayerRoleAuthor, alice},
	} {
		t.Run(name, func(t *testing.T) {
			binding := testBinding(t, alice, bob, tc.role)
			data, err := Seal(binding, recipientKey(t, tc.opener), inner)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if !strings.HasPrefix(data, "lp1.") {
				t.Fatalf("sealed data %q lacks the profile prefix", data[:8])
			}
			got, err := Open(binding, data, tc.opener)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if !bytes.Equal(got, inner) {
				t.Fatalf("Open = %q, want %q", got, inner)
			}
		})
	}
}

// TestBlobOverhead pins the size budget of the outer layer: exactly
// kind(1) + gen(8) + enc(1088) + AEAD tag(16) = 1113 bytes on top of the
// inner ciphertext, before base64url and the four-byte prefix.
func TestBlobOverhead(t *testing.T) {
	if BlobOverhead != 1113 {
		t.Fatalf("BlobOverhead = %d, want 1113", BlobOverhead)
	}
	if overhead, err := blobOverhead(domain.LayerKindMLKEM768); err != nil || overhead != BlobOverhead {
		t.Fatalf("blobOverhead(mlkem768) = %d, %v; want the constant %d", overhead, err, BlobOverhead)
	}
	if _, err := blobOverhead(domain.LayerKindClassic); !errors.Is(err, domain.ErrInvalidLayerKind) {
		t.Fatalf("blobOverhead(classic) = %v, want ErrInvalidLayerKind", err)
	}
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	for _, size := range []int{0, 1, 17137, 40000} {
		inner := bytes.Repeat([]byte{0x5a}, size)
		data, err := Seal(binding, recipientKey(t, bob), inner)
		if err != nil {
			t.Fatalf("Seal(%d): %v", size, err)
		}
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(data, "lp1."))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(raw)-size != 1113 {
			t.Fatalf("blob adds %d bytes to a %d-byte inner ciphertext, want 1113", len(raw)-size, size)
		}
		if len(data) != len("lp1.")+base64.RawURLEncoding.EncodedLen(size+1113) {
			t.Fatalf("data length %d does not match the documented encoding", len(data))
		}
	}
}

// TestContextLayout checks H byte by byte against the field list of the
// specification, assembled here independently of buildContext.
func TestContextLayout(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleAuthor)
	kid := domain.LayerKeyIDOf([]byte("ek"))
	h, err := buildContext(binding, domain.LayerKindMLKEM768, 1, kid)
	if err != nil {
		t.Fatalf("buildContext: %v", err)
	}

	var want []byte
	want = append(want, "corsa-layer-data-v1"...)
	want = append(want, 0x00)
	want = binary.BigEndian.AppendUint16(want, uint16(len(testNetwork)))
	want = append(want, testNetwork...)
	want = append(want, 1, 1, 1) // profile 1, layer index 1, kind 1
	want = append(want, binding.From[:]...)
	want = append(want, binding.To[:]...)
	want = append(want, 2) // author
	want = binary.BigEndian.AppendUint64(want, 1)
	want = append(want, kid[:]...)
	want = append(want, binding.Ephemeral[:]...)
	want = append(want, binding.Nonce[:]...)
	if !bytes.Equal(h, want) {
		t.Fatalf("H =\n%x\nwant\n%x", h, want)
	}
	sum := sha256.Sum256(want)
	if !bytes.Equal(contextInfo(h), sum[:]) {
		t.Fatal("info is not SHA-256(H)")
	}
}

// goldenOpenVector is testdata/layer_open_golden.json. It was produced once
// and is never regenerated: the outer layer of every stored lp1. message is
// read with this H and this key derivation forever, so a toolchain or code
// change that breaks it must fail here.
type goldenOpenVector struct {
	Ed25519Seed string `json:"ed25519_seed"`
	Network     string `json:"network"`
	Tag         string `json:"tag"`
	Profile     uint8  `json:"profile"`
	From        string `json:"from"`
	To          string `json:"to"`
	Role        uint8  `json:"role"`
	Ephemeral   string `json:"ephemeral"`
	Nonce       string `json:"nonce"`
	Kind        uint8  `json:"kind"`
	Gen         uint64 `json:"gen"`
	KID         string `json:"kid"`
	ContextH    string `json:"context_h"`
	Info        string `json:"info"`
	Inner       string `json:"inner"`
	Enc         string `json:"enc"`
	Outer       string `json:"outer"`
	Data        string `json:"data"`
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	return b
}

func TestGoldenOpenVector(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "layer_open_golden.json"))
	if err != nil {
		t.Fatalf("read golden vector: %v", err)
	}
	var v goldenOpenVector
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode golden vector: %v", err)
	}
	from, err := domain.ParsePeerIdentity(v.From)
	if err != nil {
		t.Fatalf("from: %v", err)
	}
	to, err := domain.ParsePeerIdentity(v.To)
	if err != nil {
		t.Fatalf("to: %v", err)
	}
	binding := Binding{
		Tag:       ContextTag(v.Tag),
		Network:   domain.NetworkID(v.Network),
		Profile:   domain.LayerProfileID(v.Profile),
		From:      from,
		To:        to,
		Role:      domain.LayerRole(v.Role),
		Ephemeral: InnerEphemeral(mustHex(t, v.Ephemeral)),
		Nonce:     InnerNonce(mustHex(t, v.Nonce)),
	}
	opener := identityFromSeed(t, mustHex(t, v.Ed25519Seed))
	own, err := opener.LayerEncapsulationKey(binding.Network, domain.LayerKind(v.Kind), domain.LayerGeneration(v.Gen))
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	if own.KID.String() != v.KID {
		t.Fatalf("kid = %s, want %s", own.KID, v.KID)
	}

	h, err := buildContext(binding, domain.LayerKind(v.Kind), domain.LayerGeneration(v.Gen), own.KID)
	if err != nil {
		t.Fatalf("buildContext: %v", err)
	}
	if hex.EncodeToString(h) != v.ContextH {
		t.Fatalf("H = %x, want %s", h, v.ContextH)
	}
	if hex.EncodeToString(contextInfo(h)) != v.Info {
		t.Fatalf("info = %x, want %s", contextInfo(h), v.Info)
	}

	b, err := parseBlob(binding.Profile, v.Data)
	if err != nil {
		t.Fatalf("parseBlob: %v", err)
	}
	if b.kind != domain.LayerKind(v.Kind) || b.gen != domain.LayerGeneration(v.Gen) ||
		hex.EncodeToString(b.enc) != v.Enc || hex.EncodeToString(b.outer) != v.Outer {
		t.Fatal("the parsed blob does not match the stored enc/outer")
	}
	reencoded, err := b.encode(binding.Profile)
	if err != nil || reencoded != v.Data {
		t.Fatalf("re-encoding the blob does not give the stored data (err %v)", err)
	}

	inner, err := Open(binding, v.Data, opener)
	if err != nil {
		t.Fatalf("the golden ciphertext no longer opens: %v", err)
	}
	if hex.EncodeToString(inner) != v.Inner {
		t.Fatalf("inner = %x, want %s", inner, v.Inner)
	}
}

// TestOpenRefusesForeignContext: every authenticated field of H is bound, so
// a copy moved to another role, sender, recipient, inner nonce or ephemeral,
// network or subsystem does not open.
func TestOpenRefusesForeignContext(t *testing.T) {
	alice, bob, carol := newIdentity(t), newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	data, err := Seal(binding, recipientKey(t, bob), []byte("inner"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	mutations := map[string]func(*Binding){
		"role":      func(b *Binding) { b.Role = domain.LayerRoleAuthor },
		"from":      func(b *Binding) { b.From = peerOf(t, carol) },
		"to":        func(b *Binding) { b.To = peerOf(t, carol) },
		"swapped":   func(b *Binding) { b.From, b.To = b.To, b.From },
		"nonce":     func(b *Binding) { b.Nonce[0] ^= 1 },
		"ephemeral": func(b *Binding) { b.Ephemeral[31] ^= 1 },
		"network":   func(b *Binding) { b.Network = "corsa-layer-test-2" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			foreign := binding
			mutate(&foreign)
			got, err := Open(foreign, data, bob)
			if !errors.Is(err, ErrLayerOpenFailed) {
				t.Fatalf("Open = %v, want ErrLayerOpenFailed", err)
			}
			if got != nil {
				t.Fatal("a refused open returned plaintext")
			}
		})
	}
	if _, err := Open(binding, data, carol); !errors.Is(err, ErrLayerOpenFailed) {
		t.Fatalf("Open by a stranger = %v, want ErrLayerOpenFailed", err)
	}
}

func encodeRawBlob(kind byte, gen uint64, rest []byte) string {
	raw := append([]byte{kind}, binary.BigEndian.AppendUint64(nil, gen)...)
	raw = append(raw, rest...)
	return "lp1." + base64.RawURLEncoding.EncodeToString(raw)
}

func TestParseBlobRejects(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	data, err := Seal(binding, recipientKey(t, bob), []byte("inner"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	payload := strings.TrimPrefix(data, "lp1.")
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	body := raw[9:]
	minimal := make([]byte, 1088+16)

	alphabet := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	// A raw length of 3k+1 or 3k+2 leaves unused bits in the last character.
	trailing := encodeRawBlob(1, 1, append(bytes.Clone(minimal), 0))
	if (len(trailing)-4)%4 == 0 {
		t.Fatal("test blob length leaves no trailing bits")
	}
	last := strings.IndexByte(alphabet, trailing[len(trailing)-1])
	nonCanonical := trailing[:len(trailing)-1] + string(alphabet[last|0x01])

	padded := "lp1." + base64.URLEncoding.EncodeToString(raw)
	if !strings.Contains(padded, "=") {
		t.Fatal("padding case carries no '=': the blob length is a multiple of 3")
	}

	cases := map[string]struct {
		data string
		also error
	}{
		"empty":            {"", nil},
		"no prefix":        {payload, nil},
		"other profile":    {"lp2." + payload, nil},
		"upper prefix":     {"LP1." + payload, nil},
		"prefix only":      {"lp1.", nil},
		"padding":          {padded, nil},
		"std alphabet":     {"lp1." + base64.RawStdEncoding.EncodeToString(append([]byte{1}, bytes.Repeat([]byte{0xfb}, 1200)...)), nil},
		"line break":       {"lp1." + payload[:100] + "\n" + payload[100:], nil},
		"carriage return":  {"lp1." + payload[:100] + "\r\n" + payload[100:], nil},
		"trailing bits":    {nonCanonical, nil},
		"one byte short":   {encodeRawBlob(1, 1, minimal[:len(minimal)-1]), nil},
		"header only":      {encodeRawBlob(1, 1, nil), nil},
		"kind classic":     {encodeRawBlob(0, 1, body), nil},
		"kind unknown":     {encodeRawBlob(7, 1, body), domain.ErrInvalidLayerKind},
		"gen zero":         {encodeRawBlob(1, 0, body), domain.ErrInvalidLayerGeneration},
		"gen above max":    {encodeRawBlob(1, uint64(domain.MaxSupportedLayerGen)+1, body), domain.ErrUnsupportedLayerGeneration},
		"gen past 2^32":    {encodeRawBlob(1, 1<<32+1, body), domain.ErrInvalidLayerGeneration},
		"surrounding text": {" " + data, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parseBlob(domain.LayerProfile1, tc.data)
			if !errors.Is(err, ErrLayerBlobInvalid) {
				t.Fatalf("parseBlob = %v, want ErrLayerBlobInvalid", err)
			}
			if tc.also != nil && !errors.Is(err, tc.also) {
				t.Fatalf("parseBlob = %v, want it to also match %v", err, tc.also)
			}
			if _, err := Open(binding, tc.data, bob); !errors.Is(err, ErrLayerBlobInvalid) {
				t.Fatalf("Open = %v, want ErrLayerBlobInvalid", err)
			}
		})
	}

	// The minimal blob is structurally valid even though it cannot open.
	if _, err := parseBlob(domain.LayerProfile1, encodeRawBlob(1, 1, minimal)); err != nil {
		t.Fatalf("minimal blob refused: %v", err)
	}
	if _, err := parseBlob(domain.LayerProfileID(2), data); !errors.Is(err, ErrLayerBlobInvalid) {
		t.Fatalf("parseBlob(unknown profile) = %v", err)
	}
}

func TestOpenRefusesCorruption(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	data, err := Seal(binding, recipientKey(t, bob), []byte("inner"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(data, "lp1."))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	for name, offset := range map[string]int{
		"enc first byte":   9,
		"enc last byte":    9 + 1087,
		"outer first byte": 9 + 1088,
		"outer tag":        len(raw) - 1,
	} {
		t.Run(name, func(t *testing.T) {
			corrupt := bytes.Clone(raw)
			corrupt[offset] ^= 0x01
			_, err := Open(binding, "lp1."+base64.RawURLEncoding.EncodeToString(corrupt), bob)
			if !errors.Is(err, ErrLayerOpenFailed) {
				t.Fatalf("Open = %v, want ErrLayerOpenFailed", err)
			}
		})
	}
}

func TestSealRefusesInvalidKey(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	good := recipientKey(t, bob)
	shortEK := good.EK[:100]
	cases := map[string]struct {
		key  domain.LayerPublicKey
		also error
	}{
		"kid mismatch":  {domain.LayerPublicKey{Kind: good.Kind, Gen: good.Gen, EK: good.EK, KID: domain.LayerKeyIDOf([]byte("x"))}, domain.ErrInvalidLayerPublicKey},
		"classic kind":  {domain.LayerPublicKey{Kind: domain.LayerKindClassic, Gen: 1, EK: good.EK, KID: good.KID}, nil},
		"unknown kind":  {domain.LayerPublicKey{Kind: 9, Gen: 1, EK: good.EK, KID: good.KID}, domain.ErrInvalidLayerKind},
		"gen zero":      {domain.LayerPublicKey{Kind: good.Kind, Gen: 0, EK: good.EK, KID: good.KID}, domain.ErrInvalidLayerGeneration},
		"gen above max": {domain.LayerPublicKey{Kind: good.Kind, Gen: domain.MaxSupportedLayerGen + 1, EK: good.EK, KID: good.KID}, domain.ErrUnsupportedLayerGeneration},
		"short ek":      {domain.LayerPublicKey{Kind: good.Kind, Gen: 1, EK: shortEK, KID: domain.LayerKeyIDOf(shortEK)}, nil},
		"empty":         {domain.LayerPublicKey{}, nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			data, err := Seal(binding, tc.key, []byte("inner"))
			if !errors.Is(err, ErrLayerKeyInvalid) {
				t.Fatalf("Seal = %v, want ErrLayerKeyInvalid", err)
			}
			if tc.also != nil && !errors.Is(err, tc.also) {
				t.Fatalf("Seal = %v, want it to also match %v", err, tc.also)
			}
			if data != "" {
				t.Fatal("a refused seal returned data")
			}
		})
	}
}

func TestBindingValidation(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	key := recipientKey(t, bob)
	good := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	sealed, err := Seal(good, key, []byte("inner"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	cases := map[string]struct {
		mutate func(*Binding)
		also   error
	}{
		"empty tag":       {func(b *Binding) { b.Tag = "" }, nil},
		"unknown tag":     {func(b *Binding) { b.Tag = "corsa-layer-file-v1" }, nil},
		"empty network":   {func(b *Binding) { b.Network = "" }, domain.ErrInvalidNetworkID},
		"unknown profile": {func(b *Binding) { b.Profile = 2 }, domain.ErrInvalidLayerProfile},
		"zero profile":    {func(b *Binding) { b.Profile = 0 }, domain.ErrInvalidLayerProfile},
		"zero from":       {func(b *Binding) { b.From = domain.PeerIdentity{} }, nil},
		"zero to":         {func(b *Binding) { b.To = domain.PeerIdentity{} }, nil},
		"zero role":       {func(b *Binding) { b.Role = 0 }, domain.ErrInvalidLayerRole},
		"unknown role":    {func(b *Binding) { b.Role = 3 }, domain.ErrInvalidLayerRole},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b := good
			tc.mutate(&b)
			_, sealErr := Seal(b, key, []byte("inner"))
			_, openErr := Open(b, sealed, bob)
			for op, err := range map[string]error{"Seal": sealErr, "Open": openErr} {
				if !errors.Is(err, ErrLayerBindingInvalid) {
					t.Fatalf("%s = %v, want ErrLayerBindingInvalid", op, err)
				}
				if tc.also != nil && !errors.Is(err, tc.also) {
					t.Fatalf("%s = %v, want it to also match %v", op, err, tc.also)
				}
			}
		})
	}
}

// TestOpenSeparatesOpenerFailure: a failure of the opener itself — no key to
// derive from, no opener at all — says nothing about the blob, so it must
// never read as a blob that did not open, which a reader treats as the
// author's fault.
func TestOpenSeparatesOpenerFailure(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	binding := testBinding(t, alice, bob, domain.LayerRoleRecipient)
	data, err := Seal(binding, recipientKey(t, bob), []byte("inner"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	withoutSeed := *bob
	withoutSeed.PrivateKey = nil
	for name, opener := range map[string]Opener{
		"identity without a signing key": &withoutSeed,
		"no opener":                      nil,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Open(binding, data, opener)
			if !errors.Is(err, ErrLayerOpenerFailed) {
				t.Fatalf("Open = %v, want ErrLayerOpenerFailed", err)
			}
			if errors.Is(err, ErrLayerOpenFailed) || errors.Is(err, ErrLayerBlobInvalid) {
				t.Fatalf("Open = %v: a local failure classified as the blob's", err)
			}
		})
	}
	if _, err := Open(binding, data, alice); !errors.Is(err, ErrLayerOpenFailed) || errors.Is(err, ErrLayerOpenerFailed) {
		t.Fatalf("Open with a foreign key = %v, want ErrLayerOpenFailed only", err)
	}
}

func TestCheckGenerationUsesProfileHeader(t *testing.T) {
	header := make([]byte, blobHeaderSize)
	header[0] = byte(domain.LayerKindMLKEM768)
	binary.BigEndian.PutUint64(header[1:], 2)
	encoded := blobEncoding.EncodeToString(header)
	if err := CheckGeneration(domain.LayerProfile1, encoded, 2); err != nil {
		t.Fatal(err)
	}
	if err := CheckGeneration(domain.LayerProfile1, encoded, 1); !errors.Is(err, ErrLayerBlobInvalid) {
		t.Fatal("wrong generation accepted")
	}
	header[0] = byte(domain.LayerKindClassic)
	for _, raw := range []string{"", encoded[:len(encoded)-1], encoded[:2] + "\n" + encoded[2:], "#" + encoded[1:], blobEncoding.EncodeToString(header)} {
		if err := CheckGeneration(domain.LayerProfile1, raw, 2); !errors.Is(err, ErrLayerBlobInvalid) {
			t.Fatal("invalid header accepted")
		}
	}
}
