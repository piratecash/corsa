package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/hpke"
	"crypto/mlkem"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

const testLayerNetwork = domain.NetworkID("corsa-layer-test")

// identityFromSeed builds the identity a restore from this seed would give.
func identityFromSeed(t *testing.T, seed []byte) *Identity {
	t.Helper()
	id, err := FromPrivateKeyBase64(base64.StdEncoding.EncodeToString(ed25519.NewKeyFromSeed(seed)))
	if err != nil {
		t.Fatalf("restore identity from seed: %v", err)
	}
	return id
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	return b
}

// layerKeygenVector is one entry of testdata/layer_keygen_golden.json. The
// file is the toolchain gate: it was generated once and is never
// regenerated, so a Go update that changes HKDF or ML-KEM key generation
// fails here instead of silently making the message history unreadable.
type layerKeygenVector struct {
	Name        string `json:"name"`
	Ed25519Seed string `json:"ed25519_seed"`
	Network     string `json:"network"`
	Kind        uint8  `json:"kind"`
	Gen         uint64 `json:"gen"`
	KeygenInfo  string `json:"keygen_info"`
	SeedGen     string `json:"seed_gen"`
	EK          string `json:"ek"`
	KID         string `json:"kid"`
}

func loadLayerKeygenVectors(t *testing.T) []layerKeygenVector {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "layer_keygen_golden.json"))
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var file struct {
		Vectors []layerKeygenVector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("decode golden vectors: %v", err)
	}
	if len(file.Vectors) == 0 {
		t.Fatal("golden vector file is empty")
	}
	return file.Vectors
}

func TestLayerKeygenGoldenVectors(t *testing.T) {
	for _, v := range loadLayerKeygenVectors(t) {
		t.Run(v.Name, func(t *testing.T) {
			id := identityFromSeed(t, mustHex(t, v.Ed25519Seed))
			network := domain.NetworkID(v.Network)
			kind := domain.LayerKind(v.Kind)
			gen := domain.LayerGeneration(v.Gen)

			kem, err := layerKEMFor(kind)
			if err != nil {
				t.Fatalf("layerKEMFor: %v", err)
			}
			info, err := layerKeygenInfo(network, kind, kem.id, gen)
			if err != nil {
				t.Fatalf("layerKeygenInfo: %v", err)
			}
			if got := hex.EncodeToString(info); got != v.KeygenInfo {
				t.Fatalf("keygen info = %s, want %s", got, v.KeygenInfo)
			}
			seedGen, _, err := id.layerSeed(network, kind, gen)
			if err != nil {
				t.Fatalf("layerSeed: %v", err)
			}
			if got := hex.EncodeToString(seedGen); got != v.SeedGen {
				t.Fatalf("seed_gen = %s, want %s", got, v.SeedGen)
			}
			key, err := id.LayerEncapsulationKey(network, kind, gen)
			if err != nil {
				t.Fatalf("LayerEncapsulationKey: %v", err)
			}
			if got := hex.EncodeToString(key.EK); got != v.EK {
				t.Fatalf("ek differs from the golden vector (%d bytes)", len(key.EK))
			}
			if key.KID.String() != v.KID {
				t.Fatalf("kid = %s, want %s", key.KID, v.KID)
			}
			if key.Kind != kind || key.Gen != gen {
				t.Fatalf("key names (%v, %d), want (%v, %d)", key.Kind, key.Gen, kind, gen)
			}
		})
	}
}

// TestLayerKeyIsTheFIPS203Key pins the three spellings of the same key the
// spec relies on: the HPKE private key built from the ML-KEM key, the HPKE
// key built straight from the seed, and the ML-KEM key itself must agree on
// the encapsulation key byte for byte.
func TestLayerKeyIsTheFIPS203Key(t *testing.T) {
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	seedGen, kem, err := id.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	if len(seedGen) != mlkem.SeedSize {
		t.Fatalf("seed_gen is %d bytes, want %d", len(seedGen), mlkem.SeedSize)
	}
	if kem.id != hpke.MLKEM768().ID() || kem.id != 0x0041 {
		t.Fatalf("kem id = %#x, hpke MLKEM768 = %#x, want 0x0041", kem.id, hpke.MLKEM768().ID())
	}
	dk, err := mlkem.NewDecapsulationKey768(seedGen)
	if err != nil {
		t.Fatalf("mlkem key: %v", err)
	}
	sk, err := hpke.NewMLKEMPrivateKey(dk)
	if err != nil {
		t.Fatalf("hpke key: %v", err)
	}
	direct, err := hpke.MLKEM768().NewPrivateKey(seedGen)
	if err != nil {
		t.Fatalf("hpke key from seed: %v", err)
	}
	key, err := id.LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	ek := dk.EncapsulationKey().Bytes()
	if len(ek) != mlkem.EncapsulationKeySize768 {
		t.Fatalf("ek is %d bytes, want %d", len(ek), mlkem.EncapsulationKeySize768)
	}
	for name, got := range map[string][]byte{
		"hpke.NewMLKEMPrivateKey":     sk.PublicKey().Bytes(),
		"hpke.MLKEM768.NewPrivateKey": direct.PublicKey().Bytes(),
		"LayerEncapsulationKey":       key.EK,
	} {
		if !bytes.Equal(got, ek) {
			t.Fatalf("%s gives a different encapsulation key", name)
		}
	}
	if key.KID != domain.LayerKeyIDOf(ek) {
		t.Fatal("kid is not SHA-256 of the encapsulation key")
	}
}

func TestLayerKeyIsDeterministic(t *testing.T) {
	seed := bytes.Repeat([]byte{7}, ed25519.SeedSize)
	first, err := identityFromSeed(t, seed).LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := identityFromSeed(t, seed).LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if !bytes.Equal(first.EK, second.EK) || first.KID != second.KID {
		t.Fatal("two copies of one identity derive different layer keys")
	}
}

// TestLayerKeyDomainSeparation: every input of the derivation context moves
// the key. Generations above the build's limit cannot be derived through the
// public API, so the separation of generations is checked one level down, on
// the HKDF the API uses.
func TestLayerKeyDomainSeparation(t *testing.T) {
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	other, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	base, _, err := id.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	otherNetwork, _, err := id.layerSeed("corsa-layer-test-2", domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	otherIdentity, _, err := other.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}

	ed25519Seed := id.PrivateKey.Seed()
	seedFor := func(kind domain.LayerKind, kemID uint16, gen domain.LayerGeneration) []byte {
		info, err := layerKeygenInfo(testLayerNetwork, kind, kemID, gen)
		if err != nil {
			t.Fatalf("layerKeygenInfo: %v", err)
		}
		out, err := deriveLayerSeed(ed25519Seed, info)
		if err != nil {
			t.Fatalf("deriveLayerSeed: %v", err)
		}
		return out
	}
	if !bytes.Equal(seedFor(domain.LayerKindMLKEM768, 0x0041, 1), base) {
		t.Fatal("the HKDF one level down is not the one layerSeed uses")
	}

	variants := map[string][]byte{
		"network":  otherNetwork,
		"identity": otherIdentity,
		"gen":      seedFor(domain.LayerKindMLKEM768, 0x0041, 2),
		"kind":     seedFor(domain.LayerKindClassic, 0x0041, 1),
		"kem id":   seedFor(domain.LayerKindMLKEM768, 0x0042, 1),
	}
	for name, seed := range variants {
		if bytes.Equal(seed, base) {
			t.Fatalf("changing the %s does not change the layer key", name)
		}
	}

	box := id.BoxPrivateKey.Bytes()
	if bytes.Contains(base, box) || bytes.Contains(box, base[:32]) || bytes.Contains(box, base[32:]) {
		t.Fatal("the layer seed overlaps the X25519 box key")
	}
	if bytes.Contains(base, ed25519Seed) {
		t.Fatal("the layer seed contains the Ed25519 seed")
	}
}

// TestLayerRejectsBeforeDerivation: the identity here has no key at all. Every
// malformed request must be refused with its own typed error before the key
// is looked at, and a well-formed request must be refused with
// ErrLayerSigningKeyMissing rather than reach the derivation.
func TestLayerRejectsBeforeDerivation(t *testing.T) {
	keyless := &Identity{}
	cases := map[string]struct {
		network domain.NetworkID
		kind    domain.LayerKind
		gen     domain.LayerGeneration
		want    error
	}{
		"classic kind":   {testLayerNetwork, domain.LayerKindClassic, 1, ErrUnsupportedLayerKind},
		"unknown kind":   {testLayerNetwork, domain.LayerKind(9), 1, domain.ErrInvalidLayerKind},
		"gen zero":       {testLayerNetwork, domain.LayerKindMLKEM768, 0, domain.ErrInvalidLayerGeneration},
		"gen above max":  {testLayerNetwork, domain.LayerKindMLKEM768, domain.MaxSupportedLayerGen + 1, domain.ErrUnsupportedLayerGeneration},
		"gen past 2^32":  {testLayerNetwork, domain.LayerKindMLKEM768, 1<<32 + 1, domain.ErrInvalidLayerGeneration},
		"empty network":  {"", domain.LayerKindMLKEM768, 1, domain.ErrInvalidNetworkID},
		"network as bom": {"\ufeffcorsa", domain.LayerKindMLKEM768, 1, domain.ErrInvalidNetworkID},
		"no signing key": {testLayerNetwork, domain.LayerKindMLKEM768, 1, ErrLayerSigningKeyMissing},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := keyless.LayerEncapsulationKey(tc.network, tc.kind, tc.gen); !errors.Is(err, tc.want) {
				t.Fatalf("LayerEncapsulationKey = %v, want %v", err, tc.want)
			}
			enc := make([]byte, mlkem.CiphertextSize768)
			if _, err := keyless.OpenLayer(tc.network, tc.kind, tc.gen, enc, []byte("info"), make([]byte, 32)); !errors.Is(err, tc.want) {
				t.Fatalf("OpenLayer = %v, want %v", err, tc.want)
			}
		})
	}
}

// sealForTest seals with the exact suite the outer layer uses, so the test
// exercises OpenLayer against an independent sender.
func sealForTest(t *testing.T, ek, info, plaintext []byte) (enc, ciphertext []byte) {
	t.Helper()
	pk, err := hpke.MLKEM768().NewPublicKey(ek)
	if err != nil {
		t.Fatalf("public key: %v", err)
	}
	enc, sender, err := hpke.NewSender(pk, hpke.HKDFSHA256(), hpke.AES256GCM(), info)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	ciphertext, err = sender.Seal(nil, plaintext)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	return enc, ciphertext
}

func TestOpenLayer(t *testing.T) {
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	key, err := id.LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	info := []byte("context hash")
	plaintext := []byte("inner ciphertext")
	enc, ciphertext := sealForTest(t, key.EK, info, plaintext)

	got, err := id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, ciphertext)
	if err != nil {
		t.Fatalf("OpenLayer: %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("OpenLayer = %q, want %q", got, plaintext)
	}

	stranger, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	flip := func(b []byte, i int) []byte {
		out := bytes.Clone(b)
		out[i] ^= 0x01
		return out
	}
	failures := map[string]func() ([]byte, error){
		"other info": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, []byte("other"), ciphertext)
		},
		"empty info": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, nil, ciphertext)
		},
		"other network": func() ([]byte, error) {
			return id.OpenLayer("corsa-layer-test-2", domain.LayerKindMLKEM768, 1, enc, info, ciphertext)
		},
		"other identity": func() ([]byte, error) {
			return stranger.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, ciphertext)
		},
		"corrupt enc": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, flip(enc, 0), info, ciphertext)
		},
		"short enc": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc[:len(enc)-1], info, ciphertext)
		},
		"corrupt ciphertext": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, flip(ciphertext, 0))
		},
		"corrupt tag": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, flip(ciphertext, len(ciphertext)-1))
		},
		"truncated ciphertext": func() ([]byte, error) {
			return id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, ciphertext[:len(ciphertext)-1])
		},
	}
	for name, open := range failures {
		t.Run(name, func(t *testing.T) {
			got, err := open()
			if !errors.Is(err, ErrLayerOpen) {
				t.Fatalf("OpenLayer = %v, want ErrLayerOpen", err)
			}
			if got != nil {
				t.Fatalf("a failed open returned %d bytes", len(got))
			}
		})
	}
}

// publishedVector is the kem_id 0x0041 entry of Go's crypto/hpke testdata
// (draft-ietf-hpke-pq vectors), copied into testdata with its licence so the
// test does not depend on GOROOT being present.
type publishedVector struct {
	Mode         uint16 `json:"mode"`
	KEM          uint16 `json:"kem_id"`
	KDF          uint16 `json:"kdf_id"`
	AEAD         uint16 `json:"aead_id"`
	Info         string `json:"info"`
	IkmR         string `json:"ikmR"`
	SkRm         string `json:"skRm"`
	PkRm         string `json:"pkRm"`
	Enc          string `json:"enc"`
	SharedSecret string `json:"shared_secret"`
	Encryptions  []struct {
		Aad string `json:"aad"`
		Ct  string `json:"ct"`
		Pt  string `json:"pt"`
	} `json:"encryptions"`
	Exports []struct {
		Context string `json:"exporter_context"`
		L       int    `json:"L"`
		Value   string `json:"exported_value"`
	} `json:"exports"`
}

// TestPublishedMLKEM768Vectors runs the published ML-KEM-768 HPKE vectors
// through the same key constructor the layer uses. The published suite pairs
// the KEM with AES-128-GCM, so it checks the KEM, the decapsulation and the
// HKDF-SHA256 key schedule; the AES-256-GCM pairing is covered by the golden
// vectors.
func TestPublishedMLKEM768Vectors(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "hpke-pq-mlkem768.json"))
	if err != nil {
		t.Fatalf("read published vectors: %v", err)
	}
	var file struct {
		Vectors []publishedVector `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("decode published vectors: %v", err)
	}
	if len(file.Vectors) == 0 {
		t.Fatal("no published vectors")
	}
	kem, err := layerKEMFor(domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatalf("layerKEMFor: %v", err)
	}
	for i, v := range file.Vectors {
		t.Run(fmt.Sprintf("vector-%d", i), func(t *testing.T) {
			if v.KEM != kem.id || v.Mode != 0 || v.KDF != hpke.HKDFSHA256().ID() {
				t.Fatalf("vector suite (mode %d, kem %#x, kdf %#x) is not the layer's", v.Mode, v.KEM, v.KDF)
			}
			skR := mustHex(t, v.SkRm)
			sk, err := kem.newPrivateKey(skR)
			if err != nil {
				t.Fatalf("private key: %v", err)
			}
			if !bytes.Equal(sk.PublicKey().Bytes(), mustHex(t, v.PkRm)) {
				t.Fatal("pkRm differs")
			}
			derived, err := hpke.MLKEM768().DeriveKeyPair(mustHex(t, v.IkmR))
			if err != nil {
				t.Fatalf("DeriveKeyPair: %v", err)
			}
			derivedSeed, err := derived.Bytes()
			if err != nil || !bytes.Equal(derivedSeed, skR) {
				t.Fatalf("DeriveKeyPair(ikmR) does not give skRm (err %v)", err)
			}
			dk, err := mlkem.NewDecapsulationKey768(skR)
			if err != nil {
				t.Fatalf("mlkem key: %v", err)
			}
			shared, err := dk.Decapsulate(mustHex(t, v.Enc))
			if err != nil || !bytes.Equal(shared, mustHex(t, v.SharedSecret)) {
				t.Fatalf("shared secret differs (err %v)", err)
			}
			aead, err := hpke.NewAEAD(v.AEAD)
			if err != nil {
				t.Fatalf("aead: %v", err)
			}
			recipient, err := hpke.NewRecipient(mustHex(t, v.Enc), sk, hpke.HKDFSHA256(), aead, mustHex(t, v.Info))
			if err != nil {
				t.Fatalf("recipient: %v", err)
			}
			for j, e := range v.Encryptions {
				pt, err := recipient.Open(mustHex(t, e.Aad), mustHex(t, e.Ct))
				if err != nil || !bytes.Equal(pt, mustHex(t, e.Pt)) {
					t.Fatalf("encryption %d does not open (err %v)", j, err)
				}
			}
			for j, e := range v.Exports {
				got, err := recipient.Export(string(mustHex(t, e.Context)), e.L)
				if err != nil || !bytes.Equal(got, mustHex(t, e.Value)) {
					t.Fatalf("export %d differs (err %v)", j, err)
				}
			}
		})
	}
}

// layerSecrets is every blob the layer derivation must keep inside the
// package: the identity's own keys, the HKDF PRK, seed_gen, the ML-KEM
// decapsulation key (whose Bytes() is seed_gen again — listed under its own
// name so a change in that equality cannot quietly shrink the scan), and the
// shared secret of the given encapsulation.
func layerSecrets(t *testing.T, id *Identity, enc []byte) map[string]string {
	t.Helper()
	out := identitySecrets(t, id)
	seedGen, _, err := id.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	prk, err := hkdf.Extract(sha256.New, id.PrivateKey.Seed(), []byte(layerKeygenSalt))
	if err != nil {
		t.Fatalf("hkdf extract: %v", err)
	}
	dk, err := mlkem.NewDecapsulationKey768(seedGen)
	if err != nil {
		t.Fatalf("mlkem key: %v", err)
	}
	shared, err := dk.Decapsulate(enc)
	if err != nil {
		t.Fatalf("decapsulate: %v", err)
	}
	for name, blob := range map[string][]byte{
		"hkdf-prk":      prk,
		"layer-seed":    seedGen,
		"layer-seed-d":  seedGen[:32],
		"layer-seed-z":  seedGen[32:],
		"mlkem-dk":      dk.Bytes(),
		"shared-secret": shared,
	} {
		for encoding, value := range secretEncodings(name, blob) {
			out[encoding] = value
		}
	}
	return out
}

// TestLayerSecretsNeverLeave renders everything the layer API hands out —
// the public key in JSON and under every fmt verb, opened plaintext, and the
// errors of every failure path — and scans it for the layer secrets in every
// encoding.
func TestLayerSecretsNeverLeave(t *testing.T) {
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	key, err := id.LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	info := []byte("context hash")
	enc, ciphertext := sealForTest(t, key.EK, info, []byte("inner"))
	secrets := layerSecrets(t, id, enc)

	// The scanner must fire on a rendering that does contain a secret, or a
	// clean result below proves nothing.
	seedGen, _, err := id.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	if !containsAnySecret(fmt.Sprintf("%d", seedGen), secrets) {
		t.Fatal("the leak scanner does not see seed_gen in decimal: the scanner is inert")
	}

	artifacts := map[string]string{}
	payload, err := json.Marshal(key)
	if err != nil {
		t.Fatalf("json.Marshal(LayerPublicKey): %v", err)
	}
	artifacts["json LayerPublicKey"] = string(payload)
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%d", "%x", "%q"} {
		artifacts["fmt "+verb+" LayerPublicKey"] = fmt.Sprintf(verb, key)
		artifacts["fmt "+verb+" *LayerPublicKey"] = fmt.Sprintf(verb, &key)
	}

	opened, err := id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, info, ciphertext)
	if err != nil {
		t.Fatalf("OpenLayer: %v", err)
	}
	artifacts["opened plaintext"] = string(opened)

	failures := map[string]error{}
	_, failures["wrong info"] = id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc, []byte("x"), ciphertext)
	_, failures["short enc"] = id.OpenLayer(testLayerNetwork, domain.LayerKindMLKEM768, 1, enc[:10], info, ciphertext)
	_, failures["classic kind"] = id.OpenLayer(testLayerNetwork, domain.LayerKindClassic, 1, enc, info, ciphertext)
	_, failures["gen above max"] = id.LayerEncapsulationKey(testLayerNetwork, domain.LayerKindMLKEM768, domain.MaxSupportedLayerGen+1)
	_, failures["bad network"] = id.LayerEncapsulationKey("", domain.LayerKindMLKEM768, 1)
	for name, failure := range failures {
		if failure == nil {
			t.Fatalf("%s did not fail", name)
		}
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%d", "%x", "%q"} {
			artifacts["error "+name+" "+verb] = fmt.Sprintf(verb, failure)
		}
	}

	for what, rendered := range artifacts {
		assertNoSecret(t, what, rendered, secrets)
	}
}

// TestScannerRecomputesTheLayerKeygen: leak tests outside this package
// look for the layer key derivation's PRK and seed_gen recomputed by
// secretscan from the documented formula. They are the secrets this
// package really derives through, or every such scan looks for the wrong
// bytes and passes for nothing.
func TestScannerRecomputesTheLayerKeygen(t *testing.T) {
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	prk, err := hkdf.Extract(sha256.New, id.PrivateKey.Seed(), []byte(layerKeygenSalt))
	if err != nil {
		t.Fatalf("hkdf extract: %v", err)
	}
	seedGen, _, err := id.layerSeed(testLayerNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("layerSeed: %v", err)
	}
	info, err := layerKeygenInfo(testLayerNetwork, domain.LayerKindMLKEM768, 0x0041, 1)
	if err != nil {
		t.Fatalf("layerKeygenInfo: %v", err)
	}
	expanded, err := hkdf.Expand(sha256.New, prk, string(info), mlkem.SeedSize)
	if err != nil || !bytes.Equal(expanded, seedGen) {
		t.Fatalf("seed_gen is not expanded from the extracted PRK (%v)", err)
	}
	secrets := secretscan.Secrets{}
	scanned, err := secrets.AddLayerKeygen("id", id.PrivateKey.Seed(), string(testLayerNetwork), 1)
	if err != nil {
		t.Fatalf("secretscan: %v", err)
	}
	if !bytes.Equal(scanned, seedGen) {
		t.Fatal("secretscan recomputes a different seed_gen")
	}
	if label, found := secrets.Find(string(prk)); !found || label != "id/keygen-prk/raw" {
		t.Fatalf("secretscan does not hold this package's PRK (found %q)", label)
	}
}

func containsAnySecret(rendered string, secrets map[string]string) bool {
	for _, value := range secrets {
		if bytes.Contains([]byte(rendered), []byte(value)) {
			return true
		}
	}
	return false
}
