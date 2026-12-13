// Package secretscan finds key material in rendered artifacts for leak tests.
//
// A scanner that checks one encoding proves only that this encoding is
// absent. The decimal form matters most: %d is the one common verb that
// bypasses Stringer, so "[85 86 162 …]" is the rendering a leak survives in,
// and none of the text encodings would match it. %#v is the other reflective
// path: it renders a value secret as "{0x55, 0x56, 0xa2, 0x1}", without
// leading zeros, which no hex form matches either.
package secretscan

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/mlkem"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// Secrets maps "label/encoding" to the rendered secret.
type Secrets map[string]string

// Add renders secret in every encoding the scanner looks for. The decimal,
// Go-syntax and quoted forms drop their brackets, braces and quotes: a secret
// that is part of a longer value (a seed inside a private key) appears inside
// the longer value's delimiters, never with its own.
func (s Secrets) Add(label string, secret []byte) {
	s[label+"/raw"] = string(secret)
	s[label+"/base64-std"] = base64.StdEncoding.EncodeToString(secret)
	s[label+"/base64-rawstd"] = base64.RawStdEncoding.EncodeToString(secret)
	s[label+"/base64-url"] = base64.URLEncoding.EncodeToString(secret)
	s[label+"/base64-raw-url"] = base64.RawURLEncoding.EncodeToString(secret)
	s[label+"/hex"] = hex.EncodeToString(secret)
	s[label+"/hex-upper"] = strings.ToUpper(hex.EncodeToString(secret))
	s[label+"/decimal"] = strings.Trim(fmt.Sprintf("%d", secret), "[]")
	s[label+"/go-syntax"] = goSyntaxElements(secret)
	s[label+"/quoted"] = quotedBody(secret)
}

// goSyntaxElements is the %#v rendering of the bytes without the type name
// and braces: "0x55, 0x56, 0xa2, 0x1". A []byte and a [N]byte differ only in
// the type name.
func goSyntaxElements(secret []byte) string {
	rendered := fmt.Sprintf("%#v", secret)
	_, elements, _ := strings.Cut(rendered, "{")
	return strings.TrimSuffix(elements, "}")
}

// quotedBody is the %q rendering without its quotes.
func quotedBody(secret []byte) string {
	quoted := strconv.Quote(string(secret))
	return quoted[1 : len(quoted)-1]
}

// AddEd25519 adds the private key and its seed.
func (s Secrets) AddEd25519(label string, key ed25519.PrivateKey) {
	s.Add(label+"/ed25519-private", key)
	s.Add(label+"/ed25519-seed", key.Seed())
}

// Find returns the label of a secret rendering contained in rendered. A test
// uses it to prove the scanner is not inert before trusting its silence.
func (s Secrets) Find(rendered string) (string, bool) {
	for encoding, value := range s {
		if strings.Contains(rendered, value) {
			return encoding, true
		}
	}
	return "", false
}

// AssertAbsent fails when any rendering of any secret appears in rendered.
func (s Secrets) AssertAbsent(t *testing.T, what, rendered string) {
	t.Helper()
	if encoding, found := s.Find(rendered); found {
		t.Fatalf("%s leaked a secret (%s)", what, encoding)
	}
}

// Verbs are the format verbs every artifact is rendered under: Stringer
// (%v %+v %s %q %x %X), GoStringer (%#v) and the reflective %d.
var Verbs = []string{"%v", "%+v", "%#v", "%s", "%d", "%x", "%X", "%q"}

// AssertValueAbsent renders value under every verb and scans each rendering.
func (s Secrets) AssertValueAbsent(t *testing.T, what string, value any) {
	t.Helper()
	for _, verb := range Verbs {
		s.AssertAbsent(t, what+" under "+verb, fmt.Sprintf(verb, value))
	}
}

// MLKEM768LayerSeed recomputes seed_gen of a kind-1 layer key from the
// formula of docs/protocol/layered-encryption.md §3, independently of the
// identity package, so a leak test knows the derived secret without asking
// the code under test for it.
func MLKEM768LayerSeed(ed25519Seed []byte, network string, gen uint64) ([]byte, error) {
	const kemID = 0x0041
	info := append([]byte("corsa-layer-keygen-v1"), 0x00)
	info = binary.BigEndian.AppendUint16(info, uint16(len(network)))
	info = append(info, network...)
	info = append(info, 0x01)
	info = binary.BigEndian.AppendUint16(info, kemID)
	info = binary.BigEndian.AppendUint64(info, gen)
	return hkdf.Key(sha256.New, ed25519Seed, []byte("corsa-layer-keygen-salt-v1"), string(info), mlkem.SeedSize)
}

// LayerKeygenPRK recomputes the HKDF-Extract output of the layer key
// derivation (docs/protocol/layered-encryption.md §3). It depends only on the
// Ed25519 seed and is the root every generation's seed_gen is expanded from,
// so it is as secret as the seed itself.
func LayerKeygenPRK(ed25519Seed []byte) ([]byte, error) {
	return hkdf.Extract(sha256.New, ed25519Seed, []byte("corsa-layer-keygen-salt-v1"))
}

// AddLayerKeygen adds both secrets of one generation's layer key
// derivation — the HKDF PRK and seed_gen — and returns seed_gen, so a test
// can prove it is the key the code under test really uses.
func (s Secrets) AddLayerKeygen(label string, ed25519Seed []byte, network string, gen uint64) ([]byte, error) {
	prk, err := LayerKeygenPRK(ed25519Seed)
	if err != nil {
		return nil, err
	}
	seedGen, err := MLKEM768LayerSeed(ed25519Seed, network, gen)
	if err != nil {
		return nil, err
	}
	s.Add(label+"/keygen-prk", prk)
	s.Add(label+"/seed_gen", seedGen)
	return seedGen, nil
}

// HPKESchedule is the RFC 9180 base-mode key schedule of one sealed message
// under the outer layer's suite: ML-KEM-768, HKDF-SHA256, AES-256-GCM.
type HPKESchedule struct {
	Secret         []byte
	Key            []byte
	BaseNonce      []byte
	ExporterSecret []byte
}

// hpkeOuterSuiteID is "HPKE" ∥ kem_id ∥ kdf_id ∥ aead_id of the outer layer.
var hpkeOuterSuiteID = []byte{'H', 'P', 'K', 'E', 0x00, 0x41, 0x00, 0x01, 0x00, 0x02}

func hpkeLabeledExtract(salt []byte, label string, ikm []byte) ([]byte, error) {
	labeled := append(append(append([]byte("HPKE-v1"), hpkeOuterSuiteID...), label...), ikm...)
	return hkdf.Extract(sha256.New, labeled, salt)
}

func hpkeLabeledExpand(prk []byte, label string, info []byte, length int) ([]byte, error) {
	labeled := binary.BigEndian.AppendUint16(nil, uint16(length))
	labeled = append(append(append(append(labeled, "HPKE-v1"...), hpkeOuterSuiteID...), label...), info...)
	return hkdf.Expand(sha256.New, prk, string(labeled), length)
}

// HPKEBaseSchedule recomputes the key schedule from the KEM shared secret
// and the info the message was sealed with, independently of crypto/hpke,
// so a leak test knows the per-message secrets without asking the code
// under test for them.
func HPKEBaseSchedule(sharedSecret, info []byte) (HPKESchedule, error) {
	pskIDHash, err := hpkeLabeledExtract(nil, "psk_id_hash", nil)
	if err != nil {
		return HPKESchedule{}, err
	}
	infoHash, err := hpkeLabeledExtract(nil, "info_hash", info)
	if err != nil {
		return HPKESchedule{}, err
	}
	scheduleContext := append(append([]byte{0x00}, pskIDHash...), infoHash...)
	secret, err := hpkeLabeledExtract(sharedSecret, "secret", nil)
	if err != nil {
		return HPKESchedule{}, err
	}
	key, err := hpkeLabeledExpand(secret, "key", scheduleContext, 32)
	if err != nil {
		return HPKESchedule{}, err
	}
	nonce, err := hpkeLabeledExpand(secret, "base_nonce", scheduleContext, 12)
	if err != nil {
		return HPKESchedule{}, err
	}
	exporter, err := hpkeLabeledExpand(secret, "exp", scheduleContext, 32)
	if err != nil {
		return HPKESchedule{}, err
	}
	return HPKESchedule{Secret: secret, Key: key, BaseNonce: nonce, ExporterSecret: exporter}, nil
}

// OpenFirst opens the first message of the context (sequence 0, empty AAD),
// which proves the recomputed schedule is the one the message was sealed
// with.
func (h HPKESchedule) OpenFirst(ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(h.Key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return aead.Open(nil, h.BaseNonce, ciphertext, nil)
}

// AddHPKE adds the KEM shared secret and every secret of its key schedule.
func (s Secrets) AddHPKE(label string, sharedSecret []byte, schedule HPKESchedule) {
	s.Add(label+"/hpke-shared-secret", sharedSecret)
	s.Add(label+"/hpke-secret", schedule.Secret)
	s.Add(label+"/hpke-key", schedule.Key)
	s.Add(label+"/hpke-base-nonce", schedule.BaseNonce)
	s.Add(label+"/hpke-exporter-secret", schedule.ExporterSecret)
}

// PendingSealPRK recomputes the HKDF-Extract output of the pending-message
// key (docs/protocol/layered-encryption.md §20). It depends only on the
// Ed25519 seed, so it is as secret as the seed itself.
func PendingSealPRK(ed25519Seed []byte) ([]byte, error) {
	return hkdf.Extract(sha256.New, ed25519Seed, []byte("corsa-dm-pending-salt-v1"))
}

// PendingSealKey recomputes the AES-256-GCM key pending messages of one
// network and author are sealed under, from the documented formula and
// independently of the identity package. self is the author's 20 identity
// bytes.
func PendingSealKey(ed25519Seed []byte, network string, self []byte) ([]byte, error) {
	prk, err := PendingSealPRK(ed25519Seed)
	if err != nil {
		return nil, err
	}
	info := append([]byte("corsa-dm-pending-v1"), 0x00)
	info = binary.BigEndian.AppendUint16(info, uint16(len(network)))
	info = append(info, network...)
	info = append(info, self...)
	return hkdf.Expand(sha256.New, prk, string(info), 32)
}

// AddPendingSeal adds both secrets of the pending-message key derivation —
// the PRK and the key — and returns the key, so a test can prove it is the
// key the code under test really uses.
func (s Secrets) AddPendingSeal(label string, ed25519Seed []byte, network string, self []byte) ([]byte, error) {
	prk, err := PendingSealPRK(ed25519Seed)
	if err != nil {
		return nil, err
	}
	key, err := PendingSealKey(ed25519Seed, network, self)
	if err != nil {
		return nil, err
	}
	s.Add(label+"/pending-prk", prk)
	s.Add(label+"/pending-key", key)
	return key, nil
}
