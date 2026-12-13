package identity

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

const testPendingNetwork = domain.NetworkID("corsa-pending-test")

func pendingDecision(t *testing.T, policy domain.DMProtectionPolicy, required ...domain.LayerKind) domain.PendingDMDecision {
	t.Helper()
	decision, err := domain.NewPendingDMDecision(policy, required...)
	if err != nil {
		t.Fatalf("NewPendingDMDecision: %v", err)
	}
	return decision
}

func pendingRecipient(t *testing.T) domain.PeerIdentity {
	t.Helper()
	peer, err := Generate()
	if err != nil {
		t.Fatalf("generate recipient: %v", err)
	}
	return domain.PeerIdentityFromWire(peer.Address)
}

func testPendingMessage(t *testing.T) PendingMessage {
	t.Helper()
	return PendingMessage{
		Network:   testPendingNetwork,
		Recipient: pendingRecipient(t),
		ID:        "6f1c2a7e-3b4d-4e5f-8a9b-0c1d2e3f4a5b",
		CreatedAt: time.Date(2026, 12, 13, 10, 20, 30, 0, time.UTC),
		Decision:  pendingDecision(t, domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768),
	}
}

func generateIdentity(t *testing.T) *Identity {
	t.Helper()
	id, err := Generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	return id
}

func TestPendingRoundTrip(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	plaintext := []byte(`{"body":"привет","reply_to":""}`)

	sealed, err := id.SealPending(msg, plaintext)
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	if !strings.HasPrefix(string(sealed), PendingSealPrefix) {
		t.Fatalf("sealed text %q lacks the format prefix", sealed)
	}
	if bytes.Contains([]byte(sealed), plaintext) {
		t.Fatal("the sealed text carries the plaintext")
	}
	opened, err := id.OpenPending(msg, sealed)
	if err != nil {
		t.Fatalf("OpenPending: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Fatalf("opened %q, sealed %q", opened, plaintext)
	}

	again, err := id.SealPending(msg, plaintext)
	if err != nil {
		t.Fatalf("SealPending again: %v", err)
	}
	if again == sealed {
		t.Fatal("two seals of one message are equal: the nonce is not fresh")
	}
}

// TestPendingRowWrittenWithoutTheIdentityDoesNotOpen: whoever can write the
// database but cannot read the identity file must not be able to plant a
// message the service would seal and sign as the author's.
func TestPendingRowWrittenWithoutTheIdentityDoesNotOpen(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)

	forger := generateIdentity(t)
	forged, err := forger.SealPending(msg, []byte("planted"))
	if err != nil {
		t.Fatalf("forger SealPending: %v", err)
	}
	genuine, err := id.SealPending(msg, []byte("genuine"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	blob, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(string(genuine), PendingSealPrefix))
	if err != nil {
		t.Fatalf("decode genuine: %v", err)
	}
	flipped := bytes.Clone(blob)
	flipped[len(flipped)-1] ^= 0x01
	truncated := blob[:len(blob)-1]

	rows := map[string]SealedPending{
		"sealed by another identity": forged,
		"plaintext without a seal":   SealedPending("planted"),
		"empty":                      "",
		"prefix only":                SealedPending(PendingSealPrefix),
		"other format version":       SealedPending("pd2." + strings.TrimPrefix(string(genuine), PendingSealPrefix)),
		"not base64url":              SealedPending(PendingSealPrefix + "***"),
		"padded base64url":           SealedPending(PendingSealPrefix + base64.URLEncoding.EncodeToString(blob) + "=="),
		"shorter than nonce and tag": SealedPending(PendingSealPrefix + base64.RawURLEncoding.EncodeToString(blob[:20])),
		"flipped tag bit":            SealedPending(PendingSealPrefix + base64.RawURLEncoding.EncodeToString(flipped)),
		"truncated":                  SealedPending(PendingSealPrefix + base64.RawURLEncoding.EncodeToString(truncated)),
		"layer envelope text":        SealedPending("lp1." + base64.RawURLEncoding.EncodeToString(blob)),
	}
	for name, row := range rows {
		opened, err := id.OpenPending(msg, row)
		if !errors.Is(err, ErrPendingOpenFailed) {
			t.Errorf("%s: %v, want ErrPendingOpenFailed", name, err)
		}
		if opened != nil {
			t.Errorf("%s: a refused open returned %q", name, opened)
		}
	}
}

// TestPendingRowMovedFromAnotherRowDoesNotOpen: a genuine sealed body
// copied into a row with another id, recipient, time, decision or network
// is bound to the row it was sealed for.
func TestPendingRowMovedFromAnotherRowDoesNotOpen(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	sealed, err := id.SealPending(msg, []byte("for one row only"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}

	moved := map[string]func(PendingMessage) PendingMessage{
		"another id": func(m PendingMessage) PendingMessage {
			m.ID = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
			return m
		},
		"another recipient": func(m PendingMessage) PendingMessage {
			m.Recipient = pendingRecipient(t)
			return m
		},
		"a second later": func(m PendingMessage) PendingMessage {
			m.CreatedAt = m.CreatedAt.Add(time.Second)
			return m
		},
		"a nanosecond later": func(m PendingMessage) PendingMessage {
			m.CreatedAt = m.CreatedAt.Add(time.Nanosecond)
			return m
		},
		"a weaker policy": func(m PendingMessage) PendingMessage {
			m.Decision = pendingDecision(t, domain.DMProtectionRequireLayered, domain.LayerKindMLKEM768)
			return m
		},
		"no required kind": func(m PendingMessage) PendingMessage {
			m.Decision = pendingDecision(t, domain.DMProtectionPreferLayered)
			return m
		},
		"another network": func(m PendingMessage) PendingMessage {
			m.Network = "corsa-pending-other"
			return m
		},
	}
	for name, change := range moved {
		opened, err := id.OpenPending(change(msg), sealed)
		if !errors.Is(err, ErrPendingOpenFailed) {
			t.Errorf("%s: %v, want ErrPendingOpenFailed", name, err)
		}
		if opened != nil {
			t.Errorf("%s: a refused open returned %q", name, opened)
		}
	}

	// The same instant in another zone is the same moment, not another row.
	sameMoment := msg
	sameMoment.CreatedAt = msg.CreatedAt.In(time.FixedZone("UTC+3", 3*3600))
	if _, err := id.OpenPending(sameMoment, sealed); err != nil {
		t.Fatalf("the same instant in another zone: %v", err)
	}
}

func TestPendingRefusesAContextThatNamesNoRow(t *testing.T) {
	id := generateIdentity(t)
	valid := testPendingMessage(t)
	sealed, err := id.SealPending(valid, []byte("x"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	invalid := map[string]func(PendingMessage) PendingMessage{
		"no network":   func(m PendingMessage) PendingMessage { m.Network = ""; return m },
		"no recipient": func(m PendingMessage) PendingMessage { m.Recipient = domain.PeerIdentity{}; return m },
		"to oneself": func(m PendingMessage) PendingMessage {
			m.Recipient = domain.PeerIdentityFromWire(id.Address)
			return m
		},
		"no id":       func(m PendingMessage) PendingMessage { m.ID = ""; return m },
		"not an id":   func(m PendingMessage) PendingMessage { m.ID = "row-7"; return m },
		"no time":     func(m PendingMessage) PendingMessage { m.CreatedAt = time.Time{}; return m },
		"no decision": func(m PendingMessage) PendingMessage { m.Decision = domain.PendingDMDecision{}; return m },
	}
	for name, change := range invalid {
		if _, err := id.SealPending(change(valid), []byte("x")); !errors.Is(err, ErrPendingContextInvalid) {
			t.Errorf("seal, %s: %v, want ErrPendingContextInvalid", name, err)
		}
		// A row that names no message cannot be one this identity sealed:
		// it settles like any row that does not open, never retried.
		_, err := id.OpenPending(change(valid), sealed)
		if !errors.Is(err, ErrPendingOpenFailed) || !errors.Is(err, ErrPendingContextInvalid) {
			t.Errorf("open, %s: %v, want ErrPendingOpenFailed and ErrPendingContextInvalid", name, err)
		}
	}
}

// TestPendingWithoutASigningKeyIsALocalFault: an identity that cannot derive
// the key says so, and does not condemn a row it never tried to open.
func TestPendingWithoutASigningKeyIsALocalFault(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	sealed, err := id.SealPending(msg, []byte("x"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	keyless := *id
	keyless.PrivateKey = nil
	if _, err := keyless.SealPending(msg, []byte("x")); !errors.Is(err, ErrPendingSigningKeyMissing) {
		t.Fatalf("seal without a key: %v, want ErrPendingSigningKeyMissing", err)
	}
	_, err = keyless.OpenPending(msg, sealed)
	if !errors.Is(err, ErrPendingSigningKeyMissing) || errors.Is(err, ErrPendingOpenFailed) {
		t.Fatalf("open without a key: %v, want ErrPendingSigningKeyMissing and not ErrPendingOpenFailed", err)
	}
}

// TestPendingOpensInEveryCopyOfTheIdentity: two copies of the data folder
// share one identity file and open each other's pending messages.
func TestPendingOpensInEveryCopyOfTheIdentity(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	sealed, err := id.SealPending(msg, []byte("written in the first copy"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	first := filepath.Join(t.TempDir(), "identity.json")
	if err := Save(first, id); err != nil {
		t.Fatalf("Save: %v", err)
	}
	copyOfFolder, err := Load(first)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, err := copyOfFolder.OpenPending(msg, sealed); err != nil {
		t.Fatalf("the copy does not open the original's pending message: %v", err)
	}
	back, err := copyOfFolder.SealPending(msg, []byte("written in the second copy"))
	if err != nil {
		t.Fatalf("SealPending in the copy: %v", err)
	}
	if _, err := id.OpenPending(msg, back); err != nil {
		t.Fatalf("the original does not open the copy's pending message: %v", err)
	}
}

// TestPendingSurvivesABareEd25519Import: the pending key comes from the
// Ed25519 seed alone, so a restore that derives a new X25519 key still opens
// the messages written before it — and so does a versioned backup.
func TestPendingSurvivesABareEd25519Import(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	sealed, err := id.SealPending(msg, []byte("before the import"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}

	imported, err := ImportLegacyEd25519(base64.StdEncoding.EncodeToString(id.PrivateKey))
	if err != nil {
		t.Fatalf("ImportLegacyEd25519: %v", err)
	}
	if bytes.Equal(imported.Identity.BoxPublicKey, id.BoxPublicKey) {
		t.Fatal("the import kept the box key: the test proves nothing about X25519")
	}
	if _, err := imported.Identity.OpenPending(msg, sealed); err != nil {
		t.Fatalf("a bare Ed25519 import does not open pending messages: %v", err)
	}

	backup, err := ExportBackup(id, 7)
	if err != nil {
		t.Fatalf("ExportBackup: %v", err)
	}
	restored, err := ImportBackup(backup)
	if err != nil {
		t.Fatalf("ImportBackup: %v", err)
	}
	if _, err := restored.Identity.OpenPending(msg, sealed); err != nil {
		t.Fatalf("a restored backup does not open pending messages: %v", err)
	}

	noBox := *id
	noBox.BoxPrivateKey = nil
	noBox.BoxPublicKey = nil
	if _, err := noBox.OpenPending(msg, sealed); err != nil {
		t.Fatalf("an identity without a box key does not open pending messages: %v", err)
	}
}

// pendingGoldenSeed and the values derived from it freeze the format: a
// toolchain or code change that alters the key, the context or the text
// form makes every stored pending message unreadable, and fails here first.
const (
	pendingGoldenSeed    = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"
	pendingGoldenNetwork = domain.NetworkID("corsa-mainnet")
	pendingGoldenPeer    = "0123456789abcdef0123456789abcdef01234567"
	pendingGoldenKey     = "303dff3dad4f97a4860ae1761a7c502b7c14c027ea8682af54f6f642855b88d3"
	pendingGoldenAAD     = "636f7273612d646d2d70656e64696e672d763100000d636f7273612d6d61696e6e657421fe31dfa154a261626bf854046fd2271b7bed4b0123456789abcdef0123456789abcdef01234567002436663163326137652d336234642d346535662d386139622d306331643265336634613562000000006b1e716e00000000010101"
	pendingGoldenSealed  = "pd1.AQIDBAUGBwgJCgsMM7CmrLMreyn7OiImB_zyNTE_Nx2MlQ"
)

func pendingGoldenMessage(t *testing.T) PendingMessage {
	t.Helper()
	return PendingMessage{
		Network:   pendingGoldenNetwork,
		Recipient: domain.PeerIdentityFromWire(pendingGoldenPeer),
		ID:        "6f1c2a7e-3b4d-4e5f-8a9b-0c1d2e3f4a5b",
		CreatedAt: time.Date(2026, 12, 13, 10, 20, 30, 0, time.UTC),
		Decision:  pendingDecision(t, domain.DMProtectionPreferLayered, domain.LayerKindMLKEM768),
	}
}

func TestPendingGoldenVector(t *testing.T) {
	id := identityFromSeed(t, mustHex(t, pendingGoldenSeed))
	self := domain.PeerIdentityFromWire(id.Address)
	key, err := secretscan.PendingSealKey(id.PrivateKey.Seed(), string(pendingGoldenNetwork), self[:])
	if err != nil {
		t.Fatalf("secretscan.PendingSealKey: %v", err)
	}
	if got := fmt.Sprintf("%x", key); got != pendingGoldenKey {
		t.Fatalf("pending key %s, golden %s", got, pendingGoldenKey)
	}
	aad, err := pendingAAD(pendingGoldenMessage(t), self)
	if err != nil {
		t.Fatalf("pendingAAD: %v", err)
	}
	if got := fmt.Sprintf("%x", aad); got != pendingGoldenAAD {
		t.Fatalf("pending AAD %s, golden %s", got, pendingGoldenAAD)
	}
	opened, err := id.OpenPending(pendingGoldenMessage(t), pendingGoldenSealed)
	if err != nil {
		t.Fatalf("the golden sealed message does not open: %v", err)
	}
	if string(opened) != "golden" {
		t.Fatalf("golden plaintext %q", opened)
	}
}

// TestScannerRecomputesThePendingKey: leak tests look for the PRK and the
// key secretscan recomputes from the documented formula. A message sealed
// by this package must open under that key with the documented context, or
// every such scan looks for the wrong bytes and passes for nothing.
func TestScannerRecomputesThePendingKey(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	sealed, err := id.SealPending(msg, []byte("independent"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	self := domain.PeerIdentityFromWire(id.Address)
	key, err := secretscan.PendingSealKey(id.PrivateKey.Seed(), string(msg.Network), self[:])
	if err != nil {
		t.Fatalf("secretscan.PendingSealKey: %v", err)
	}
	prk, err := hkdf.Extract(sha256.New, id.PrivateKey.Seed(), []byte(pendingSealSalt))
	if err != nil {
		t.Fatalf("hkdf extract: %v", err)
	}
	scannedPRK, err := secretscan.PendingSealPRK(id.PrivateKey.Seed())
	if err != nil || !bytes.Equal(prk, scannedPRK) {
		t.Fatalf("secretscan recomputes another PRK (%v)", err)
	}

	blob, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(string(sealed), PendingSealPrefix))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	aad, err := pendingAAD(msg, self)
	if err != nil {
		t.Fatalf("pendingAAD: %v", err)
	}
	plaintext, err := aead.Open(nil, blob[:aead.NonceSize()], blob[aead.NonceSize():], aad)
	if err != nil || string(plaintext) != "independent" {
		t.Fatalf("the scanner's key does not open the sealed message: %v", err)
	}
}

// TestPendingSecretsNeverLeave: no artifact of sealing or opening — the
// sealed text, the context, any error — carries the seed, the private key,
// the box key, the PRK or the derived key, in any encoding the scanner
// knows, the decimal one included.
func TestPendingSecretsNeverLeave(t *testing.T) {
	id := generateIdentity(t)
	msg := testPendingMessage(t)
	self := domain.PeerIdentityFromWire(id.Address)

	secrets := secretscan.Secrets{}
	secrets.AddEd25519("id", id.PrivateKey)
	secrets.Add("id/box-private", id.BoxPrivateKey.Bytes())
	key, err := secrets.AddPendingSeal("id", id.PrivateKey.Seed(), string(msg.Network), self[:])
	if err != nil {
		t.Fatalf("secretscan: %v", err)
	}
	if label, found := secrets.Find(string(key)); !found || label != "id/pending-key/raw" {
		t.Fatalf("the scanner does not hold the pending key (found %q)", label)
	}
	if label, found := secrets.Find(fmt.Sprintf("%d", key)); !found || !strings.HasSuffix(label, "/decimal") {
		t.Fatalf("the scanner does not find the decimal rendering (found %q)", label)
	}

	sealed, err := id.SealPending(msg, []byte("plaintext"))
	if err != nil {
		t.Fatalf("SealPending: %v", err)
	}
	artifacts := map[string]any{
		"sealed text": sealed,
		"context":     msg,
	}
	failures := map[string]error{}
	_, failures["open by another identity"] = generateIdentity(t).OpenPending(msg, sealed)
	moved := msg
	moved.ID = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
	_, failures["open of a moved row"] = id.OpenPending(moved, sealed)
	_, failures["open of garbage"] = id.OpenPending(msg, PendingSealPrefix+"***")
	invalid := msg
	invalid.Recipient = self
	_, failures["seal of an invalid context"] = id.SealPending(invalid, []byte("x"))
	keyless := *id
	keyless.PrivateKey = nil
	_, failures["seal without a key"] = keyless.SealPending(msg, []byte("x"))
	for name, failure := range failures {
		if failure == nil {
			t.Fatalf("%s did not fail", name)
		}
		artifacts["error "+name] = failure
	}
	for what, value := range artifacts {
		secrets.AssertValueAbsent(t, what, value)
	}
	secrets.AssertAbsent(t, "sealed text", string(sealed))
	if blob, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(string(sealed), PendingSealPrefix)); err == nil {
		secrets.AssertAbsent(t, "sealed blob", string(blob))
	}
}
