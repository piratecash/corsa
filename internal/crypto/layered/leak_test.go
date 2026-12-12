package layered

import (
	"bytes"
	"crypto/mlkem"
	"errors"
	"fmt"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

// layerSecrets collects every secret of id the outer layer could leak: the
// Ed25519 key and seed, the X25519 box key and seed_gen of generation 1,
// recomputed by the documented formula and proven to be the key the
// identity actually uses.
func layerSecrets(t *testing.T, ids ...*identity.Identity) secretscan.Secrets {
	t.Helper()
	secrets := secretscan.Secrets{}
	for i, id := range ids {
		label := fmt.Sprintf("identity-%d", i)
		secrets.AddEd25519(label, id.PrivateKey)
		secrets.Add(label+"/x25519-box", id.BoxPrivateKey.Bytes())
		seedGen, err := secrets.AddLayerKeygen(label, id.PrivateKey.Seed(), string(testNetwork), 1)
		if err != nil {
			t.Fatalf("recompute the layer key derivation: %v", err)
		}
		dk, err := mlkem.NewDecapsulationKey768(seedGen)
		if err != nil {
			t.Fatalf("decapsulation key: %v", err)
		}
		if !bytes.Equal(dk.EncapsulationKey().Bytes(), recipientKey(t, id).EK) {
			t.Fatal("recomputed seed_gen is not the identity's layer key: the scanner would look for the wrong secret")
		}
	}
	return secrets
}

// addHPKESecrets adds the per-message secrets of one sealed blob: the KEM
// shared secret, recomputed by decapsulating its enc with the recipient's
// seed_gen, and the RFC 9180 key schedule derived from it. Opening the
// outer ciphertext with the recomputed key and nonce proves they are the
// ones the blob was really sealed with, so the scanner looks for the right
// bytes.
func addHPKESecrets(t *testing.T, secrets secretscan.Secrets, label string, b Binding, recipient *identity.Identity, sealed string, inner []byte) {
	t.Helper()
	parsed, err := parseBlob(b.Profile, sealed)
	if err != nil {
		t.Fatalf("parse sealed blob: %v", err)
	}
	seedGen, err := secretscan.MLKEM768LayerSeed(recipient.PrivateKey.Seed(), string(b.Network), uint64(parsed.gen))
	if err != nil {
		t.Fatalf("recompute seed_gen: %v", err)
	}
	dk, err := mlkem.NewDecapsulationKey768(seedGen)
	if err != nil {
		t.Fatalf("decapsulation key: %v", err)
	}
	shared, err := dk.Decapsulate(parsed.enc)
	if err != nil {
		t.Fatalf("decapsulate: %v", err)
	}
	h, err := buildContext(b, parsed.kind, parsed.gen, recipientKey(t, recipient).KID)
	if err != nil {
		t.Fatalf("build context: %v", err)
	}
	schedule, err := secretscan.HPKEBaseSchedule(shared, contextInfo(h))
	if err != nil {
		t.Fatalf("recompute HPKE key schedule: %v", err)
	}
	opened, err := schedule.OpenFirst(parsed.outer)
	if err != nil || !bytes.Equal(opened, inner) {
		t.Fatalf("the recomputed HPKE schedule does not open the blob (%v): the scanner would look for the wrong secrets", err)
	}
	secrets.AddHPKE(label, shared, schedule)
}

// TestOuterLayerArtifactsCarryNoSecret: the sealed text and the error of
// every refusal path are what leaves the package; none may carry a private
// key, the seed or seed_gen in any encoding under any format verb.
func TestOuterLayerArtifactsCarryNoSecret(t *testing.T) {
	alice, bob := newIdentity(t), newIdentity(t)
	secrets := layerSecrets(t, alice, bob)

	if _, found := secrets.Find(fmt.Sprintf("%d", alice.PrivateKey.Seed())); !found {
		t.Fatal("the scanner does not see a seed rendered as a decimal byte list: it is inert")
	}

	own := domain.LayerRoleAuthor
	binding := testBinding(t, alice, alice, own)
	sealed, err := Seal(binding, recipientKey(t, alice), []byte("author copy"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	addHPKESecrets(t, secrets, "author-copy", binding, alice, sealed, []byte("author copy"))
	secrets.AssertValueAbsent(t, "sealed author copy", sealed)

	foreign := binding
	foreign.Role = domain.LayerRoleRecipient
	_, openErr := Open(foreign, sealed, alice)
	if !errors.Is(openErr, ErrLayerOpenFailed) {
		t.Fatalf("Open(foreign context) = %v, want ErrLayerOpenFailed", openErr)
	}
	_, blobErr := Open(binding, sealed[:len(sealed)-10], alice)
	if !errors.Is(blobErr, ErrLayerBlobInvalid) {
		t.Fatalf("Open(truncated blob) = %v, want ErrLayerBlobInvalid", blobErr)
	}
	wrongKey := recipientKey(t, bob)
	wrongKey.EK = bytes.Clone(wrongKey.EK[:100])
	_, keyErr := Seal(binding, wrongKey, []byte("author copy"))
	if !errors.Is(keyErr, ErrLayerKeyInvalid) {
		t.Fatalf("Seal(wrong key) = %v, want ErrLayerKeyInvalid", keyErr)
	}
	for name, err := range map[string]error{"foreign context": openErr, "corrupt blob": blobErr, "invalid key": keyErr} {
		secrets.AssertValueAbsent(t, name+" error", err)
		secrets.AssertAbsent(t, name+" message", err.Error())
	}
}
