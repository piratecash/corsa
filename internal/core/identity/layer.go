package identity

import (
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/hpke"
	"crypto/mlkem"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// layer.go derives the identity's layer keys (docs/protocol/layered-encryption.md).
//
// A layer key is never stored: every generation is recomputed from the
// Ed25519 seed, so the seed stays the only thing a backup has to carry and
// every copy of the identity derives the same key. The derivation goes
// through the FIPS 203 seed format (mlkem.NewDecapsulationKey768) rather
// than the HPKE draft's DeriveKeyPair, because the draft may still change and
// a changed derivation would make every stored ciphertext unreadable.
//
// The derived seed, the ML-KEM key and the HPKE key built on it are secrets:
// hpke.PrivateKey.Bytes() returns the seed itself. None of them is returned,
// stored or cached; the only ways out are the public projection
// (LayerEncapsulationKey) and the plaintext of a successful open (OpenLayer).
// The seed buffers are cleared, but the hpke and mlkem key objects offer no
// way to zero their state, so the defence is that they never outlive the
// call that built them, not that they are wiped.

// ErrUnsupportedLayerKind marks a registered kind that has no key derived
// from the identity seed — the classic layer is keyed by the box key.
var ErrUnsupportedLayerKind = errors.New("identity: layer kind has no derived key")

// ErrLayerOpen marks a layer ciphertext that did not open under the derived
// key: wrong recipient, wrong context, or corruption. The cause is wrapped
// for logs; it never carries key material. It wraps the domain sentinel so
// an opener-agnostic caller can tell it from a failure of the identity
// itself (ErrLayerSigningKeyMissing, a key it could not build).
var ErrLayerOpen = fmt.Errorf("identity: %w", domain.ErrLayerCiphertextRejected)

// ErrLayerSigningKeyMissing marks an identity without a complete Ed25519
// private key: there is no seed to derive a layer key from.
var ErrLayerSigningKeyMissing = errors.New("identity: no signing key to derive a layer key from")

const (
	layerKeygenSalt    = "corsa-layer-keygen-salt-v1"
	layerKeygenInfoTag = "corsa-layer-keygen-v1"
)

// layerKEM is what a derivable layer kind fixes: the KEM identifier bound
// into the derivation context, and how a derived seed becomes a key.
type layerKEM struct {
	id            uint16
	newPrivateKey func(seed []byte) (hpke.PrivateKey, error)
}

// layerKEMFor maps a kind to its KEM. The classic kind is registered but not
// derivable here, which is a different refusal from an unregistered kind.
func layerKEMFor(kind domain.LayerKind) (layerKEM, error) {
	switch kind {
	case domain.LayerKindMLKEM768:
		return layerKEM{id: 0x0041, newPrivateKey: newMLKEM768PrivateKey}, nil
	case domain.LayerKindClassic:
		return layerKEM{}, fmt.Errorf("%w: %s", ErrUnsupportedLayerKind, kind)
	default:
		return layerKEM{}, fmt.Errorf("%w: %d", domain.ErrInvalidLayerKind, uint8(kind))
	}
}

// newMLKEM768PrivateKey builds the HPKE key from the 64-byte FIPS 203 seed
// (d ∥ z).
func newMLKEM768PrivateKey(seed []byte) (hpke.PrivateKey, error) {
	dk, err := mlkem.NewDecapsulationKey768(seed)
	if err != nil {
		return nil, err
	}
	return hpke.NewMLKEMPrivateKey(dk)
}

// layerKeygenInfo builds the HKDF info:
//
//	"corsa-layer-keygen-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ kind(1) ∥ kem_id(u16be) ∥ gen(u64be)
//
// It accepts any generation of the protocol range; the build's own limit is
// enforced by layerSeed, so the format itself stays testable for every
// generation it will ever have to produce.
func layerKeygenInfo(network domain.NetworkID, kind domain.LayerKind, kemID uint16, gen domain.LayerGeneration) ([]byte, error) {
	if !gen.Valid() {
		return nil, fmt.Errorf("%w: %d", domain.ErrInvalidLayerGeneration, uint64(gen))
	}
	info := append([]byte(layerKeygenInfoTag), 0x00)
	info, err := domain.AppendLayerNetworkID(info, network)
	if err != nil {
		return nil, err
	}
	info = append(info, byte(kind))
	info = binary.BigEndian.AppendUint16(info, kemID)
	return binary.BigEndian.AppendUint64(info, uint64(gen)), nil
}

// deriveLayerSeed is HKDF-SHA-256(IKM = Ed25519 seed, salt, info, L = 64).
func deriveLayerSeed(ed25519Seed, info []byte) ([]byte, error) {
	return hkdf.Key(sha256.New, ed25519Seed, []byte(layerKeygenSalt), string(info), mlkem.SeedSize)
}

// layerSeed validates the request and derives seed_gen. Every refusal —
// kind, generation, network — happens before the seed is touched. The caller
// owns the returned seed and must clear it.
func (id *Identity) layerSeed(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration) ([]byte, layerKEM, error) {
	kem, err := layerKEMFor(kind)
	if err != nil {
		return nil, layerKEM{}, err
	}
	if err := gen.RequireSupported(); err != nil {
		return nil, layerKEM{}, err
	}
	info, err := layerKeygenInfo(network, kind, kem.id, gen)
	if err != nil {
		return nil, layerKEM{}, err
	}
	// Seed() panics on a short key; an identity without one is a caller
	// error that must surface as a typed refusal, not crash the node.
	if len(id.PrivateKey) != ed25519.PrivateKeySize {
		return nil, layerKEM{}, ErrLayerSigningKeyMissing
	}
	ed25519Seed := id.PrivateKey.Seed()
	defer clear(ed25519Seed)
	seed, err := deriveLayerSeed(ed25519Seed, info)
	if err != nil {
		return nil, layerKEM{}, fmt.Errorf("derive layer seed: %w", err)
	}
	return seed, kem, nil
}

// layerPrivateKey derives the HPKE private key of one generation. The key
// object is itself a secret (its Bytes() is the seed) and must not escape
// the caller.
func (id *Identity) layerPrivateKey(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration) (hpke.PrivateKey, error) {
	seed, kem, err := id.layerSeed(network, kind, gen)
	if err != nil {
		return nil, err
	}
	defer clear(seed)
	key, err := kem.newPrivateKey(seed)
	if err != nil {
		return nil, fmt.Errorf("build layer key: %w", err)
	}
	return key, nil
}

// LayerEncapsulationKey returns the public half of the layer key for
// (network, kind, gen): the encapsulation key and its id. It is public data
// and safe to publish, log or serialise.
func (id *Identity) LayerEncapsulationKey(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration) (domain.LayerPublicKey, error) {
	key, err := id.layerPrivateKey(network, kind, gen)
	if err != nil {
		return domain.LayerPublicKey{}, err
	}
	return domain.NewLayerPublicKey(kind, gen, key.PublicKey().Bytes())
}

// OpenLayer opens one HPKE base-mode ciphertext sealed to the layer key for
// (network, kind, gen): KDF HKDF-SHA256, AEAD AES-256-GCM, empty AAD. info is
// the caller's context; this package does not interpret it, so the binding
// of the ciphertext to a message is entirely the caller's.
func (id *Identity) OpenLayer(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration, enc, info, ciphertext []byte) ([]byte, error) {
	key, err := id.layerPrivateKey(network, kind, gen)
	if err != nil {
		return nil, err
	}
	recipient, err := hpke.NewRecipient(enc, key, hpke.HKDFSHA256(), hpke.AES256GCM(), info)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerOpen, err)
	}
	plaintext, err := recipient.Open(nil, ciphertext)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerOpen, err)
	}
	return plaintext, nil
}
