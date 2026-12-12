package layered

import (
	"crypto/hpke"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

var (
	// ErrLayerKeyInvalid marks a recipient key Seal cannot seal to: an
	// inconsistent key id, a kind that is not the profile's outer layer, a
	// generation this build does not read, or an encapsulation key the KEM
	// refuses.
	ErrLayerKeyInvalid = errors.New("layered: invalid recipient layer key")

	// ErrLayerOpenFailed marks a well-formed blob that did not open: sealed
	// to another key, under another context, or corrupted.
	ErrLayerOpenFailed = errors.New("layered: outer layer did not open")

	// ErrLayerOpenerFailed marks a failure of the opener itself: there is
	// no opener, it cannot derive or build its layer key, or it failed for
	// any reason other than the ciphertext. It says nothing about the blob
	// and must not be treated as the sender's fault.
	ErrLayerOpenerFailed = errors.New("layered: layer key holder failed")
)

// Opener holds the private side of layer keys. The identity implements it;
// the private key never crosses this interface — only the public key and the
// plaintext do. OpenLayer reports a ciphertext that does not open with an
// error wrapping domain.ErrLayerCiphertextRejected; every other error of an
// Opener is its own failure.
type Opener interface {
	LayerEncapsulationKey(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration) (domain.LayerPublicKey, error)
	OpenLayer(network domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration, enc, info, ciphertext []byte) ([]byte, error)
}

// outerKEM maps the outer layer kind to its HPKE KEM.
func outerKEM(kind domain.LayerKind) (hpke.KEM, error) {
	switch kind {
	case domain.LayerKindMLKEM768:
		return hpke.MLKEM768(), nil
	default:
		return nil, fmt.Errorf("%w: %s has no HPKE KEM", domain.ErrInvalidLayerKind, kind)
	}
}

// recipientPublicKey checks the recipient key against the profile and the
// build before it is used.
func recipientPublicKey(profile domain.LayerProfileID, key domain.LayerPublicKey) (hpke.PublicKey, error) {
	if err := key.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	outerKind, err := profile.OuterKind()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	if key.Kind != outerKind {
		return nil, fmt.Errorf("%w: kind %s is not the outer layer of profile %d", ErrLayerKeyInvalid, key.Kind, uint8(profile))
	}
	return kemPublicKey(key)
}

// CheckRecipientKey reports whether key is a layer key this build can seal
// to: structurally valid, of a kind with an HPKE KEM, of a generation this
// build reads, and an encapsulation key the KEM accepts. A key received from
// the network is checked with it before it is handed on, so a key that was
// accepted is never one Seal refuses later.
func CheckRecipientKey(key domain.LayerPublicKey) error {
	_, err := kemPublicKey(key)
	return err
}

// kemPublicKey is the profile-independent half of the recipient check.
func kemPublicKey(key domain.LayerPublicKey) (hpke.PublicKey, error) {
	if err := key.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	if err := key.Gen.RequireSupported(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	kem, err := outerKEM(key.Kind)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	pk, err := kem.NewPublicKey(key.EK)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerKeyInvalid, err)
	}
	return pk, nil
}

// Seal wraps inner (the inner layer's ciphertext) in the outer layer for
// recipient under the context b, and returns the profile-prefixed text
// that goes into the message's data field.
//
// HPKE base mode, KDF HKDF-SHA256, AEAD AES-256-GCM, info = SHA-256(H),
// empty AAD. Base mode does not authenticate the sender: authorship is the
// caller's signature over the envelope, not this layer.
func Seal(b Binding, recipient domain.LayerPublicKey, inner []byte) (string, error) {
	if err := b.validate(); err != nil {
		return "", err
	}
	pk, err := recipientPublicKey(b.Profile, recipient)
	if err != nil {
		return "", err
	}
	h, err := buildContext(b, recipient.Kind, recipient.Gen, recipient.KID)
	if err != nil {
		return "", err
	}
	enc, sender, err := hpke.NewSender(pk, hpke.HKDFSHA256(), hpke.AES256GCM(), contextInfo(h))
	if err != nil {
		return "", fmt.Errorf("layered: hpke sender: %w", err)
	}
	outer, err := sender.Seal(nil, inner)
	if err != nil {
		return "", fmt.Errorf("layered: hpke seal: %w", err)
	}
	return blob{kind: recipient.Kind, gen: recipient.Gen, enc: enc, outer: outer}.encode(b.Profile)
}

// Open parses data as an outer-layer blob of b.Profile and opens it with the
// opener's own key for the blob's generation. H is built from the opener's
// key id, not from anything in the blob: the key id never travels, so a
// blob sealed to any other key fails here instead of opening under a
// context the sender chose.
//
// Open does not bound the size of data: the limit belongs to the message
// that carries it, so the caller checks it before Open parses anything.
func Open(b Binding, data string, opener Opener) ([]byte, error) {
	if err := b.validate(); err != nil {
		return nil, err
	}
	if opener == nil {
		return nil, fmt.Errorf("%w: no opener", ErrLayerOpenerFailed)
	}
	parsed, err := parseBlob(b.Profile, data)
	if err != nil {
		return nil, err
	}
	own, err := opener.LayerEncapsulationKey(b.Network, parsed.kind, parsed.gen)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerOpenerFailed, err)
	}
	h, err := buildContext(b, parsed.kind, parsed.gen, own.KID)
	if err != nil {
		return nil, err
	}
	inner, err := opener.OpenLayer(b.Network, parsed.kind, parsed.gen, parsed.enc, contextInfo(h), parsed.outer)
	switch {
	case errors.Is(err, domain.ErrLayerCiphertextRejected):
		return nil, fmt.Errorf("%w: %w", ErrLayerOpenFailed, err)
	case err != nil:
		return nil, fmt.Errorf("%w: %w", ErrLayerOpenerFailed, err)
	default:
		return inner, nil
	}
}
