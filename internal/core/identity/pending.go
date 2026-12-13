package identity

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// pending.go seals a direct message that waits for its recipient's layer
// key (docs/protocol/layered-encryption.md §20).
//
// A pending message must be authenticated, not merely encrypted. Sealing it
// to the author's own public keys would not do: the box key and the layer
// key are public, so whoever can write the database but cannot read the
// identity file could plant a row the service would later seal and SIGN as
// the author's. The key is therefore symmetric and derived from the Ed25519
// seed — the one secret the identity file holds — and the row's context is
// the AAD, so a genuine body moved into another row does not open either.
//
// The key does not depend on the X25519 box key: a bare Ed25519 import
// derives a new box key and must still open the messages written before it.
//
// The PRK and the derived key are cleared before the call returns. The AES
// cipher object built on the key offers no way to clear its expanded key
// schedule, so the defence there is that it never outlives the call.

// PendingSealPrefix is the text form's version prefix. Another prefix is a
// format this build does not read.
const PendingSealPrefix = "pd1."

const (
	pendingSealSalt = "corsa-dm-pending-salt-v1"
	pendingSealTag  = "corsa-dm-pending-v1"
	pendingKeySize  = 32
)

// ErrPendingOpenFailed marks a pending message that did not open: it was not
// sealed by this identity for exactly this row. It is a verdict about the
// row, never about the identity, and the message settles as
// pending_open_failed.
var ErrPendingOpenFailed = errors.New("identity: pending message did not open")

// ErrPendingContextInvalid marks a context that names no pending message.
// Sealing refuses it; opening reports it together with ErrPendingOpenFailed,
// because a stored row that names no message cannot be one this identity
// sealed.
var ErrPendingContextInvalid = errors.New("identity: invalid pending message context")

// ErrPendingSigningKeyMissing marks an identity without a complete Ed25519
// private key: there is no seed to derive the key from. It is a local fault
// and says nothing about the row.
var ErrPendingSigningKeyMissing = errors.New("identity: no signing key to derive the pending message key from")

// SealedPending is the text form of a sealed pending message:
//
//	"pd1." ∥ base64url-unpadded(nonce(12) ∥ AES-256-GCM ciphertext ∥ tag(16))
//
// It holds no secret and is stored as the body of the pending row.
type SealedPending string

// PendingMessage is the row a pending message is sealed for. Every field is
// bound into the AAD; the author is the identity itself.
type PendingMessage struct {
	Network   domain.NetworkID
	Recipient domain.PeerIdentity
	ID        domain.MessageID
	// CreatedAt is the moment the message was composed. It is bound as an
	// instant: the same moment in another time zone is the same row.
	CreatedAt time.Time
	Decision  domain.PendingDMDecision
}

// SealPending seals plaintext for the pending row msg names.
func (id *Identity) SealPending(msg PendingMessage, plaintext []byte) (SealedPending, error) {
	self, err := id.pendingSelf()
	if err != nil {
		return "", err
	}
	aad, err := pendingAAD(msg, self)
	if err != nil {
		return "", err
	}
	aead, err := id.pendingAEAD(msg.Network, self)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize(), aead.NonceSize()+len(plaintext)+aead.Overhead())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("identity: pending message nonce: %w", err)
	}
	blob := aead.Seal(nonce, nonce, plaintext, aad)
	return SealedPending(PendingSealPrefix + base64.RawURLEncoding.EncodeToString(blob)), nil
}

// OpenPending opens a pending message sealed for exactly the row msg names.
// Anything else — another format, a body sealed by another identity or for
// another row, a damaged body, a context that names no row — is
// ErrPendingOpenFailed. Only a missing signing key is not: that is this
// node's fault, not the row's.
func (id *Identity) OpenPending(msg PendingMessage, sealed SealedPending) ([]byte, error) {
	self, err := id.pendingSelf()
	if err != nil {
		return nil, err
	}
	aad, err := pendingAAD(msg, self)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPendingOpenFailed, err)
	}
	blob, err := decodeSealedPending(sealed)
	if err != nil {
		return nil, err
	}
	aead, err := id.pendingAEAD(msg.Network, self)
	if err != nil {
		return nil, err
	}
	if len(blob) < aead.NonceSize()+aead.Overhead() {
		return nil, fmt.Errorf("%w: sealed body is %d bytes", ErrPendingOpenFailed, len(blob))
	}
	plaintext, err := aead.Open(nil, blob[:aead.NonceSize()], blob[aead.NonceSize():], aad)
	if err != nil {
		return nil, fmt.Errorf("%w: authentication failed", ErrPendingOpenFailed)
	}
	return plaintext, nil
}

// decodeSealedPending checks the prefix and decodes the blob. The strict
// decoder refuses padding, line breaks and non-zero trailing bits, so one
// blob has exactly one text form.
func decodeSealedPending(sealed SealedPending) ([]byte, error) {
	encoded, ok := strings.CutPrefix(string(sealed), PendingSealPrefix)
	if !ok {
		return nil, fmt.Errorf("%w: not a %q body", ErrPendingOpenFailed, PendingSealPrefix)
	}
	blob, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("%w: body is not base64url", ErrPendingOpenFailed)
	}
	return blob, nil
}

// pendingSelf is the author's identity bytes, bound into both the key and
// the AAD.
func (id *Identity) pendingSelf() (domain.PeerIdentity, error) {
	if len(id.PrivateKey) != ed25519.PrivateKeySize {
		return domain.PeerIdentity{}, ErrPendingSigningKeyMissing
	}
	self, err := domain.ParsePeerIdentity(id.Address)
	if err != nil || self.IsZero() {
		return domain.PeerIdentity{}, fmt.Errorf("%w: identity has no address", ErrPendingSigningKeyMissing)
	}
	return self, nil
}

// pendingAEAD derives the key of (network, self) and returns the AEAD built
// on it. The seed, the PRK and the key are cleared before it returns.
//
//	PRK = HKDF-Extract(salt = "corsa-dm-pending-salt-v1", IKM = Ed25519 seed)
//	key = HKDF-Expand(PRK, info = "corsa-dm-pending-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ self(20), L = 32)
func (id *Identity) pendingAEAD(network domain.NetworkID, self domain.PeerIdentity) (cipher.AEAD, error) {
	info, err := pendingKeyInfo(network, self)
	if err != nil {
		return nil, err
	}
	seed := id.PrivateKey.Seed()
	defer clear(seed)
	prk, err := hkdf.Extract(sha256.New, seed, []byte(pendingSealSalt))
	if err != nil {
		return nil, fmt.Errorf("identity: derive pending key: %w", err)
	}
	defer clear(prk)
	key, err := hkdf.Expand(sha256.New, prk, string(info), pendingKeySize)
	if err != nil {
		return nil, fmt.Errorf("identity: derive pending key: %w", err)
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("identity: pending cipher: %w", err)
	}
	return cipher.NewGCM(block)
}

// pendingKeyInfo is "corsa-dm-pending-v1" ∥ 0x00 ∥ u16be(len(network)) ∥
// network ∥ self.
func pendingKeyInfo(network domain.NetworkID, self domain.PeerIdentity) ([]byte, error) {
	info := append([]byte(pendingSealTag), 0x00)
	info, err := domain.AppendLayerNetworkID(info, network)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPendingContextInvalid, err)
	}
	return append(info, self[:]...), nil
}

// pendingAAD binds the row:
//
//	key info ∥ recipient(20) ∥ u16be(len(id)) ∥ id ∥ i64be(unix seconds) ∥
//	u32be(nanoseconds) ∥ policy(1) ∥ u8(count) ∥ kind(1) × count
//
// The key info repeats network and self, so the AAD alone names the whole
// row and the key.
func pendingAAD(msg PendingMessage, self domain.PeerIdentity) ([]byte, error) {
	if err := validatePendingMessage(msg, self); err != nil {
		return nil, err
	}
	aad, err := pendingKeyInfo(msg.Network, self)
	if err != nil {
		return nil, err
	}
	aad = append(aad, msg.Recipient[:]...)
	aad = binary.BigEndian.AppendUint16(aad, uint16(len(msg.ID)))
	aad = append(aad, msg.ID...)
	aad = binary.BigEndian.AppendUint64(aad, uint64(msg.CreatedAt.Unix()))
	aad = binary.BigEndian.AppendUint32(aad, uint32(msg.CreatedAt.Nanosecond()))
	aad = append(aad, byte(msg.Decision.Policy()))
	kinds := msg.Decision.RequiredKinds()
	aad = append(aad, byte(len(kinds)))
	for _, kind := range kinds {
		aad = append(aad, byte(kind))
	}
	return aad, nil
}

// validatePendingMessage refuses a context that names no pending message.
// The bounds keep the length prefixes of the AAD exact.
func validatePendingMessage(msg PendingMessage, self domain.PeerIdentity) error {
	switch {
	case msg.Recipient.IsZero():
		return fmt.Errorf("%w: no recipient", ErrPendingContextInvalid)
	case msg.Recipient == self:
		return fmt.Errorf("%w: a pending message is to a contact, not to oneself", ErrPendingContextInvalid)
	case !msg.ID.IsValid() || len(msg.ID) > math.MaxUint16:
		return fmt.Errorf("%w: message id is not one", ErrPendingContextInvalid)
	case msg.CreatedAt.IsZero():
		return fmt.Errorf("%w: no composition time", ErrPendingContextInvalid)
	case !msg.Decision.Valid() || len(msg.Decision.RequiredKinds()) > math.MaxUint8:
		return fmt.Errorf("%w: no decision snapshot", ErrPendingContextInvalid)
	default:
		return nil
	}
}
