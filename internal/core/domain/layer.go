package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
)

// layer.go holds the vocabulary of layered encryption: which layer kinds
// exist, which key generations this build accepts, how a layer key is named,
// which ordered layer lists (profiles) exist and which copy of a message a
// layer belongs to. Every value here is bound into key derivation or into the
// context of a stored ciphertext, so a renumbering does not change behaviour —
// it makes the message history unreadable. None of them is a tuning knob.
//
// Reference: docs/protocol/layered-encryption.md.

// Parse and validation failures are distinguishable sentinels, for the same
// reason as in datagram.go: the zero value of these enumerations is a
// legal-looking Go value and must never travel on as "probably fine".
var (
	ErrInvalidLayerKind           = errors.New("invalid layer kind")
	ErrInvalidLayerGeneration     = errors.New("invalid layer generation")
	ErrUnsupportedLayerGeneration = errors.New("layer generation not supported by this build")
	ErrInvalidLayerKeyID          = errors.New("invalid layer key id")
	ErrInvalidLayerPublicKey      = errors.New("invalid layer public key")
	ErrInvalidLayerProfile        = errors.New("invalid layer profile")
	ErrInvalidLayerRole           = errors.New("invalid layer role")
)

// ErrLayerCiphertextRejected is how a layer key holder reports a ciphertext
// that did not open under its key. It is the one opener error that speaks
// about the ciphertext; any other error of an opener is its own failure and
// says nothing about who produced the input.
var ErrLayerCiphertextRejected = errors.New("layer ciphertext did not open")

// ---------------------------------------------------------------------------
// LayerKind
// ---------------------------------------------------------------------------

// LayerKind names one independent bytes-to-bytes encryption layer together
// with the source of its keys. The kind fixes the algorithm and the length of
// every derived value, so a new algorithm is a new kind, never a new meaning
// of an old one.
type LayerKind uint8

const (
	// LayerKindClassic is the existing dm-v1 encryption (X25519 +
	// AES-256-GCM) keyed by the identity record's box key. Zero is a real
	// registry entry here, not "unset": the kind byte is a wire value.
	LayerKindClassic LayerKind = 0
	// LayerKindMLKEM768 is the HPKE outer layer with ML-KEM-768 keys derived
	// from the identity seed per generation.
	LayerKindMLKEM768 LayerKind = 1
)

// Valid reports whether k is a registered kind.
func (k LayerKind) Valid() bool {
	switch k {
	case LayerKindClassic, LayerKindMLKEM768:
		return true
	default:
		return false
	}
}

// String returns a log-friendly name.
func (k LayerKind) String() string {
	switch k {
	case LayerKindClassic:
		return "classic"
	case LayerKindMLKEM768:
		return "mlkem768"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(k))
	}
}

// ParseLayerKind accepts the wire byte of a registered kind.
func ParseLayerKind(b uint8) (LayerKind, error) {
	k := LayerKind(b)
	if !k.Valid() {
		return 0, fmt.Errorf("%w: %d", ErrInvalidLayerKind, b)
	}
	return k, nil
}

// ---------------------------------------------------------------------------
// LayerGeneration
// ---------------------------------------------------------------------------

// LayerGeneration is the index of a derived layer key. The first generation
// is 1; zero never names a key.
type LayerGeneration uint64

const (
	// FirstLayerGeneration and LastLayerGeneration bound every generation
	// the protocol can name.
	FirstLayerGeneration LayerGeneration = 1
	LastLayerGeneration  LayerGeneration = 1 << 32

	// MaxSupportedLayerGen is the highest generation this BUILD accepts. It
	// is a property of the code, not of what the identity currently
	// publishes: a build that publishes nothing must still read the
	// generations it knows, so a rollback to it keeps the history readable.
	// Raising it changes which ciphertexts the node will try to open.
	MaxSupportedLayerGen LayerGeneration = MainnetLayerGeneration
)

// Valid reports whether g is inside the protocol range 1..2^32.
func (g LayerGeneration) Valid() bool {
	return g >= FirstLayerGeneration && g <= LastLayerGeneration
}

// RequireSupported refuses a generation outside the protocol range
// (ErrInvalidLayerGeneration) or above this build's MaxSupportedLayerGen
// (ErrUnsupportedLayerGeneration). The two are distinct because the first is
// a malformed value and the second is a well-formed value from a newer build.
func (g LayerGeneration) RequireSupported() error {
	switch {
	case !g.Valid():
		return fmt.Errorf("%w: %d", ErrInvalidLayerGeneration, uint64(g))
	case g > MaxSupportedLayerGen:
		return fmt.Errorf("%w: %d > %d", ErrUnsupportedLayerGeneration, uint64(g), uint64(MaxSupportedLayerGen))
	default:
		return nil
	}
}

// ---------------------------------------------------------------------------
// LayerKeyID
// ---------------------------------------------------------------------------

// LayerKeyID is SHA-256 of a layer encapsulation key. It is what an identity
// record publishes in place of the 1184-byte key, and what binds a ciphertext
// to the exact key it was sealed for. The zero value means "not derived" and
// has no textual form: SHA-256 never yields it, so accepting it would let
// "absent" pass as a key.
type LayerKeyID [32]byte

// layerKeyIDTextLen is the unpadded base64url length of 32 bytes.
const layerKeyIDTextLen = 43

// LayerKeyIDOf returns the key id of an encapsulation key. This is the one
// place the id is computed, so a publisher and a verifier cannot disagree on
// the hash.
func LayerKeyIDOf(ek []byte) LayerKeyID {
	return sha256.Sum256(ek)
}

// IsZero reports whether the id is the zero value.
func (id LayerKeyID) IsZero() bool { return id == LayerKeyID{} }

// String returns the canonical unpadded base64url form, or the empty string
// for the zero value.
func (id LayerKeyID) String() string {
	if id.IsZero() {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(id[:])
}

// MarshalText refuses the zero value so an unset id cannot be written into a
// record or a response as if it named a key.
func (id LayerKeyID) MarshalText() ([]byte, error) {
	if id.IsZero() {
		return nil, fmt.Errorf("%w: zero value", ErrInvalidLayerKeyID)
	}
	return []byte(id.String()), nil
}

// UnmarshalText accepts exactly the form MarshalText produces. The receiver
// is left untouched on failure.
func (id *LayerKeyID) UnmarshalText(text []byte) error {
	parsed, err := ParseLayerKeyID(string(text))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

// ParseLayerKeyID decodes the canonical text form: 43 characters of
// unpadded base64url with zero trailing bits, decoding to a non-zero id.
//
// The length is checked before decoding because the standard decoder skips
// '\r' and '\n' even in strict mode; with the length fixed, a skipped
// character would leave the decoded value short and is refused. Strict mode
// covers the other non-canonical spelling, non-zero trailing bits. One id
// therefore has exactly one spelling, which is what lets two records be
// compared as text.
func ParseLayerKeyID(s string) (LayerKeyID, error) {
	if len(s) != layerKeyIDTextLen {
		return LayerKeyID{}, fmt.Errorf("%w: %d characters, want %d", ErrInvalidLayerKeyID, len(s), layerKeyIDTextLen)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return LayerKeyID{}, fmt.Errorf("%w: %w", ErrInvalidLayerKeyID, err)
	}
	var id LayerKeyID
	if len(raw) != len(id) {
		return LayerKeyID{}, fmt.Errorf("%w: %d bytes, want %d", ErrInvalidLayerKeyID, len(raw), len(id))
	}
	copy(id[:], raw)
	if id.IsZero() {
		return LayerKeyID{}, fmt.Errorf("%w: zero value", ErrInvalidLayerKeyID)
	}
	return id, nil
}

// ---------------------------------------------------------------------------
// LayerPublicKey
// ---------------------------------------------------------------------------

// LayerPublicKey is the public projection of one derived layer key: what a
// sender needs to seal to it. It is public by construction — the private
// half never leaves the identity package — so it may be logged and
// serialised freely.
type LayerPublicKey struct {
	Kind LayerKind       `json:"kind"`
	Gen  LayerGeneration `json:"gen"`
	EK   []byte          `json:"ek"`
	KID  LayerKeyID      `json:"kid"`
}

// NewLayerPublicKey builds a key from its encapsulation key, computing the id
// rather than accepting one, and copies ek so the caller's buffer cannot
// change the key after the id was computed.
func NewLayerPublicKey(kind LayerKind, gen LayerGeneration, ek []byte) (LayerPublicKey, error) {
	key := LayerPublicKey{Kind: kind, Gen: gen, EK: bytes.Clone(ek), KID: LayerKeyIDOf(ek)}
	if err := key.Validate(); err != nil {
		return LayerPublicKey{}, err
	}
	return key, nil
}

// UnmarshalJSON decodes the JSON form (ek as standard padded base64, kid as
// unpadded base64url) and validates the result. A decoded key is untrusted
// input: accepting it unchecked would hand the caller a kid that does not
// name its ek, so decoding fails closed with the Validate error instead.
func (k *LayerPublicKey) UnmarshalJSON(data []byte) error {
	// The alias drops this method so the standard decoder does the parsing.
	type wireLayerPublicKey LayerPublicKey
	var decoded wireLayerPublicKey
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	key := LayerPublicKey(decoded)
	if err := key.Validate(); err != nil {
		return err
	}
	*k = key
	return nil
}

// Validate checks the structural invariants every holder of a key relies on:
// a registered kind, a generation in the protocol range, a non-empty key and
// an id that is the hash of exactly that key. Algorithm-specific checks (key
// length, encoding) belong to the code that uses the algorithm.
func (k LayerPublicKey) Validate() error {
	switch {
	case !k.Kind.Valid():
		return fmt.Errorf("%w: %d", ErrInvalidLayerKind, uint8(k.Kind))
	case !k.Gen.Valid():
		return fmt.Errorf("%w: %d", ErrInvalidLayerGeneration, uint64(k.Gen))
	case len(k.EK) == 0:
		return fmt.Errorf("%w: empty encapsulation key", ErrInvalidLayerPublicKey)
	case k.KID.IsZero() || k.KID != LayerKeyIDOf(k.EK):
		return fmt.Errorf("%w: key id does not match the encapsulation key", ErrInvalidLayerPublicKey)
	default:
		return nil
	}
}

// ---------------------------------------------------------------------------
// LayerProfileID
// ---------------------------------------------------------------------------

// LayerProfileID names an entry of the closed profile registry: an ordered
// list of layers (innermost first) and the prefix that marks it on the wire.
// Profiles are not ordered by strength, so they are identified, never
// compared.
type LayerProfileID uint8

// LayerProfile1 is [classic, mlkem768] with wire prefix "lp1.".
const LayerProfile1 LayerProfileID = 1

// layerProfile is one registry entry.
type layerProfile struct {
	prefix string
	layers []LayerKind
	// topics are the message topics the profile may carry. A topic is not
	// part of the ciphertext context, so the profile is what binds it.
	topics []MessageTopic
}

// registeredLayerProfiles lists every registry entry, for lookups by prefix.
var registeredLayerProfiles = [...]LayerProfileID{LayerProfile1}

// lookupLayerProfile is the registry. A switch rather than a package map so
// the registry is immutable and every accessor reads the same entries.
func lookupLayerProfile(p LayerProfileID) (layerProfile, error) {
	switch p {
	case LayerProfile1:
		return layerProfile{
			prefix: "lp1.",
			layers: []LayerKind{LayerKindClassic, LayerKindMLKEM768},
			topics: []MessageTopic{DirectMessageTopic},
		}, nil
	default:
		return layerProfile{}, fmt.Errorf("%w: %d", ErrInvalidLayerProfile, uint8(p))
	}
}

// LayerProfileForWirePrefix returns the profile whose wire prefix (including
// the trailing dot) is prefix.
func LayerProfileForWirePrefix(prefix string) (LayerProfileID, error) {
	for _, p := range registeredLayerProfiles {
		if profile, err := lookupLayerProfile(p); err == nil && profile.prefix == prefix {
			return p, nil
		}
	}
	return 0, fmt.Errorf("%w: unknown wire prefix %q", ErrInvalidLayerProfile, prefix)
}

// AllowsTopic reports whether messages of topic may be sealed under p. An
// unregistered profile allows nothing.
func (p LayerProfileID) AllowsTopic(topic MessageTopic) bool {
	profile, err := lookupLayerProfile(p)
	if err != nil {
		return false
	}
	return slices.Contains(profile.topics, topic)
}

// Valid reports whether p is a registered profile.
func (p LayerProfileID) Valid() bool {
	_, err := lookupLayerProfile(p)
	return err == nil
}

// WirePrefix returns the prefix that marks data sealed under p.
func (p LayerProfileID) WirePrefix() (string, error) {
	profile, err := lookupLayerProfile(p)
	if err != nil {
		return "", err
	}
	return profile.prefix, nil
}

// Layers returns a copy of the profile's layer list, innermost first.
func (p LayerProfileID) Layers() ([]LayerKind, error) {
	profile, err := lookupLayerProfile(p)
	if err != nil {
		return nil, err
	}
	return append([]LayerKind(nil), profile.layers...), nil
}

// LayerIndex returns the zero-based position of kind in the profile,
// counted from the innermost layer.
func (p LayerProfileID) LayerIndex(kind LayerKind) (uint8, error) {
	profile, err := lookupLayerProfile(p)
	if err != nil {
		return 0, err
	}
	for i, k := range profile.layers {
		if k == kind {
			return uint8(i), nil
		}
	}
	return 0, fmt.Errorf("%w: %s is not a layer of profile %d", ErrInvalidLayerKind, kind, uint8(p))
}

// OuterKind returns the outermost layer of the profile — the one whose
// output is what travels on the wire.
func (p LayerProfileID) OuterKind() (LayerKind, error) {
	profile, err := lookupLayerProfile(p)
	if err != nil {
		return 0, err
	}
	return profile.layers[len(profile.layers)-1], nil
}

// ---------------------------------------------------------------------------
// LayerRole
// ---------------------------------------------------------------------------

// LayerRole names which copy of a message a layer protects. The two copies
// of one message are sealed to different keys under different contexts, so
// a copy moved into the other role's slot does not open. Zero is not a role.
type LayerRole uint8

const (
	LayerRoleRecipient LayerRole = 1
	LayerRoleAuthor    LayerRole = 2
)

// Valid reports whether r is one of the two roles.
func (r LayerRole) Valid() bool {
	switch r {
	case LayerRoleRecipient, LayerRoleAuthor:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------------
// Network id in layer contexts
// ---------------------------------------------------------------------------

// AppendLayerNetworkID appends u16be(len(network)) ∥ network — the network
// segment shared by the key derivation context and the ciphertext context.
// Both must encode the network identically, so the encoding lives once. The
// network is validated as in every other transcript (ParseNetworkID), and
// its byte length must fit the 16-bit prefix.
func AppendLayerNetworkID(dst []byte, network NetworkID) ([]byte, error) {
	if _, err := ParseNetworkID(network.String()); err != nil {
		return nil, err
	}
	if len(network) > math.MaxUint16 {
		return nil, fmt.Errorf("%w: network id is %d bytes, limit %d", ErrInvalidNetworkID, len(network), math.MaxUint16)
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(network)))
	return append(dst, network...), nil
}
