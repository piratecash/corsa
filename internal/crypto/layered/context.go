// Package layered implements the outer post-quantum layer of layered
// encryption (docs/protocol/layered-encryption.md): the ciphertext context
// H, the HPKE seal, and the profile-prefixed blob that carries the result.
//
// The package knows nothing about what it wraps or who holds the private
// key. Sealing needs only the recipient's public layer key; opening is
// delegated to an Opener — in production the identity, which never lets the
// derived private key out.
package layered

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// ErrLayerBindingInvalid marks a context the caller supplied that cannot be
// encoded: unknown subsystem tag, profile or role, malformed network, or a
// zero address.
var ErrLayerBindingInvalid = errors.New("layered: invalid context binding")

// ContextTag separates the contexts of different subsystems: each subsystem
// that seals through this package starts H with its own tag, so a ciphertext
// sealed for one subsystem never opens in another.
type ContextTag string

// ContextTagDM is the tag of direct messages.
const ContextTagDM ContextTag = "corsa-layer-data-v1"

func (t ContextTag) valid() bool {
	switch t {
	case ContextTagDM:
		return true
	default:
		return false
	}
}

// InnerEphemeral is the X25519 ephemeral public key of the inner layer's
// copy, and InnerNonce its AES-GCM nonce. Both are covered by the message
// signature, which is why they may enter H; fixed-size types keep a
// truncated value from being encoded at all.
type (
	InnerEphemeral [32]byte
	InnerNonce     [12]byte
)

// Binding is the caller-supplied part of H: every value here must be
// authenticated by the caller (signed or local state), because a value an
// intermediary can change would let it make an honest recipient refuse an
// honest message. The layer's own kind, generation and key id are added by
// Seal and Open.
type Binding struct {
	// MainnetContext changes the authenticated context, while the key
	// generation and KID stay bound to the previously pinned network.
	MainnetContext bool
	Tag            ContextTag
	Network        domain.NetworkID
	Profile        domain.LayerProfileID
	From           domain.PeerIdentity
	To             domain.PeerIdentity
	Role           domain.LayerRole
	Ephemeral      InnerEphemeral
	Nonce          InnerNonce
}

func (b Binding) validate() error {
	switch {
	case !b.Tag.valid():
		return fmt.Errorf("%w: unknown context tag %q", ErrLayerBindingInvalid, string(b.Tag))
	case !b.Profile.Valid():
		return fmt.Errorf("%w: %w: %d", ErrLayerBindingInvalid, domain.ErrInvalidLayerProfile, uint8(b.Profile))
	case !validNetwork(b.Network) || (b.MainnetContext && (b.Network != domain.LegacyMainnetID || b.Tag != ContextTagDM)):
		return fmt.Errorf("%w: %w", ErrLayerBindingInvalid, domain.ErrInvalidNetworkID)
	case b.From.IsZero() || b.To.IsZero():
		return fmt.Errorf("%w: zero address", ErrLayerBindingInvalid)
	case !b.Role.Valid():
		return fmt.Errorf("%w: %w: %d", ErrLayerBindingInvalid, domain.ErrInvalidLayerRole, uint8(b.Role))
	default:
		return nil
	}
}

// validNetwork asks the one encoder of the network segment, so validation
// and encoding cannot accept different networks.
func validNetwork(network domain.NetworkID) bool {
	_, err := domain.AppendLayerNetworkID(nil, network)
	return err == nil
}

// buildContext encodes
//
//	H = tag ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ profile(1) ∥ layer_index(1) ∥ kind(1)
//	    ∥ from(20) ∥ to(20) ∥ role(1) ∥ gen(u64be) ∥ kid(32) ∥ ephemeral(32) ∥ nonce(12)
//
// layer_index is the zero-based position of kind in the profile. The layout
// is frozen: every stored ciphertext is opened with it.
func buildContext(b Binding, kind domain.LayerKind, gen domain.LayerGeneration, kid domain.LayerKeyID) ([]byte, error) {
	if err := b.validate(); err != nil {
		return nil, err
	}
	index, err := b.Profile.LayerIndex(kind)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerBindingInvalid, err)
	}
	h := append([]byte(b.Tag), 0x00)
	network := b.Network
	if b.MainnetContext {
		network = domain.MainnetID
	}
	h, err = domain.AppendLayerNetworkID(h, network)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrLayerBindingInvalid, err)
	}
	h = append(h, byte(b.Profile), index, byte(kind))
	h = append(h, b.From[:]...)
	h = append(h, b.To[:]...)
	h = append(h, byte(b.Role))
	h = binary.BigEndian.AppendUint64(h, uint64(gen))
	h = append(h, kid[:]...)
	h = append(h, b.Ephemeral[:]...)
	return append(h, b.Nonce[:]...), nil
}

// contextInfo is the HPKE info: SHA-256(H). A fixed 32-byte value instead
// of H itself, because RFC 9180 lets implementations bound the info length
// and a second implementation need not be this one.
func contextInfo(h []byte) []byte {
	sum := sha256.Sum256(h)
	return sum[:]
}
