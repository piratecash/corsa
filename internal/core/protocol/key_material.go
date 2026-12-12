package protocol

import (
	"bytes"
	"crypto/mlkem"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// key_material.go is the payload codec of the key_material datagram
// (docs/protocol/layered-encryption.md §17): one dtype, two directions.
//
//	request:  v(1) ∥ op(1)=1 ∥ kind(1) ∥ gen(8) ∥ zero padding
//	response: v(1) ∥ op(1)=2 ∥ kind(1) ∥ gen(8) ∥ ek
//
// Both directions of one kind have the same fixed length, so a request
// cannot be used to make a node send more bytes than it received. The
// payload carries no address and no signature: the label of the datagram
// header binds the answer to the question, and the key id from the owner's
// signed record is what makes the unsigned key trustworthy.

// KeyMaterialVersion is the only payload version this build reads or
// writes; it is also the schema version the datagram registry declares.
const KeyMaterialVersion = 1

// keyMaterialHeaderLen is v ∥ op ∥ kind ∥ gen.
const keyMaterialHeaderLen = 1 + 1 + 1 + 8

// keyMaterialOp is the direction byte. It is checked against the direction
// the caller parses, never trusted to pick one.
type keyMaterialOp uint8

const (
	keyMaterialOpRequest  keyMaterialOp = 1
	keyMaterialOpResponse keyMaterialOp = 2
)

// Parse failures are sentinels; a handler branches on the type, never on the
// text.
var (
	// ErrKeyMaterialMalformed covers the layout: a length that is not the
	// exact length of the kind, a non-zero request padding, an encapsulation
	// key of the wrong size.
	ErrKeyMaterialMalformed = errors.New("key_material: malformed payload")
	// ErrKeyMaterialVersionUnsupported marks a payload version this build
	// does not read.
	ErrKeyMaterialVersionUnsupported = errors.New("key_material: unsupported payload version")
	// ErrKeyMaterialOpMismatch marks an op byte that is not the direction
	// being parsed.
	ErrKeyMaterialOpMismatch = errors.New("key_material: op does not match the direction")
	// ErrKeyMaterialKindUnsupported marks a kind that has no key served by
	// key_material.
	ErrKeyMaterialKindUnsupported = errors.New("key_material: layer kind has no served key")
)

// keyMaterialEKLen is the encapsulation key length of each kind the
// exchange serves; the payload length of both directions follows from it.
func keyMaterialEKLen(kind domain.LayerKind) (int, error) {
	switch kind {
	case domain.LayerKindMLKEM768:
		return mlkem.EncapsulationKeySize768, nil
	default:
		return 0, fmt.Errorf("%w: %s", ErrKeyMaterialKindUnsupported, kind)
	}
}

// KeyMaterialPayloadLen returns the fixed payload length of both directions
// for kind.
func KeyMaterialPayloadLen(kind domain.LayerKind) (int, error) {
	ekLen, err := keyMaterialEKLen(kind)
	if err != nil {
		return 0, err
	}
	return keyMaterialHeaderLen + ekLen, nil
}

// keyMaterialHeader is the parsed common prefix of both directions.
type keyMaterialHeader struct {
	kind domain.LayerKind
	gen  domain.LayerGeneration
}

// appendKeyMaterialHeader writes v ∥ op ∥ kind ∥ gen after checking what
// every receiver will check, so this node never emits a payload its peers
// must refuse.
func appendKeyMaterialHeader(dst []byte, op keyMaterialOp, kind domain.LayerKind, gen domain.LayerGeneration) ([]byte, error) {
	if _, err := keyMaterialEKLen(kind); err != nil {
		return nil, err
	}
	if err := gen.RequireSupported(); err != nil {
		return nil, err
	}
	dst = append(dst, KeyMaterialVersion, byte(op), byte(kind))
	return binary.BigEndian.AppendUint64(dst, uint64(gen)), nil
}

// parseKeyMaterialHeader checks, in order: the version, the direction, the
// kind, the exact length of that kind, and the generation. The length is
// checked against the kind rather than against a constant, because the kind
// is what fixes it.
func parseKeyMaterialHeader(payload []byte, op keyMaterialOp) (keyMaterialHeader, error) {
	if len(payload) < keyMaterialHeaderLen {
		return keyMaterialHeader{}, fmt.Errorf("%w: %d bytes is shorter than the header", ErrKeyMaterialMalformed, len(payload))
	}
	if payload[0] != KeyMaterialVersion {
		return keyMaterialHeader{}, fmt.Errorf("%w: v=%d", ErrKeyMaterialVersionUnsupported, payload[0])
	}
	if keyMaterialOp(payload[1]) != op {
		return keyMaterialHeader{}, fmt.Errorf("%w: op=%d, want %d", ErrKeyMaterialOpMismatch, payload[1], op)
	}
	kind := domain.LayerKind(payload[2])
	want, err := KeyMaterialPayloadLen(kind)
	if err != nil {
		return keyMaterialHeader{}, err
	}
	if len(payload) != want {
		return keyMaterialHeader{}, fmt.Errorf("%w: %d bytes, want %d for %s", ErrKeyMaterialMalformed, len(payload), want, kind)
	}
	gen := domain.LayerGeneration(binary.BigEndian.Uint64(payload[3:keyMaterialHeaderLen]))
	if err := gen.RequireSupported(); err != nil {
		return keyMaterialHeader{}, err
	}
	return keyMaterialHeader{kind: kind, gen: gen}, nil
}

// ---------------------------------------------------------------------------
// Request
// ---------------------------------------------------------------------------

// KeyMaterialRequest asks the datagram's destination for its encapsulation
// key of one kind and generation.
type KeyMaterialRequest struct {
	Kind domain.LayerKind
	Gen  domain.LayerGeneration
}

// MarshalBinary encodes the request, padded with zeros to the length of the
// answer it asks for.
func (r KeyMaterialRequest) MarshalBinary() ([]byte, error) {
	length, err := KeyMaterialPayloadLen(r.Kind)
	if err != nil {
		return nil, err
	}
	out, err := appendKeyMaterialHeader(make([]byte, 0, length), keyMaterialOpRequest, r.Kind, r.Gen)
	if err != nil {
		return nil, err
	}
	return append(out, make([]byte, length-len(out))...), nil
}

// UnmarshalBinary decodes a request: the common header for op = request and
// an all-zero padding. The receiver is left untouched on failure.
func (r *KeyMaterialRequest) UnmarshalBinary(payload []byte) error {
	header, err := parseKeyMaterialHeader(payload, keyMaterialOpRequest)
	if err != nil {
		return err
	}
	padding := payload[keyMaterialHeaderLen:]
	if !bytes.Equal(padding, make([]byte, len(padding))) {
		return fmt.Errorf("%w: request padding is not zero", ErrKeyMaterialMalformed)
	}
	*r = KeyMaterialRequest{Kind: header.kind, Gen: header.gen}
	return nil
}

// ---------------------------------------------------------------------------
// Response
// ---------------------------------------------------------------------------

// KeyMaterialResponse carries one encapsulation key. Its KID is computed
// from the key on decoding, never read from the wire: whether the key is the
// one a record announced is the receiver's comparison of that KID.
type KeyMaterialResponse struct {
	Key domain.LayerPublicKey
}

// MarshalBinary encodes the response. The key must be a valid key of a
// served kind with an encapsulation key of exactly that kind's size.
func (r KeyMaterialResponse) MarshalBinary() ([]byte, error) {
	if err := r.Key.Validate(); err != nil {
		return nil, err
	}
	ekLen, err := keyMaterialEKLen(r.Key.Kind)
	if err != nil {
		return nil, err
	}
	if len(r.Key.EK) != ekLen {
		return nil, fmt.Errorf("%w: encapsulation key is %d bytes, want %d", ErrKeyMaterialMalformed, len(r.Key.EK), ekLen)
	}
	out, err := appendKeyMaterialHeader(make([]byte, 0, keyMaterialHeaderLen+ekLen), keyMaterialOpResponse, r.Key.Kind, r.Key.Gen)
	if err != nil {
		return nil, err
	}
	return append(out, r.Key.EK...), nil
}

// UnmarshalBinary decodes a response: the common header for op = response
// and the encapsulation key, copied out of the payload. The receiver is left
// untouched on failure.
func (r *KeyMaterialResponse) UnmarshalBinary(payload []byte) error {
	header, err := parseKeyMaterialHeader(payload, keyMaterialOpResponse)
	if err != nil {
		return err
	}
	key, err := domain.NewLayerPublicKey(header.kind, header.gen, payload[keyMaterialHeaderLen:])
	if err != nil {
		return err
	}
	*r = KeyMaterialResponse{Key: key}
	return nil
}
