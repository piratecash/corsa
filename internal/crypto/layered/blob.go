package layered

import (
	"crypto/mlkem"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/domain"
)

// ErrLayerBlobInvalid marks data that is not a well-formed outer-layer blob
// of the expected profile: wrong prefix, non-canonical base64url, wrong
// length, a kind that is not the profile's outer layer, or a generation
// outside what this build reads. The domain sentinel of the offending field
// is wrapped alongside when there is one.
var ErrLayerBlobInvalid = errors.New("layered: invalid layer blob")

const (
	blobHeaderSize = 1 + 8 // kind ∥ gen(u64be)
	// mlkem768EncSize is the ML-KEM-768 ciphertext, carried as the HPKE
	// enc.
	mlkem768EncSize = mlkem.CiphertextSize768
	// aeadTagSize is the AES-256-GCM tag the HPKE seal appends.
	aeadTagSize = 16

	// BlobOverhead is what the kind-1 outer layer of profile 1 adds to the
	// inner ciphertext before base64url and the profile prefix:
	// 1 + 8 + 1088 + 16 = 1113. It is the constant form of
	// blobOverhead(LayerKindMLKEM768), for size budgets computed at compile
	// time; a test keeps the two equal.
	BlobOverhead = blobHeaderSize + mlkem768EncSize + aeadTagSize
)

// outerEncSize is the length of the HPKE enc of an outer layer kind. The
// parser slices enc by it, so a new outer kind with another KEM gets its own
// entry here rather than a second hard-coded length.
func outerEncSize(kind domain.LayerKind) (int, error) {
	switch kind {
	case domain.LayerKindMLKEM768:
		return mlkem768EncSize, nil
	default:
		return 0, fmt.Errorf("%w: %s has no outer-layer encapsulation", domain.ErrInvalidLayerKind, kind)
	}
}

// blobOverhead is the fixed part of a blob of kind: header, enc and tag.
func blobOverhead(kind domain.LayerKind) (int, error) {
	encSize, err := outerEncSize(kind)
	if err != nil {
		return 0, err
	}
	return blobHeaderSize + encSize + aeadTagSize, nil
}

// blobEncoding is the only accepted text encoding. Strict refuses non-zero
// trailing bits; the decoder still skips '\r' and '\n', which parseBlob
// catches by comparing lengths.
var blobEncoding = base64.RawURLEncoding.Strict()

// blob is a parsed outer layer: kind ∥ gen ∥ enc ∥ outer.
type blob struct {
	kind  domain.LayerKind
	gen   domain.LayerGeneration
	enc   []byte
	outer []byte
}

// CheckGeneration checks the public header after the caller has verified
// and removed the signed format marker. This lets a relay check both
// copies without opening either or decoding the full ciphertext. Open
// still validates the entire blob before using it.
func CheckGeneration(profile domain.LayerProfileID, payload string, want domain.LayerGeneration) error {
	n := blobEncoding.EncodedLen(blobHeaderSize)
	if len(payload) < n {
		return ErrLayerBlobInvalid
	}
	header, err := blobEncoding.DecodeString(payload[:n])
	if err != nil || len(header) != blobHeaderSize {
		return ErrLayerBlobInvalid
	}
	_, gen, err := parseBlobHeader(profile, header)
	if err != nil || gen != want {
		return ErrLayerBlobInvalid
	}
	return nil
}

// parseBlob accepts exactly the encoding encode produces for profile.
func parseBlob(profile domain.LayerProfileID, data string) (blob, error) {
	prefix, err := profile.WirePrefix()
	if err != nil {
		return blob{}, fmt.Errorf("%w: %w", ErrLayerBlobInvalid, err)
	}
	payload, ok := strings.CutPrefix(data, prefix)
	if !ok {
		return blob{}, fmt.Errorf("%w: missing %q prefix", ErrLayerBlobInvalid, prefix)
	}
	raw, err := blobEncoding.DecodeString(payload)
	if err != nil {
		return blob{}, fmt.Errorf("%w: %w", ErrLayerBlobInvalid, err)
	}
	// A skipped line break leaves the text longer than the canonical
	// encoding of what it decoded to.
	if len(payload) != blobEncoding.EncodedLen(len(raw)) {
		return blob{}, fmt.Errorf("%w: non-canonical base64url", ErrLayerBlobInvalid)
	}
	if len(raw) < blobHeaderSize {
		return blob{}, fmt.Errorf("%w: %d bytes, shorter than the header", ErrLayerBlobInvalid, len(raw))
	}
	kind, gen, err := parseBlobHeader(profile, raw)
	if err != nil {
		return blob{}, fmt.Errorf("%w: %w", ErrLayerBlobInvalid, err)
	}
	overhead, err := blobOverhead(kind)
	if err != nil {
		return blob{}, fmt.Errorf("%w: %w", ErrLayerBlobInvalid, err)
	}
	if len(raw) < overhead {
		return blob{}, fmt.Errorf("%w: %d bytes, minimum %d", ErrLayerBlobInvalid, len(raw), overhead)
	}
	encEnd := overhead - aeadTagSize
	return blob{
		kind:  kind,
		gen:   gen,
		enc:   raw[blobHeaderSize:encEnd],
		outer: raw[encEnd:],
	}, nil
}

// parseBlobHeader refuses, before any key is derived, a kind that is not the
// profile's outer layer and a generation this build does not read.
func parseBlobHeader(profile domain.LayerProfileID, raw []byte) (domain.LayerKind, domain.LayerGeneration, error) {
	kind, err := domain.ParseLayerKind(raw[0])
	if err != nil {
		return 0, 0, err
	}
	outerKind, err := profile.OuterKind()
	if err != nil {
		return 0, 0, err
	}
	if kind != outerKind {
		return 0, 0, fmt.Errorf("kind %s is not the outer layer of profile %d", kind, uint8(profile))
	}
	gen := domain.LayerGeneration(binary.BigEndian.Uint64(raw[1:blobHeaderSize]))
	if err := gen.RequireSupported(); err != nil {
		return 0, 0, err
	}
	return kind, gen, nil
}

// encode renders the blob as prefix ∥ base64url-without-padding(kind ∥ gen ∥ enc ∥ outer).
func (b blob) encode(profile domain.LayerProfileID) (string, error) {
	prefix, err := profile.WirePrefix()
	if err != nil {
		return "", err
	}
	raw := make([]byte, 0, blobHeaderSize+len(b.enc)+len(b.outer))
	raw = append(raw, byte(b.kind))
	raw = binary.BigEndian.AppendUint64(raw, uint64(b.gen))
	raw = append(raw, b.enc...)
	raw = append(raw, b.outer...)
	return prefix + blobEncoding.EncodeToString(raw), nil
}
