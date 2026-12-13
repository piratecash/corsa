package domain

import (
	"encoding/hex"
	"errors"
	"fmt"
)

// layer_release.go names the author's explicit release of a contact's
// post-quantum requirement, in two steps: a preview of the state the
// release would act on, and a confirmation of exactly that state.

var (
	// ErrInvalidLayerReleaseToken marks text that is not a release token.
	ErrInvalidLayerReleaseToken = errors.New("domain: invalid layer release token")
	// ErrContactLayerNotRequired: the contact's layer is not required, so
	// there is no requirement to release.
	ErrContactLayerNotRequired = errors.New("domain: the contact's post-quantum layer is not required")
	// ErrLayerReleasePreviewStale: the contact's state changed after the
	// preview the confirmation names — a newer record, another key
	// conflict — so the author has not seen what the release would act on.
	ErrLayerReleasePreviewStale = errors.New("domain: the contact's state changed since the release was previewed")
)

// layerReleaseTokenBytes is the length of the digest a token carries.
const layerReleaseTokenBytes = 32

// LayerReleaseToken names the contact state one release preview showed: a
// digest of it, as lowercase hex. It is not a secret — anyone who may
// preview gets it — and it only lets the confirmation prove that the state
// it acts on is the one the author was shown.
type LayerReleaseToken string

// NewLayerReleaseToken is the token of a digest.
func NewLayerReleaseToken(digest [layerReleaseTokenBytes]byte) LayerReleaseToken {
	return LayerReleaseToken(hex.EncodeToString(digest[:]))
}

// ParseLayerReleaseToken accepts exactly the text NewLayerReleaseToken
// produces.
func ParseLayerReleaseToken(text string) (LayerReleaseToken, error) {
	raw, err := hex.DecodeString(text)
	if err != nil || len(raw) != layerReleaseTokenBytes || hex.EncodeToString(raw) != text {
		return "", fmt.Errorf("%w: want %d lowercase hex characters", ErrInvalidLayerReleaseToken, 2*layerReleaseTokenBytes)
	}
	return LayerReleaseToken(text), nil
}

// String returns the token text.
func (t LayerReleaseToken) String() string { return string(t) }

// MarshalText refuses a value that is not a token.
func (t LayerReleaseToken) MarshalText() ([]byte, error) {
	if _, err := ParseLayerReleaseToken(string(t)); err != nil {
		return nil, err
	}
	return []byte(t), nil
}

// UnmarshalText accepts exactly the texts MarshalText produces. The
// receiver is left untouched on failure.
func (t *LayerReleaseToken) UnmarshalText(text []byte) error {
	token, err := ParseLayerReleaseToken(string(text))
	if err != nil {
		return err
	}
	*t = token
	return nil
}

// LayerReleasePreview is what the author is shown before releasing a
// contact's requirement.
type LayerReleasePreview struct {
	Peer PeerIdentity
	// RequiredSince is the record the layer has been required since.
	RequiredSince IdentityRecordSeq
	// KeyVerified says a key of the contact is pinned from a verified
	// record; the release keeps it.
	KeyVerified bool
	// KeyConflicts is the contact's key-conflict count; the release keeps
	// it.
	KeyConflicts uint32
	// Token names this state for the confirmation.
	Token LayerReleaseToken
}
