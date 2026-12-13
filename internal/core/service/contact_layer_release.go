package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_release.go is the author's release of a contact's
// post-quantum requirement in two steps: a preview of the state the release
// acts on, and a confirmation of exactly that state. The two are tied by a
// digest of the state rather than by anything kept between them, so a
// confirmation after a restart, or from another surface, is checked the
// same way, and one that comes after the state moved — a newer record,
// another key conflict — is refused instead of releasing what the author
// has not seen.

// layerReleaseTokenDomain separates the release digest from any other
// digest of the same fields.
const layerReleaseTokenDomain = "corsa/contact-layer-release/v1"

// layerReleaseTokenOf is the digest of everything the preview shows and the
// release acts on.
func layerReleaseTokenOf(requirement domain.ContactLayerRequirement) domain.LayerReleaseToken {
	digest := sha256.New()
	writeField := func(field string) {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		digest.Write(length[:])
		digest.Write([]byte(field))
	}
	writeField(layerReleaseTokenDomain)
	writeField(requirement.Key.Network.String())
	writeField(requirement.Key.Self.String())
	writeField(requirement.Key.Peer.String())
	writeField(requirement.Key.Kind.String())
	seq, _ := requirement.Standing.Required()
	gen, kid, pinned := requirement.BestPinned()
	downgraded, _ := requirement.Downgraded.Get()
	writeField(fmt.Sprintf("required=%d pinned=%t gen=%d kid=%x conflicts=%d downgraded=%t:%d",
		seq, pinned, gen, kid, requirement.KeyConflicts, requirement.Downgraded.Present(), downgraded))
	var sum [sha256.Size]byte
	copy(sum[:], digest.Sum(nil))
	return domain.NewLayerReleaseToken(sum)
}

// layerReleasePreviewOf is the preview of a required contact's state.
func layerReleasePreviewOf(requirement domain.ContactLayerRequirement) (domain.LayerReleasePreview, error) {
	seq, required := requirement.Standing.Required()
	if !required {
		return domain.LayerReleasePreview{}, fmt.Errorf("%w: %s", domain.ErrContactLayerNotRequired, requirement.Key.Peer)
	}
	_, _, pinned := requirement.BestPinned()
	return domain.LayerReleasePreview{
		Peer: requirement.Key.Peer, RequiredSince: seq, KeyVerified: pinned,
		KeyConflicts: requirement.KeyConflicts, Token: layerReleaseTokenOf(requirement),
	}, nil
}

// releasePreviewed releases the requirement of current when it is still
// the state token names.
func releasePreviewed(current domain.ContactLayerRequirement, token domain.LayerReleaseToken) (domain.ContactLayerRequirement, error) {
	preview, err := layerReleasePreviewOf(current)
	if err != nil {
		return current, err
	}
	if preview.Token != token {
		return current, fmt.Errorf("%w: %s", domain.ErrLayerReleasePreviewStale, current.Key.Peer)
	}
	next, _ := releaseLayerRequirement(current, preview.RequiredSince)
	return next, nil
}

// previewLayerRelease reads what releasing peer's requirement would act on.
func (p *DMProtection) previewLayerRelease(ctx context.Context, peer domain.PeerIdentity) (domain.LayerReleasePreview, error) {
	key, err := p.requirementKey(peer)
	if err != nil {
		return domain.LayerReleasePreview{}, err
	}
	requirement, err := p.resolution.recorder.Load(ctx, key)
	if err != nil {
		return domain.LayerReleasePreview{}, err
	}
	return layerReleasePreviewOf(requirement)
}

// confirmLayerRelease releases peer's requirement if it is still the state
// the preview named token for; the check and the release are one update of
// the store.
func (p *DMProtection) confirmLayerRelease(ctx context.Context, peer domain.PeerIdentity, token domain.LayerReleaseToken) error {
	key, err := p.requirementKey(peer)
	if err != nil {
		return err
	}
	_, err = p.resolution.recorder.ReleasePreviewedRequirement(ctx, key, token)
	return err
}
