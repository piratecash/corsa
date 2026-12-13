package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contactLayerRequirementRecorder applies the merge rules
// (contact_layer_requirement_rules.go) to the stored requirement: it reads
// which signal a verified record is, runs the matching rule inside the
// store's transaction and logs what deserves it. It decides nothing about a
// send; that is decideProtection's job, on the state this stores.
type contactLayerRequirementRecorder struct {
	store      ContactLayerRequirements
	clock      func() time.Time
	log        zerolog.Logger
	markEnded  *peerDoorbell
	downgraded *peerDoorbell
}

// contactLayerRequirementRecorderOpts collects what the recorder is built
// from; every field but MarkEnded and Downgraded is required.
type contactLayerRequirementRecorderOpts struct {
	Store ContactLayerRequirements
	// Clock is the time a merge is made at: the freshness of a negative
	// answer and the moment of the last check are measured against it.
	Clock func() time.Time
	Log   zerolog.Logger
	// MarkEnded is rung for a contact whose mark "classic until it has
	// keys" a record listing its key ended, once that is stored, so the
	// author is told. A recorder without it tells nobody.
	MarkEnded *peerDoorbell
	// Downgraded is rung for a contact a live answer without the layer
	// marked downgraded, once that is stored, so the layered messages
	// still sent to it are settled. A recorder without it tells nobody.
	Downgraded *peerDoorbell
}

func newContactLayerRequirementRecorder(opts contactLayerRequirementRecorderOpts) *contactLayerRequirementRecorder {
	return &contactLayerRequirementRecorder{store: opts.Store, clock: opts.Clock, log: opts.Log, markEnded: opts.MarkEnded, downgraded: opts.Downgraded}
}

// Load returns the stored requirement of key.
func (r *contactLayerRequirementRecorder) Load(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Load(ctx, key)
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: load the layer requirement of %s: %w", key.Peer, err)
	}
	return stored, nil
}

// layerRecordSignal is what a verified record says about one kind.
type layerRecordSignal uint8

const (
	// layerRecordPositive — the record lists keys of the kind.
	layerRecordPositive layerRecordSignal = iota + 1
	// layerRecordNegative — the contact's own node answered live with a
	// record that lists no key of the kind.
	layerRecordNegative
	// layerRecordSilent — anything else: a holder's record without the
	// kind, a damaged field. It says nothing either way.
	layerRecordSilent
)

func classifyLayerRecord(record domain.VerifiedRecordView, kind domain.LayerKind) layerRecordSignal {
	switch statement := record.LayerKeys.ForKind(kind).State(); {
	case statement == domain.LayerKindKeysListed:
		return layerRecordPositive
	case statement == domain.LayerKindKeysNone && record.LiveAnswer.Valid():
		return layerRecordNegative
	default:
		return layerRecordSilent
	}
}

// ApplyVerifiedRecord merges what a verified record of the contact says
// about key's kind, and returns the stored state after it. A record that
// says nothing is not written.
func (r *contactLayerRequirementRecorder) ApplyVerifiedRecord(ctx context.Context, key domain.ContactLayerRequirementKey, record domain.VerifiedRecordView) (domain.ContactLayerRequirement, error) {
	if record.Peer != key.Peer {
		return domain.ContactLayerRequirement{}, fmt.Errorf("%w: record of %s for %s", errLayerRecordOfAnotherContact, record.Peer, key.Peer)
	}
	switch classifyLayerRecord(record, key.Kind) {
	case layerRecordPositive:
		return r.applyPositive(ctx, key, record)
	case layerRecordNegative:
		return r.applyNegative(ctx, key, record)
	default:
		return r.store.Load(ctx, key)
	}
}

func (r *contactLayerRequirementRecorder) applyPositive(ctx context.Context, key domain.ContactLayerRequirementKey, record domain.VerifiedRecordView) (domain.ContactLayerRequirement, error) {
	now := r.clock()
	announcements := record.LayerKeys.ForKind(key.Kind).Keys()
	var merge layerSignalMerge
	var markEnded bool
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		var mergeErr error
		merge, mergeErr = mergePositiveLayerRecord(current, record.Seq, announcements, now)
		markEnded = current.ClassicUntilKeys && !merge.next.ClassicUntilKeys
		return merge.next, mergeErr
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: merge the layer record of %s: %w", key.Peer, err)
	}
	if markEnded {
		r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
			Uint64("record_seq", uint64(record.Seq)).Msg("layer_classic_until_keys_ended")
		r.markEnded.ring(key.Peer)
	}
	if merge.outcome == layerSignalKeyConflict {
		// Logged after the commit: the counter is the durable evidence, the
		// line is for whoever reads the log, and a line for a rolled-back
		// count would describe a state that never existed.
		for _, gen := range merge.conflicts {
			r.log.Warn().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
				Uint64("gen", uint64(gen)).Uint64("record_seq", uint64(record.Seq)).
				Uint32("conflicts", stored.KeyConflicts).Msg("layer_key_conflict")
		}
	}
	return stored, nil
}

func (r *contactLayerRequirementRecorder) applyNegative(ctx context.Context, key domain.ContactLayerRequirementKey, record domain.VerifiedRecordView) (domain.ContactLayerRequirement, error) {
	now := r.clock()
	signal := domain.NegativeLayerSignal{Seq: record.Seq, At: record.LiveAnswer.Time()}
	var merge layerSignalMerge
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		merge = mergeNegativeLayerAnswer(current, signal, now)
		return merge.next, nil
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: merge the live answer of %s: %w", key.Peer, err)
	}
	if downgradedAt, downgraded := stored.Downgraded.Get(); downgraded && merge.outcome == layerSignalApplied {
		r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
			Uint64("record_seq", uint64(record.Seq)).Uint64("downgraded_seq", uint64(downgradedAt)).Msg("layer_contact_downgraded")
		r.downgraded.ring(key.Peer)
	}
	return stored, nil
}

// CacheLayerKey stores key as the contact's key of the best pinned
// generation. It is refused, and nothing stored, unless SHA-256(ek) is the
// pinned id of exactly that generation.
func (r *contactLayerRequirementRecorder) CacheLayerKey(ctx context.Context, key domain.ContactLayerRequirementKey, layerKey domain.LayerPublicKey) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		return cacheVerifiedLayerKey(current, layerKey)
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: cache the layer key of %s: %w", key.Peer, err)
	}
	return stored, nil
}

// ReleaseRequirement is the user's explicit release of the requirement,
// atSeq being the seq of the contact's best record the user saw. Releasing
// a kind that is not required changes nothing.
func (r *contactLayerRequirementRecorder) ReleaseRequirement(ctx context.Context, key domain.ContactLayerRequirementKey, atSeq domain.IdentityRecordSeq) (domain.ContactLayerRequirement, error) {
	var released bool
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		var next domain.ContactLayerRequirement
		next, released = releaseLayerRequirement(current, atSeq)
		return next, nil
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: release the layer requirement of %s: %w", key.Peer, err)
	}
	if releasedAt, ok := stored.Standing.Released(); ok && released {
		r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
			Uint64("released_seq", uint64(releasedAt)).Msg("layer_requirement_released")
	}
	return stored, nil
}

// ReleasePreviewedRequirement is the user's explicit release of the
// requirement they were shown a preview of: refused with
// domain.ErrLayerReleasePreviewStale when the stored state is no longer the
// one token names, and with domain.ErrContactLayerNotRequired when there is
// no requirement; nothing is written then.
func (r *contactLayerRequirementRecorder) ReleasePreviewedRequirement(ctx context.Context, key domain.ContactLayerRequirementKey, token domain.LayerReleaseToken) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		return releasePreviewed(current, token)
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: release the layer requirement of %s: %w", key.Peer, err)
	}
	if releasedAt, ok := stored.Standing.Released(); ok {
		r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
			Uint64("released_seq", uint64(releasedAt)).Msg("layer_requirement_released")
	}
	return stored, nil
}

// MarkClassicUntilKeys stores the user's mark "classic until it has keys".
// A contact whose kind is required is refused with
// domain.ErrContactLayerRequired and nothing is stored.
func (r *contactLayerRequirementRecorder) MarkClassicUntilKeys(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Update(ctx, key, withClassicMark)
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: mark %s classic until it has keys: %w", key.Peer, err)
	}
	// Logged because it lowers the protection of every later message to
	// the contact: whoever reads the log must see when and for whom.
	r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).Msg("layer_classic_until_keys_marked")
	return stored, nil
}

// ClearClassicUntilKeys takes the user's mark back.
func (r *contactLayerRequirementRecorder) ClearClassicUntilKeys(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		return withoutClassicMark(current), nil
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: clear the classic-until-keys mark of %s: %w", key.Peer, err)
	}
	r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).Msg("layer_classic_until_keys_cleared")
	return stored, nil
}

// MarkDowngradedByUnreadableNotice stores that the contact downgraded: its
// authenticated decrypt_failed without an outer-layer outcome named one of
// the author's layered messages, which only a build without the layer sends.
// The log line names that source, so it reads apart from a downgrade a live
// answer of the contact's node set.
func (r *contactLayerRequirementRecorder) MarkDowngradedByUnreadableNotice(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	stored, err := r.store.Update(ctx, key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		return downgradeOnUnreadableNotice(current), nil
	})
	if err != nil {
		return domain.ContactLayerRequirement{}, fmt.Errorf("service: mark %s downgraded: %w", key.Peer, err)
	}
	downgradedAt, _ := stored.Downgraded.Get()
	r.log.Info().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
		Uint64("downgraded_seq", uint64(downgradedAt)).Str("source", "decrypt_failed").Msg("layer_contact_downgraded")
	return stored, nil
}
