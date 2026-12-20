package service

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_requirement_rules.go holds the merge rules of a contact's
// layer requirement (docs/protocol/layered-encryption.md, "Contact layer
// requirement"). They are pure: each takes the stored state and one signal
// and returns the state to store. The recorder applies them inside the
// store's transaction, so a rule always decides from what is stored.
//
//   - A positive record (a verified record listing the kind, from any
//     holder) makes the kind required, raises the seq of the requirement,
//     pins each listed key id once, clears the user's classic-until-keys
//     mark once the kind is required, and clears a downgrade only with a seq
//     above it.
//   - The classic-until-keys mark is the user's to set and take back; it is
//     refused while the kind is required, where it would not act.
//   - A record that names another id for a pinned generation changes
//     nothing but the conflict counter.
//   - A live negative answer (the contact's own node, without the kind)
//     counts only while fresh and not older than the best known seq. It is
//     kept with its seq and time, and above the seq of the requirement it
//     is the contact downgrading — a state no time clears.
//   - An authenticated decrypt_failed without an outer-layer outcome about a
//     layered message is the contact downgrading too, at the best seq known.
//   - Nothing but the user's explicit release removes the requirement.

// negativeLayerAnswerFreshness is how long a live answer without the kind
// counts. Past it the answer says nothing: the contact may have upgraded
// since, and an old "no" must not keep a message classic.
const negativeLayerAnswerFreshness = 24 * time.Hour

var (
	errLayerKeyNotPinned           = errors.New("service: the layer key is not the pinned key of the best generation")
	errLayerRecordOfAnotherContact = errors.New("service: the record is not the contact's")
	errLayerAnnouncementOfAnother  = errors.New("service: the announcement is of another layer kind")
)

// layerSignalOutcome is what one merge did with its signal.
type layerSignalOutcome uint8

const (
	// layerSignalApplied — the signal was merged.
	layerSignalApplied layerSignalOutcome = iota + 1
	// layerSignalKeyConflict — the record named another id for a pinned
	// generation; only the conflict counter changed.
	layerSignalKeyConflict
	// layerSignalStale — the live answer is older than the freshness
	// window; nothing changed.
	layerSignalStale
	// layerSignalOutdated — the live answer's record is older than the
	// best known one; nothing changed.
	layerSignalOutdated
)

var layerSignalOutcomeNames = map[layerSignalOutcome]string{
	layerSignalApplied:     "applied",
	layerSignalKeyConflict: "key_conflict",
	layerSignalStale:       "stale",
	layerSignalOutdated:    "outdated",
}

func (o layerSignalOutcome) String() string {
	if name, ok := layerSignalOutcomeNames[o]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(o))
}

// layerSignalMerge is the state a merge returns and what it did.
type layerSignalMerge struct {
	next    domain.ContactLayerRequirement
	outcome layerSignalOutcome
	// conflicts are the generations a conflicting record named another id
	// for; empty unless the outcome is layerSignalKeyConflict.
	conflicts []domain.LayerGeneration
}

// mergePositiveLayerRecord merges a verified record of seq listing the
// announcements of the requirement's kind.
func mergePositiveLayerRecord(current domain.ContactLayerRequirement, seq domain.IdentityRecordSeq, announcements []domain.LayerKeyAnnouncement, now time.Time) (layerSignalMerge, error) {
	pins, conflicts, err := pinAnnouncements(current, announcements)
	if err != nil {
		return layerSignalMerge{}, err
	}
	if len(conflicts) > 0 {
		next := current
		next.KeyConflicts = saturatingIncrement(current.KeyConflicts)
		return layerSignalMerge{next: next, outcome: layerSignalKeyConflict, conflicts: conflicts}, nil
	}

	next := current
	next.Pins = pins
	next.Standing = standingAfterPositive(current.Standing, seq)
	if downgradedAt, downgraded := current.Downgraded.Get(); downgraded && seq > downgradedAt {
		next.Downgraded = domain.None[domain.IdentityRecordSeq]()
	}
	if _, required := next.Standing.Required(); required {
		// The mark holds until the contact has keys; a record a release
		// already covered requires nothing, so it does not end the mark the
		// user set after releasing.
		next.ClassicUntilKeys = false
	}
	if _, usable := verifiedCachedKey(next).Get(); !usable {
		// A key cached for a generation that is no longer the best pinned
		// one is not the key to seal to.
		next.CachedKey = domain.None[domain.LayerPublicKey]()
	}
	next.CheckedAt = domain.TimeOf(now)
	return layerSignalMerge{next: next, outcome: layerSignalApplied}, nil
}

// pinAnnouncements pins every announcement of the record. A conflict for any
// generation makes the whole record suspect: the pins it would have added
// are returned unused, so a forged record pins nothing.
func pinAnnouncements(current domain.ContactLayerRequirement, announcements []domain.LayerKeyAnnouncement) (domain.LayerKeyPins, []domain.LayerGeneration, error) {
	pins := current.Pins
	var conflicts []domain.LayerGeneration
	for _, announcement := range announcements {
		if err := announcement.Validate(); err != nil {
			return domain.LayerKeyPins{}, nil, err
		}
		if announcement.Kind != current.Key.Kind {
			return domain.LayerKeyPins{}, nil, fmt.Errorf("%w: %s, not %s", errLayerAnnouncementOfAnother, announcement.Kind, current.Key.Kind)
		}
		next, outcome, err := pins.With(announcement.Gen, announcement.KID)
		if err != nil {
			return domain.LayerKeyPins{}, nil, err
		}
		if outcome == domain.LayerKeyPinConflict {
			conflicts = append(conflicts, announcement.Gen)
			continue
		}
		pins = next
	}
	slices.Sort(conflicts)
	return pins, conflicts, nil
}

// standingAfterPositive: a requirement only grows; a released one comes
// back only with a seq above the release.
func standingAfterPositive(standing domain.LayerRequirementStanding, seq domain.IdentityRecordSeq) domain.LayerRequirementStanding {
	requiredSeq, required := standing.Required()
	releasedSeq, released := standing.Released()
	switch {
	case required:
		return domain.LayerRequiredSince(max(requiredSeq, seq))
	case released && seq <= releasedSeq:
		return standing
	default:
		return domain.LayerRequiredSince(seq)
	}
}

// mergeNegativeLayerAnswer merges a live answer of the contact's own node
// whose record has no element of the kind.
func mergeNegativeLayerAnswer(current domain.ContactLayerRequirement, signal domain.NegativeLayerSignal, now time.Time) layerSignalMerge {
	best, known := bestKnownSeq(current).Get()
	switch {
	case !negativeAnswerFresh(signal, now):
		return layerSignalMerge{next: current, outcome: layerSignalStale}
	case known && signal.Seq < best:
		return layerSignalMerge{next: current, outcome: layerSignalOutdated}
	}
	next := current
	next.LastNegative = domain.Some(signal)
	if requiredSeq, required := current.Standing.Required(); required && signal.Seq > requiredSeq {
		downgradedAt, _ := current.Downgraded.Get()
		next.Downgraded = domain.Some(max(downgradedAt, signal.Seq))
	}
	next.CheckedAt = domain.TimeOf(now)
	return layerSignalMerge{next: next, outcome: layerSignalApplied}
}

// negativeAnswerFresh: the answer arrived within the freshness window and
// not after now.
func negativeAnswerFresh(signal domain.NegativeLayerSignal, now time.Time) bool {
	age := now.Sub(signal.At)
	return age >= 0 && age <= negativeLayerAnswerFreshness
}

// bestKnownSeq is the highest record seq the state refers to.
func bestKnownSeq(r domain.ContactLayerRequirement) domain.Optional[domain.IdentityRecordSeq] {
	known := domain.None[domain.IdentityRecordSeq]()
	consider := func(seq domain.IdentityRecordSeq, present bool) {
		if best, has := known.Get(); present && (!has || seq > best) {
			known = domain.Some(seq)
		}
	}
	consider(r.Standing.Required())
	consider(r.Standing.Released())
	consider(r.Downgraded.Get())
	if signal, present := r.LastNegative.Get(); present {
		consider(signal.Seq, true)
	}
	return known
}

// cacheVerifiedLayerKey caches key as the key of the best pinned
// generation. It is refused unless SHA-256 of its bytes is the id pinned
// for exactly that generation.
func cacheVerifiedLayerKey(current domain.ContactLayerRequirement, key domain.LayerPublicKey) (domain.ContactLayerRequirement, error) {
	next := current
	next.CachedKey = domain.Some(key)
	if _, usable := verifiedCachedKey(next).Get(); !usable {
		return domain.ContactLayerRequirement{}, fmt.Errorf("%w: generation %d of %s", errLayerKeyNotPinned, uint64(key.Gen), current.Key.Peer)
	}
	return next, nil
}

// verifiedCachedKey returns the cached key only when it is still the key of
// the best pinned generation: its kind is the requirement's, it validates,
// and SHA-256 of its bytes is that generation's pin. It is asked before
// every use, not only when the key is stored.
func verifiedCachedKey(r domain.ContactLayerRequirement) domain.Optional[domain.LayerPublicKey] {
	cached, present := r.CachedKey.Get()
	gen, kid, pinned := r.BestPinned()
	if !present || !pinned || (r.Key.Network == domain.MainnetID && gen != domain.MainnetLayerGeneration) || cached.Kind != r.Key.Kind || cached.Gen != gen || cached.Validate() != nil || domain.LayerKeyIDOf(cached.EK) != kid {
		return domain.None[domain.LayerPublicKey]()
	}
	return domain.Some(cached)
}

// releaseLayerRequirement is the user's explicit release: the kind is no
// longer required, and the release remembers the best seq known so that
// only a newer record with the kind requires it again. Pins, the conflict
// counter and the cached key stay. The bool is false when the kind was not
// required and nothing changed.
func releaseLayerRequirement(current domain.ContactLayerRequirement, atSeq domain.IdentityRecordSeq) (domain.ContactLayerRequirement, bool) {
	if _, required := current.Standing.Required(); !required {
		return current, false
	}
	best, _ := bestKnownSeq(current).Get()
	next := current
	next.Standing = domain.LayerRequirementReleasedAt(max(best, atSeq))
	return next, true
}

func saturatingIncrement(count uint32) uint32 {
	if count == math.MaxUint32 {
		return count
	}
	return count + 1
}

// withClassicMark is the user's mark "classic until it has keys". It is
// refused for a contact whose kind is required: the mark acts only while the
// kind is not required, and storing it there would be a setting that
// silently does nothing.
func withClassicMark(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
	if _, required := current.Standing.Required(); required {
		return current, fmt.Errorf("%w: %s", domain.ErrContactLayerRequired, current.Key.Peer)
	}
	next := current
	next.ClassicUntilKeys = true
	return next, nil
}

// withoutClassicMark takes the user's mark back.
func withoutClassicMark(current domain.ContactLayerRequirement) domain.ContactLayerRequirement {
	next := current
	next.ClassicUntilKeys = false
	return next
}

// downgradeOnUnreadableNotice is the contact's authenticated decrypt_failed
// without an outer-layer outcome about a layered message: its build cannot
// read the layer, which is the contact downgrading. The downgrade is kept at
// the best seq known when the notice came — the notice names no record of
// its own — so the record that required the layer, or an older copy of it,
// does not clear it; a record with the kind and a higher seq does. With no
// seq known at all it is kept at zero, the lowest seq a record can carry.
// Nothing else changes, and a repeat changes nothing.
func downgradeOnUnreadableNotice(current domain.ContactLayerRequirement) domain.ContactLayerRequirement {
	atSeq, _ := bestKnownSeq(current).Get()
	next := current
	next.Downgraded = domain.Some(atSeq)
	return next
}
