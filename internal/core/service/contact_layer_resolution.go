package service

import (
	"context"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_resolution.go joins the node's answers about a contact's
// layer to the requirement the service keeps for the contact
// (docs/protocol/layered-encryption.md, "Resolving a contact's layer key").
// The node asks the contact and fetches the key; the service writes what
// the answer says into the stored requirement first and caches the key
// only under the pin that write made, so no key is ever used that the
// stored requirement does not back.

// contactLayerResolution is the router's access to a contact's layer: the
// node's resolver and the recorder over the store of requirements.
type contactLayerResolution struct {
	resolver LayerKeyResolver
	recorder *contactLayerRequirementRecorder
}

// contactLayerRefresh is what one refresh of a contact's layer left.
type contactLayerRefresh struct {
	// requirement is the stored state after the refresh: what a decision
	// about the contact reads.
	requirement domain.ContactLayerRequirement
	// lookup is why the node did not resolve both the record and the key;
	// nil when it did. It is an outcome, not a failure of the refresh: the
	// stored state already says what is missing.
	lookup error
}

// refresh resolves the contact's layer through the node and merges the
// answer into the stored requirement of key:
//
//   - a record (live or stored) is merged first: a listed kind requires
//     the layer and pins its key ids, a live answer without it is the
//     negative signal, anything else is written nowhere;
//   - a key is cached after that, and only under the pin the record or an
//     earlier one made.
//
// The node is asked for the key pinned for the best generation, when one
// is. An error means the stored state could not be read or written — the
// merge or the cache failed — and nothing after the failed step ran.
func (c contactLayerResolution) refresh(ctx context.Context, key domain.ContactLayerRequirementKey) (contactLayerRefresh, error) {
	current, err := c.recorder.Load(ctx, key)
	if err != nil {
		return contactLayerRefresh{}, err
	}
	request, err := domain.NewLayerKeyRequest(key.Network, key.Peer, key.Kind, pinnedLayerKey(current))
	if err != nil {
		return contactLayerRefresh{}, err
	}
	result, lookup := c.resolver.EnsureLayerKey(ctx, request)

	stored := current
	if record, found := result.Record.Get(); found {
		if stored, err = c.recorder.ApplyVerifiedRecord(ctx, key, record); err != nil {
			return contactLayerRefresh{}, err
		}
	}
	if layerKey, fetched := result.Key.Get(); fetched {
		if stored, err = c.recorder.CacheLayerKey(ctx, key, layerKey); err != nil {
			return contactLayerRefresh{}, err
		}
	}
	log.Debug().Str("peer", key.Peer.String()).Str("kind", key.Kind.String()).
		Bool("record", result.Record.Present()).Bool("live", result.LiveAnswer().Valid()).
		Bool("key", result.Key.Present()).AnErr("lookup", lookup).Msg("layer_contact_refreshed")
	return contactLayerRefresh{requirement: stored, lookup: lookup}, nil
}

// pinnedLayerKey is the key id pinned for the best generation of the
// requirement, as the announcement to fetch.
func pinnedLayerKey(requirement domain.ContactLayerRequirement) domain.Optional[domain.LayerKeyAnnouncement] {
	gen, kid, pinned := requirement.BestPinned()
	if !pinned {
		return domain.None[domain.LayerKeyAnnouncement]()
	}
	return domain.Some(domain.LayerKeyAnnouncement{Kind: requirement.Key.Kind, Gen: gen, KID: kid})
}

// endClassicMarkOnStoredKeys ends the user's mark "classic until it has
// keys" when the node already holds a record of the contact that lists the
// kind. A marked contact is not looked up — its messages go classic at
// once — so no resolution would ever merge such a record, and the mark
// would outlive the keys it waits for. The node's trust store is read
// instead: a record that reached it by any route (a push over the
// contact's session, the answer to another lookup) is merged, which
// requires the kind and ends the mark. Anything else leaves current as it
// is, unwritten.
func (c contactLayerResolution) endClassicMarkOnStoredKeys(ctx context.Context, key domain.ContactLayerRequirementKey, current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
	if _, required := current.Standing.Required(); required || !current.ClassicUntilKeys {
		return current, nil
	}
	record, found := c.resolver.VerifiedRecord(key.Network, key.Peer)
	if !found || !recordEndsClassicMark(current, record) {
		return current, nil
	}
	return c.recorder.ApplyVerifiedRecord(ctx, key, record)
}

// recordEndsClassicMark: the record is the contact's, lists the kind, would
// make it required (a released requirement comes back only above its seq),
// and names no other id for a pinned generation — a conflicting record pins
// and requires nothing, and its conflict is counted by the resolution that
// fetched it rather than again on every send.
func recordEndsClassicMark(current domain.ContactLayerRequirement, record domain.VerifiedRecordView) bool {
	if record.Peer != current.Key.Peer || classifyLayerRecord(record, current.Key.Kind) != layerRecordPositive {
		return false
	}
	if _, required := standingAfterPositive(current.Standing, record.Seq).Required(); !required {
		return false
	}
	_, conflicts, err := pinAnnouncements(current, record.LayerKeys.ForKind(current.Key.Kind).Keys())
	return err == nil && len(conflicts) == 0
}

// mergeLiveRollback merges the record the node holds of a contact whose
// kind is required when that record is the contact's rollback: its own
// live statement — the push over its own session the node keeps the origin
// of — without the kind, fresh, and above the seq the requirement was set
// at. The contact is then stored downgraded at once, instead of at its
// next lookup a day later. Anything else, and a rollback already stored at
// that seq, leaves current as it is, unwritten: this runs before every
// decision about a required contact.
func (c contactLayerResolution) mergeLiveRollback(ctx context.Context, key domain.ContactLayerRequirementKey, current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
	if _, required := current.Standing.Required(); !required {
		return current, nil
	}
	record, found := c.resolver.VerifiedRecord(key.Network, key.Peer)
	if !found || !recordIsNewLiveRollback(current, record, c.recorder.clock()) {
		return current, nil
	}
	return c.recorder.ApplyVerifiedRecord(ctx, key, record)
}

// recordIsNewLiveRollback: the record is the contact's, a negative signal
// (a live answer without the kind), fresh at now, not below the best seq
// the state refers to, above the requirement's seq, and above the seq a
// stored downgrade was concluded at.
func recordIsNewLiveRollback(current domain.ContactLayerRequirement, record domain.VerifiedRecordView, now time.Time) bool {
	requiredSeq, required := current.Standing.Required()
	if !required || record.Peer != current.Key.Peer || classifyLayerRecord(record, current.Key.Kind) != layerRecordNegative {
		return false
	}
	if best, known := bestKnownSeq(current).Get(); record.Seq <= requiredSeq || (known && record.Seq < best) {
		return false
	}
	if downgradedAt, downgraded := current.Downgraded.Get(); downgraded && record.Seq <= downgradedAt {
		return false
	}
	return negativeAnswerFresh(domain.NegativeLayerSignal{Seq: record.Seq, At: record.LiveAnswer.Time()}, now)
}
