package domain

import (
	"cmp"
	"fmt"
	"slices"
)

// layer_keys.go is the vocabulary of how a layer key is announced and
// fetched: the layer_keys statement of a signed identity record (one element
// per published key: kind, generation, key id — never the key itself) and
// the datagram type that carries the key whose id the record states.
//
// Reference: docs/protocol/layered-encryption.md §17,
// docs/protocol/identity-lookup.md (the layer_keys field).

// DTypeKeyMaterial is the datagram type of the layer key exchange. One type
// carries both directions: `request` asks the destination for its key of one
// kind and generation, `response` returns it to the request's label.
const DTypeKeyMaterial = DType("key_material")

// MaxRecordLayerKeysFieldBytes caps the raw JSON value of the layer_keys
// field of a record body. A larger field is read as damaged, not as absent.
const MaxRecordLayerKeysFieldBytes = 512

// PublishesKeys reports whether keys of the kind are announced in identity
// records and served by key_material. The classic kind is keyed by the
// record's box key and has no layer key of its own.
func (k LayerKind) PublishesKeys() bool {
	return k == LayerKindMLKEM768
}

// ---------------------------------------------------------------------------
// LayerKeyAnnouncement
// ---------------------------------------------------------------------------

// LayerKeyAnnouncement is what a record states about one layer key: its
// kind, its generation and the id of its encapsulation key. The key itself
// is fetched separately (key_material) and is accepted only when it hashes
// to KID, so the signed record is what authenticates an unsigned answer.
type LayerKeyAnnouncement struct {
	Kind LayerKind
	Gen  LayerGeneration
	KID  LayerKeyID
}

// NewLayerKeyAnnouncement builds a validated announcement.
func NewLayerKeyAnnouncement(kind LayerKind, gen LayerGeneration, kid LayerKeyID) (LayerKeyAnnouncement, error) {
	announcement := LayerKeyAnnouncement{Kind: kind, Gen: gen, KID: kid}
	if err := announcement.Validate(); err != nil {
		return LayerKeyAnnouncement{}, err
	}
	return announcement, nil
}

// Validate checks a kind that publishes keys, a generation in the protocol
// range and a non-zero key id. A generation above MaxSupportedLayerGen is
// valid here: whether a build can use it is the build's question
// (LayerKindKeys.BestSupported), not the announcement's.
func (a LayerKeyAnnouncement) Validate() error {
	switch {
	case !a.Kind.PublishesKeys():
		return fmt.Errorf("%w: %s publishes no layer key", ErrInvalidLayerKind, a.Kind)
	case !a.Gen.Valid():
		return fmt.Errorf("%w: %d", ErrInvalidLayerGeneration, uint64(a.Gen))
	case a.KID.IsZero():
		return fmt.Errorf("%w: zero value", ErrInvalidLayerKeyID)
	default:
		return nil
	}
}

// Names reports whether key is exactly the announced key: same kind, same
// generation, and an encapsulation key whose SHA-256 is the announced id.
// The hash is recomputed from key.EK rather than read from key.KID, so a
// key whose bytes were changed after its id was computed is refused.
func (a LayerKeyAnnouncement) Names(key LayerPublicKey) bool {
	return a.Kind == key.Kind && a.Gen == key.Gen && key.Validate() == nil && LayerKeyIDOf(key.EK) == a.KID
}

// compareLayerKeyAnnouncements orders by kind, then generation.
func compareLayerKeyAnnouncements(a, b LayerKeyAnnouncement) int {
	if c := cmp.Compare(a.Kind, b.Kind); c != 0 {
		return c
	}
	return cmp.Compare(a.Gen, b.Gen)
}

// ---------------------------------------------------------------------------
// RecordLayerKeys — the layer_keys field of a record
// ---------------------------------------------------------------------------

// RecordLayerKeysPresence is what the record says about the field as a whole.
type RecordLayerKeysPresence uint8

const (
	// RecordLayerKeysUnset is the zero value: nothing was parsed. Every
	// question about a kind answers "unknown" for it.
	RecordLayerKeysUnset RecordLayerKeysPresence = iota
	// RecordLayerKeysAbsent — the record carries no layer_keys field: a
	// build that publishes no layer key, or one older than the field.
	RecordLayerKeysAbsent
	// RecordLayerKeysDeclared — the field is a readable list. Single
	// elements of it may still be damaged; see LayerKindKeys.
	RecordLayerKeysDeclared
	// RecordLayerKeysDamaged — the field is present but unreadable as a
	// whole: too large, not a list, or an element whose kind cannot be read.
	RecordLayerKeysDamaged
)

var recordLayerKeysPresenceNames = map[RecordLayerKeysPresence]string{
	RecordLayerKeysUnset:    "unset",
	RecordLayerKeysAbsent:   "absent",
	RecordLayerKeysDeclared: "declared",
	RecordLayerKeysDamaged:  "damaged",
}

// String returns the log label of the presence.
func (p RecordLayerKeysPresence) String() string {
	if name, ok := recordLayerKeysPresenceNames[p]; ok {
		return name
	}
	return fmt.Sprintf("unknown(%d)", uint8(p))
}

// LayerKindKeysState is what the record says about one layer kind.
type LayerKindKeysState uint8

const (
	// LayerKindKeysUnknown — the record's statement about the kind cannot be
	// read: a damaged field, a damaged element of the kind, two elements for
	// one generation, or a value that was never parsed. It is neither "has a
	// key" nor "has none": a sender waits.
	LayerKindKeysUnknown LayerKindKeysState = iota + 1
	// LayerKindKeysNone — the record states no key of the kind: the field is
	// absent, or readable and without an element of the kind.
	LayerKindKeysNone
	// LayerKindKeysListed — the record lists at least one key of the kind
	// and no element of the kind is damaged.
	LayerKindKeysListed
)

var layerKindKeysStateNames = map[LayerKindKeysState]string{
	LayerKindKeysUnknown: "unknown",
	LayerKindKeysNone:    "none",
	LayerKindKeysListed:  "listed",
}

// String returns the log label of the state.
func (s LayerKindKeysState) String() string {
	if name, ok := layerKindKeysStateNames[s]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(s))
}

// RecordLayerKeys is the parsed layer_keys field of a record. It is built
// only by the constructors below; the zero value answers "unknown" for every
// kind, so a body that was never parsed cannot pass for one without keys.
type RecordLayerKeys struct {
	// listed holds the readable announcements of kinds that are not
	// damaged, ordered by kind and generation.
	listed []LayerKeyAnnouncement
	// damaged holds the kinds with at least one unreadable element.
	damaged  []LayerKind
	presence RecordLayerKeysPresence
}

// AbsentRecordLayerKeys states a record without the field.
func AbsentRecordLayerKeys() RecordLayerKeys {
	return RecordLayerKeys{presence: RecordLayerKeysAbsent}
}

// DamagedRecordLayerKeys states a field that is unreadable as a whole.
func DamagedRecordLayerKeys() RecordLayerKeys {
	return RecordLayerKeys{presence: RecordLayerKeysDamaged}
}

// DeclaredRecordLayerKeys states a readable field: the announcements read
// from its elements and the kinds of the elements that were damaged.
//
// The domain rules of the list are applied here, so every parser shares
// them: an announcement that does not validate damages its kind, and two
// announcements of one (kind, gen) damage the kind as well — even when they
// agree, because a generation's key is stated once, and a record that states
// it twice is not one this build can rely on. A damaged kind lists nothing.
func DeclaredRecordLayerKeys(listed []LayerKeyAnnouncement, damagedKinds []LayerKind) RecordLayerKeys {
	damaged := slices.Clone(damagedKinds)
	ordered := slices.Clone(listed)
	slices.SortFunc(ordered, compareLayerKeyAnnouncements)
	for i, announcement := range ordered {
		invalid := announcement.Validate() != nil
		duplicate := i > 0 && compareLayerKeyAnnouncements(ordered[i-1], announcement) == 0
		if invalid || duplicate {
			damaged = append(damaged, announcement.Kind)
		}
	}
	slices.Sort(damaged)
	damaged = slices.Compact(damaged)
	kept := slices.DeleteFunc(ordered, func(a LayerKeyAnnouncement) bool {
		return slices.Contains(damaged, a.Kind)
	})
	return RecordLayerKeys{listed: kept, damaged: damaged, presence: RecordLayerKeysDeclared}
}

// Presence reports what the record says about the field as a whole.
func (r RecordLayerKeys) Presence() RecordLayerKeysPresence { return r.presence }

// SameStatement reports whether r and other state the same layer keys:
// the same presence and, when declared, the same keys and the same damaged
// kinds, whatever order the record listed them in. The zero value states
// nothing, so it matches nothing — not even itself: a reading nobody
// classified must never pass for "unchanged".
func (r RecordLayerKeys) SameStatement(other RecordLayerKeys) bool {
	if r.presence == RecordLayerKeysUnset || r.presence != other.presence {
		return false
	}
	return slices.Equal(r.listed, other.listed) && slices.Equal(r.damaged, other.damaged)
}

// ForKind returns the record's statement about one kind.
func (r RecordLayerKeys) ForKind(kind LayerKind) LayerKindKeys {
	switch {
	case r.presence == RecordLayerKeysAbsent:
		return LayerKindKeys{state: LayerKindKeysNone}
	case r.presence != RecordLayerKeysDeclared, slices.Contains(r.damaged, kind):
		return LayerKindKeys{state: LayerKindKeysUnknown}
	}
	var keys []LayerKeyAnnouncement
	for _, announcement := range r.listed {
		if announcement.Kind == kind {
			keys = append(keys, announcement)
		}
	}
	if len(keys) == 0 {
		return LayerKindKeys{state: LayerKindKeysNone}
	}
	return LayerKindKeys{state: LayerKindKeysListed, keys: keys}
}

// LayerKindKeys is a record's statement about one layer kind.
type LayerKindKeys struct {
	keys  []LayerKeyAnnouncement
	state LayerKindKeysState
}

// State reports which of the three statements the record makes.
func (k LayerKindKeys) State() LayerKindKeysState {
	if k.state == 0 {
		return LayerKindKeysUnknown
	}
	return k.state
}

// Keys returns a copy of the listed announcements in generation order; empty
// unless the state is LayerKindKeysListed.
func (k LayerKindKeys) Keys() []LayerKeyAnnouncement {
	return slices.Clone(k.keys)
}

// BestSupported returns the listed announcement of the highest generation
// this build reads (MaxSupportedLayerGen). A record listing only newer
// generations still lists the kind, but offers no key this build can use.
func (k LayerKindKeys) BestSupported() (LayerKeyAnnouncement, bool) {
	for i := len(k.keys) - 1; i >= 0; i-- {
		if k.keys[i].Gen.RequireSupported() == nil {
			return k.keys[i], true
		}
	}
	return LayerKeyAnnouncement{}, false
}

// ---------------------------------------------------------------------------
// Pinning: the key of one generation never changes
// ---------------------------------------------------------------------------

// LayerKeyPinOutcome is the decision about an announced key id for a
// (kind, gen) the holder may already have pinned.
type LayerKeyPinOutcome uint8

const (
	// LayerKeyPinFirst — nothing was pinned for the generation; the
	// incoming id becomes the pin.
	LayerKeyPinFirst LayerKeyPinOutcome = iota + 1
	// LayerKeyPinUnchanged — the incoming id is the pinned one.
	LayerKeyPinUnchanged
	// LayerKeyPinConflict — the incoming id differs from the pinned one.
	// The key of a generation is derived deterministically, so this is a
	// forgery or a fault: the pin stays, the contact is flagged.
	LayerKeyPinConflict
)

var layerKeyPinOutcomeNames = map[LayerKeyPinOutcome]string{
	LayerKeyPinFirst:     "first",
	LayerKeyPinUnchanged: "unchanged",
	LayerKeyPinConflict:  "conflict",
}

// String returns the log label of the outcome.
func (o LayerKeyPinOutcome) String() string {
	if name, ok := layerKeyPinOutcomeNames[o]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(o))
}

// Keeps reports whether the stored pin stays as it is. Only a first pin
// writes; no outcome ever replaces a pinned id.
func (o LayerKeyPinOutcome) Keeps() bool { return o != LayerKeyPinFirst }

// DecideLayerKeyPin applies "the key of one generation never changes" to an
// incoming announced id. pinnedKnown states whether the holder has a pin for
// the generation at all, so a zero id is never read as one.
func DecideLayerKeyPin(pinned LayerKeyID, pinnedKnown bool, incoming LayerKeyID) LayerKeyPinOutcome {
	switch {
	case !pinnedKnown:
		return LayerKeyPinFirst
	case pinned == incoming:
		return LayerKeyPinUnchanged
	default:
		return LayerKeyPinConflict
	}
}
