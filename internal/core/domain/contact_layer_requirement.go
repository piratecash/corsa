package domain

import (
	"errors"
	"fmt"
	"time"
)

// contact_layer_requirement.go is the vocabulary of what this node knows and
// has decided about one contact's layer of one kind: whether the kind is
// required for the contact, which key ids are pinned per generation, the
// cached key of the best generation and the signals that bear on the
// decision. It carries no behaviour; the rules that change it live with the
// service that owns the requirement.
//
// The verified identity record itself is not repeated here: it stays in the
// node's trust store, and this state only refers to its seq.

// ErrInvalidContactLayerRequirement marks a requirement key or value that
// cannot name a contact's layer state.
var ErrInvalidContactLayerRequirement = errors.New("domain: invalid contact layer requirement")

// ContactLayerRequirementKey names whose state it is: this node's identity
// on one network, the contact, and the layer kind.
type ContactLayerRequirementKey struct {
	Network NetworkID
	Self    PeerIdentity
	Peer    PeerIdentity
	Kind    LayerKind
}

// NewContactLayerRequirementKey builds a validated key. The kind must be one
// that publishes keys: the classic layer is always present and is never a
// requirement.
func NewContactLayerRequirementKey(network NetworkID, self, peer PeerIdentity, kind LayerKind) (ContactLayerRequirementKey, error) {
	if _, err := ParseNetworkID(string(network)); err != nil {
		return ContactLayerRequirementKey{}, fmt.Errorf("%w: %w", ErrInvalidContactLayerRequirement, err)
	}
	switch {
	case self.IsZero():
		return ContactLayerRequirementKey{}, fmt.Errorf("%w: no own identity", ErrInvalidContactLayerRequirement)
	case peer.IsZero():
		return ContactLayerRequirementKey{}, fmt.Errorf("%w: no contact identity", ErrInvalidContactLayerRequirement)
	case self == peer:
		return ContactLayerRequirementKey{}, fmt.Errorf("%w: the contact is this identity", ErrInvalidContactLayerRequirement)
	case !kind.PublishesKeys():
		return ContactLayerRequirementKey{}, fmt.Errorf("%w: %s publishes no layer key", ErrInvalidContactLayerRequirement, kind)
	}
	return ContactLayerRequirementKey{Network: network, Self: self, Peer: peer, Kind: kind}, nil
}

// ---------------------------------------------------------------------------
// Standing: whether the kind is required
// ---------------------------------------------------------------------------

type layerRequirementState uint8

const (
	layerNeverRequired layerRequirementState = iota + 1
	layerRequired
	layerRequirementReleased
)

// LayerRequirementStanding is whether the kind is required for the contact,
// and the record seq that decides what can change that.
//
//   - Required since seq: a verified record of the contact with an element
//     of the kind, of that seq, made the kind required. A live answer without
//     the kind and with a higher seq is the contact downgrading.
//   - Released at seq: the user released the requirement explicitly while
//     the best known record had that seq. Only a record with the kind and a
//     higher seq makes the kind required again.
//
// The zero value is no standing at all and answers neither question.
type LayerRequirementStanding struct {
	state layerRequirementState
	seq   IdentityRecordSeq
}

// LayerNeverRequired is the standing of a kind no record has required yet.
func LayerNeverRequired() LayerRequirementStanding {
	return LayerRequirementStanding{state: layerNeverRequired}
}

// LayerRequiredSince is the standing of a kind required by the record of seq.
func LayerRequiredSince(seq IdentityRecordSeq) LayerRequirementStanding {
	return LayerRequirementStanding{state: layerRequired, seq: seq}
}

// LayerRequirementReleasedAt is the standing of a requirement the user
// released while the best known record had seq.
func LayerRequirementReleasedAt(seq IdentityRecordSeq) LayerRequirementStanding {
	return LayerRequirementStanding{state: layerRequirementReleased, seq: seq}
}

// Valid reports whether s is one of the standings.
func (s LayerRequirementStanding) Valid() bool {
	switch s.state {
	case layerNeverRequired, layerRequired, layerRequirementReleased:
		return true
	default:
		return false
	}
}

// Required returns the seq of the record that made the kind required, and
// whether it is required now.
func (s LayerRequirementStanding) Required() (IdentityRecordSeq, bool) {
	if s.state != layerRequired {
		return 0, false
	}
	return s.seq, true
}

// Released returns the seq the requirement was released at, and whether it
// was released and not required again since.
func (s LayerRequirementStanding) Released() (IdentityRecordSeq, bool) {
	if s.state != layerRequirementReleased {
		return 0, false
	}
	return s.seq, true
}

// ---------------------------------------------------------------------------
// Pinned key ids
// ---------------------------------------------------------------------------

// LayerKeyPins is the key id pinned for each generation of the kind. The key
// of a generation is derived deterministically, so a pin is written once and
// never replaced (DecideLayerKeyPin); a record naming another id for a
// pinned generation is a key conflict.
//
// The pins are copied in and never changed, so a value can be shared.
type LayerKeyPins struct {
	byGen map[LayerGeneration]LayerKeyID
}

// NewLayerKeyPins builds the pins from stored pairs. Every generation must
// be in the protocol range and every id non-zero.
func NewLayerKeyPins(pins map[LayerGeneration]LayerKeyID) (LayerKeyPins, error) {
	byGen := make(map[LayerGeneration]LayerKeyID, len(pins))
	for gen, kid := range pins {
		if !gen.Valid() {
			return LayerKeyPins{}, fmt.Errorf("%w: %w: %d", ErrInvalidContactLayerRequirement, ErrInvalidLayerGeneration, uint64(gen))
		}
		if kid.IsZero() {
			return LayerKeyPins{}, fmt.Errorf("%w: %w: zero value for generation %d", ErrInvalidContactLayerRequirement, ErrInvalidLayerKeyID, uint64(gen))
		}
		byGen[gen] = kid
	}
	return LayerKeyPins{byGen: byGen}, nil
}

// Pinned returns the key id pinned for gen, and whether there is one.
func (p LayerKeyPins) Pinned(gen LayerGeneration) (LayerKeyID, bool) {
	kid, ok := p.byGen[gen]
	return kid, ok
}

// With applies DecideLayerKeyPin to kid for gen and returns the pins that
// result: a first pin adds the pair to a copy, an unchanged or conflicting
// one returns p as it is. p itself never changes, so a value read from the
// store stays what was read while a merge decides about it.
func (p LayerKeyPins) With(gen LayerGeneration, kid LayerKeyID) (LayerKeyPins, LayerKeyPinOutcome, error) {
	switch {
	case !gen.Valid():
		return p, 0, fmt.Errorf("%w: %w: %d", ErrInvalidContactLayerRequirement, ErrInvalidLayerGeneration, uint64(gen))
	case kid.IsZero():
		return p, 0, fmt.Errorf("%w: %w: zero value for generation %d", ErrInvalidContactLayerRequirement, ErrInvalidLayerKeyID, uint64(gen))
	}
	pinned, known := p.Pinned(gen)
	outcome := DecideLayerKeyPin(pinned, known, kid)
	if outcome.Keeps() {
		return p, outcome, nil
	}
	byGen := p.ByGeneration()
	byGen[gen] = kid
	return LayerKeyPins{byGen: byGen}, outcome, nil
}

// ByGeneration returns a copy of every pin, for a writer that stores them.
func (p LayerKeyPins) ByGeneration() map[LayerGeneration]LayerKeyID {
	byGen := make(map[LayerGeneration]LayerKeyID, len(p.byGen)+1)
	for gen, kid := range p.byGen {
		byGen[gen] = kid
	}
	return byGen
}

// BestSupported returns the highest pinned generation this build reads
// (MaxSupportedLayerGen) with its id. A generation pinned from a newer
// build's record stays pinned but is not used.
func (p LayerKeyPins) BestSupported() (LayerGeneration, LayerKeyID, bool) {
	var (
		best  LayerGeneration
		kid   LayerKeyID
		found bool
	)
	for gen, pinned := range p.byGen {
		if gen.RequireSupported() != nil || (found && gen <= best) {
			continue
		}
		best, kid, found = gen, pinned, true
	}
	return best, kid, found
}

// ---------------------------------------------------------------------------
// The requirement
// ---------------------------------------------------------------------------

// NegativeLayerSignal is a live answer of the contact's own node whose
// record has no element of the kind: the seq of that record and when the
// answer arrived. Only a fresh one counts, which is why the moment is kept.
type NegativeLayerSignal struct {
	Seq IdentityRecordSeq
	At  time.Time
}

// ContactLayerRequirement is the whole stored state for one key. Every
// optional part says so in its type; a zero seq, generation or count is a
// value, never "not known".
type ContactLayerRequirement struct {
	Key ContactLayerRequirementKey

	// Standing is whether the kind is required, and since or until which
	// record seq.
	Standing LayerRequirementStanding

	// Pins are the key ids pinned per generation. They grow only: neither a
	// conflicting record nor releasing the requirement removes one.
	Pins LayerKeyPins

	// CachedKey is the encapsulation key of the best pinned generation, when
	// it has been fetched. It is public. Before each use its id is checked
	// against the pin of its generation.
	CachedKey Optional[LayerPublicKey]

	// Downgraded is the seq at which the contact was seen to downgrade: a
	// fresh live answer without the kind and with a seq above the one that
	// required it, or an authenticated decrypt_failed without an outer-layer
	// outcome. It does not expire with time; only a record with the kind and
	// a higher seq clears it.
	Downgraded Optional[IdentityRecordSeq]

	// LastNegative is the latest live answer without the kind.
	LastNegative Optional[NegativeLayerSignal]

	// KeyConflicts counts records that named another id for a pinned
	// generation.
	KeyConflicts uint32

	// CheckedAt is when the contact's record was last checked.
	CheckedAt OptionalTime

	// ClassicUntilKeys is the user's mark "send without the layer until the
	// contact has keys", for contacts that cannot answer live. It applies
	// only while the kind is not required; the first record with the kind
	// clears it.
	ClassicUntilKeys bool

	// FileKeyRequired is set once a file transfer with the contact used a
	// file key carried under this kind's layer; from then on transfers
	// without one are refused. Like the kind itself it only grows.
	FileKeyRequired bool
}

// ContactLayerRequirementChange is one rule applied to the stored state of
// a key: it reads what is stored and returns what is to be stored, or an
// error that leaves the stored state as it was. The store applies it inside
// one transaction, so two changes of one key never decide from the same
// stale reading.
type ContactLayerRequirementChange func(current ContactLayerRequirement) (ContactLayerRequirement, error)

// Validate checks what every stored state must be: a valid key, one of the
// three standings, and — when a key is cached — a valid key of the kind.
func (r ContactLayerRequirement) Validate() error {
	if _, err := NewContactLayerRequirementKey(r.Key.Network, r.Key.Self, r.Key.Peer, r.Key.Kind); err != nil {
		return err
	}
	if !r.Standing.Valid() {
		return fmt.Errorf("%w: no standing", ErrInvalidContactLayerRequirement)
	}
	if cached, present := r.CachedKey.Get(); present {
		if err := cached.Validate(); err != nil {
			return fmt.Errorf("%w: cached key: %w", ErrInvalidContactLayerRequirement, err)
		}
		if cached.Kind != r.Key.Kind {
			return fmt.Errorf("%w: cached key is of %s, not %s", ErrInvalidContactLayerRequirement, cached.Kind, r.Key.Kind)
		}
	}
	return nil
}

// NewContactLayerRequirement is the state of a key nothing is known about
// yet: never required, nothing pinned, cached or signalled.
func NewContactLayerRequirement(key ContactLayerRequirementKey) ContactLayerRequirement {
	return ContactLayerRequirement{Key: key, Standing: LayerNeverRequired()}
}

// BestPinned returns the best supported pinned generation and its id.
func (r ContactLayerRequirement) BestPinned() (LayerGeneration, LayerKeyID, bool) {
	return r.Pins.BestSupported()
}

// HasKeyConflict reports whether any record named another id for a pinned
// generation.
func (r ContactLayerRequirement) HasKeyConflict() bool {
	return r.KeyConflicts > 0
}
