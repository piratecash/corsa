package service

import (
	"errors"
	"fmt"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_protection_decision.go is the decision of how one direct message is
// protected (docs/protocol/layered-encryption.md, "Choosing the
// protection"): from the stored contact layer requirement, the signals of
// this attempt and the author's policy, either both layers under the pinned
// key, classic, or holding the message until the contact's state allows
// one of them. The rows are checked top to bottom and the first that
// applies decides, exactly as the table in the protocol document reads.
//
// It is pure: it neither reads nor writes the requirement, and it never
// fetches anything. What it needs fetched it says (protectionLookup).

// layerRecordRefreshAge is how old the last check of a contact whose key is
// known may get before the record is refreshed in the background. The send
// does not wait for it: the pinned key stays the key of its generation.
const layerRecordRefreshAge = 24 * time.Hour

var errInvalidProtectionSignals = errors.New("service: invalid protection signals")

// protectionAction is what happens to the message now.
type protectionAction uint8

const (
	// protectionSendLayered — seal under both layers with the decision's key.
	protectionSendLayered protectionAction = iota + 1
	// protectionSendClassic — seal classic only, marked as sent without the
	// layer.
	protectionSendClassic
	// protectionHold — keep the message pending; the hold reason says what
	// it waits for.
	protectionHold
)

var protectionActionNames = map[protectionAction]string{
	protectionSendLayered: "send_layered",
	protectionSendClassic: "send_classic",
	protectionHold:        "hold",
}

func (a protectionAction) String() string {
	if name, ok := protectionActionNames[a]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(a))
}

// protectionHoldReason is what a held message waits for; the interface
// explains the wait by it.
type protectionHoldReason uint8

const (
	// holdContactDowngraded — the kind is required but the contact's own
	// node answered without it: it downgraded.
	holdContactDowngraded protectionHoldReason = iota + 1
	// holdAwaitingKey — the kind is required and its key is not known yet.
	holdAwaitingKey
	// holdKeyChannelUnavailable — the key is not known and this node has no
	// datagram plane to fetch it with.
	holdKeyChannelUnavailable
	// holdLayerUnknown — nothing says whether the contact has the layer.
	holdLayerUnknown
	// holdPolicyRequiresLayer — the contact may be sent classic, but the
	// author's policy requires the layer.
	holdPolicyRequiresLayer
)

var protectionHoldReasonNames = map[protectionHoldReason]string{
	holdContactDowngraded:     "contact_downgraded",
	holdAwaitingKey:           "awaiting_key",
	holdKeyChannelUnavailable: "key_channel_unavailable",
	holdLayerUnknown:          "layer_unknown",
	holdPolicyRequiresLayer:   "policy_requires_layer",
}

func (r protectionHoldReason) String() string {
	if name, ok := protectionHoldReasonNames[r]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(r))
}

// protectionLookup is what the decision needs fetched about the contact.
type protectionLookup uint8

const (
	// lookupNone — nothing.
	lookupNone protectionLookup = iota + 1
	// lookupInBackground — refresh the contact's record; the send does not
	// wait for it.
	lookupInBackground
	// lookupBeforeSending — resolve the contact's record and key; the held
	// message waits for the result.
	lookupBeforeSending
)

// layerKeyChannel is whether this node can fetch a layer key at all.
type layerKeyChannel uint8

const (
	layerKeyChannelAvailable layerKeyChannel = iota + 1
	// layerKeyChannelUnavailable — no datagram plane (CORSA_ENABLE_DATAGRAM_V1
	// off): key_material is never sent.
	layerKeyChannelUnavailable
)

// protectionSignals is what the decision reads besides the stored state.
type protectionSignals struct {
	now        time.Time
	keyChannel layerKeyChannel
}

// protectionDecision is the outcome. key is present exactly for
// protectionSendLayered and hold exactly for protectionHold.
type protectionDecision struct {
	action protectionAction
	key    domain.Optional[domain.LayerPublicKey]
	hold   domain.Optional[protectionHoldReason]
	lookup protectionLookup
	// classicOffered is the one-off "send without the layer" action on the
	// held message; only prefer_layered offers it.
	classicOffered bool
	// keyConflict marks a layered send to a contact some record named
	// another key for.
	keyConflict bool
	// classicReason is present exactly for protectionSendClassic: why the
	// message goes without the layer, recorded with it for the author.
	classicReason domain.Optional[domain.ClassicSendReason]
}

// protectionFacts are the answers the rows ask, read once from the state.
type protectionFacts struct {
	required         bool
	downgraded       bool
	verifiedKey      domain.Optional[domain.LayerPublicKey]
	freshNegative    bool
	classicUntilKeys bool
	keyConflict      bool
	recordStale      bool
	keyChannel       layerKeyChannel
}

func readProtectionFacts(r domain.ContactLayerRequirement, signals protectionSignals) protectionFacts {
	_, required := r.Standing.Required()
	return protectionFacts{
		required:         required,
		downgraded:       r.Downgraded.Present(),
		verifiedKey:      verifiedCachedKey(r),
		freshNegative:    freshNegativeAnswer(r, signals.now),
		classicUntilKeys: r.ClassicUntilKeys,
		keyConflict:      r.HasKeyConflict(),
		recordStale:      !r.CheckedAt.Valid() || signals.now.Sub(r.CheckedAt.Time()) > layerRecordRefreshAge,
		keyChannel:       signals.keyChannel,
	}
}

// freshNegativeAnswer: the last live answer without the kind is within the
// freshness window, and no newer than it is the release.
func freshNegativeAnswer(r domain.ContactLayerRequirement, now time.Time) bool {
	signal, present := r.LastNegative.Get()
	if !present || !negativeAnswerFresh(signal, now) {
		return false
	}
	releasedSeq, released := r.Standing.Released()
	return !released || signal.Seq >= releasedSeq
}

// protectionRow is one row of the table: when it applies, and what each
// policy decides there.
type protectionRow struct {
	applies func(protectionFacts) bool
	decide  map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision
}

// protectionTable is the table of the protocol document, in its order.
var protectionTable = []protectionRow{
	{ // The kind is required, and the contact downgraded.
		applies: func(f protectionFacts) bool { return f.required && f.downgraded },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  holdWith(holdContactDowngraded, lookupNone, true),
			domain.DMProtectionRequireLayered: holdWith(holdContactDowngraded, lookupNone, false),
		},
	},
	{ // The kind is required, and the pinned key of the best generation is known.
		applies: func(f protectionFacts) bool { return f.required && f.verifiedKey.Present() },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  sendLayered,
			domain.DMProtectionRequireLayered: sendLayered,
		},
	},
	{ // The kind is required, and its key is not known.
		applies: func(f protectionFacts) bool { return f.required },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  awaitKey(true),
			domain.DMProtectionRequireLayered: awaitKey(false),
		},
	},
	{ // Not required, and the contact's own node said no in the last day.
		applies: func(f protectionFacts) bool { return f.freshNegative },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  sendClassic(domain.ClassicRecipientHasNoLayer),
			domain.DMProtectionRequireLayered: holdWith(holdPolicyRequiresLayer, lookupNone, false),
		},
	},
	{ // Not required, unknown, and the user marked the contact classic until it has keys.
		applies: func(f protectionFacts) bool { return f.classicUntilKeys },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  sendClassic(domain.ClassicContactMarked),
			domain.DMProtectionRequireLayered: holdWith(holdPolicyRequiresLayer, lookupNone, false),
		},
	},
	{ // Not required, and nothing is known.
		applies: func(protectionFacts) bool { return true },
		decide: map[domain.DMProtectionPolicy]func(protectionFacts) protectionDecision{
			domain.DMProtectionPreferLayered:  holdWith(holdLayerUnknown, lookupBeforeSending, true),
			domain.DMProtectionRequireLayered: holdWith(holdLayerUnknown, lookupBeforeSending, false),
		},
	},
}

func holdWith(reason protectionHoldReason, lookup protectionLookup, classicOffered bool) func(protectionFacts) protectionDecision {
	return func(protectionFacts) protectionDecision {
		return protectionDecision{action: protectionHold, hold: domain.Some(reason), lookup: lookup, classicOffered: classicOffered}
	}
}

// awaitKey holds for the key. Without the datagram plane nothing can fetch
// it, so the reason says so and no lookup is asked for.
func awaitKey(classicOffered bool) func(protectionFacts) protectionDecision {
	return func(f protectionFacts) protectionDecision {
		if f.keyChannel == layerKeyChannelUnavailable {
			return holdWith(holdKeyChannelUnavailable, lookupNone, classicOffered)(f)
		}
		return holdWith(holdAwaitingKey, lookupBeforeSending, classicOffered)(f)
	}
}

// sendLayered seals under the pinned key — with a key conflict too: the key
// of an attacker is used by no action, so the conflict marks the message
// and blocks nothing.
func sendLayered(f protectionFacts) protectionDecision {
	lookup := lookupNone
	if f.recordStale {
		lookup = lookupInBackground
	}
	return protectionDecision{action: protectionSendLayered, key: f.verifiedKey, lookup: lookup, keyConflict: f.keyConflict}
}

// sendClassic seals classic for reason, which the message is stored with.
func sendClassic(reason domain.ClassicSendReason) func(protectionFacts) protectionDecision {
	return func(protectionFacts) protectionDecision {
		return protectionDecision{action: protectionSendClassic, lookup: lookupNone, classicReason: domain.Some(reason)}
	}
}

// decideProtection decides how one message to the contact of requirement is
// protected under policy. A policy that is not one (the zero value is no
// decision: a send that states none takes the default explicitly), signals
// without a time or a key channel, or a state that is not one are refused.
func decideProtection(requirement domain.ContactLayerRequirement, signals protectionSignals, policy domain.DMProtectionPolicy) (protectionDecision, error) {
	if !policy.Valid() {
		return protectionDecision{}, fmt.Errorf("%w: %d", domain.ErrInvalidDMProtectionPolicy, uint8(policy))
	}
	if signals.now.IsZero() || (signals.keyChannel != layerKeyChannelAvailable && signals.keyChannel != layerKeyChannelUnavailable) {
		return protectionDecision{}, errInvalidProtectionSignals
	}
	if err := requirement.Validate(); err != nil {
		return protectionDecision{}, err
	}
	facts := readProtectionFacts(requirement, signals)
	for _, row := range protectionTable {
		if !row.applies(facts) {
			continue
		}
		// A policy added to the domain without a column here is refused,
		// not decided by whatever a missing entry would do.
		decide, known := row.decide[policy]
		if !known {
			return protectionDecision{}, fmt.Errorf("%w: no decision for %s", domain.ErrInvalidDMProtectionPolicy, policy)
		}
		return decide(facts), nil
	}
	// The last row applies to everything; reaching here means the table
	// lost it.
	return protectionDecision{}, errors.New("service: the protection table has no row for the state")
}
