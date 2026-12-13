package service

import (
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_protection_decision_test.go pins the decision of how a direct message
// is protected (docs/protocol/layered-encryption.md, "Choosing the
// protection"): every row of the table, under both policies, checked top to
// bottom so the first matching row wins.

// expectedDecision is a decision without its key, which is compared apart.
type expectedDecision struct {
	action         protectionAction
	hold           domain.Optional[protectionHoldReason]
	lookup         protectionLookup
	classicOffered bool
	keyConflict    bool
	withoutLayer   domain.Optional[domain.ClassicSendReason]
}

func requireDecision(t *testing.T, got protectionDecision, want expectedDecision) {
	t.Helper()
	gotShape := expectedDecision{
		action: got.action, hold: got.hold, lookup: got.lookup,
		classicOffered: got.classicOffered, keyConflict: got.keyConflict, withoutLayer: got.classicReason,
	}
	if gotShape != want {
		t.Fatalf("decision = %+v, want %+v", gotShape, want)
	}
	if _, keyed := got.key.Get(); keyed != (want.action == protectionSendLayered) {
		t.Fatalf("decision %s carries a key: %v", got.action, keyed)
	}
}

func holdFor(reason protectionHoldReason) domain.Optional[protectionHoldReason] {
	return domain.Some(reason)
}

var availableKeyChannel = protectionSignals{now: ruleTestNow, keyChannel: layerKeyChannelAvailable}

// requirementFixtures builds the stored states the table distinguishes.
type requirementFixtures struct {
	t   *testing.T
	key domain.LayerPublicKey
}

func newRequirementFixtures(t *testing.T) requirementFixtures {
	return requirementFixtures{t: t, key: ruleTestLayerKey(t, 1)}
}

func (f requirementFixtures) never() domain.ContactLayerRequirement {
	return domain.NewContactLayerRequirement(ruleTestKey(f.t))
}

// required is the kind required by a record of seq 5 with the key pinned,
// checked just now, without the key fetched.
func (f requirementFixtures) required() domain.ContactLayerRequirement {
	f.t.Helper()
	merge, err := mergePositiveLayerRecord(f.never(), 5, []domain.LayerKeyAnnouncement{announcementOfKey(f.key)}, ruleTestNow)
	if err != nil {
		f.t.Fatal(err)
	}
	return merge.next
}

func (f requirementFixtures) keyKnown() domain.ContactLayerRequirement {
	f.t.Helper()
	cached, err := cacheVerifiedLayerKey(f.required(), f.key)
	if err != nil {
		f.t.Fatal(err)
	}
	return cached
}

func (f requirementFixtures) negative(age time.Duration) domain.ContactLayerRequirement {
	requirement := f.never()
	requirement.LastNegative = domain.Some(domain.NegativeLayerSignal{Seq: 3, At: ruleTestNow.Add(-age)})
	return requirement
}

func TestProtectionDecisionTable(t *testing.T) {
	fx := newRequirementFixtures(t)

	downgraded := fx.keyKnown()
	downgraded.Downgraded = domain.Some(domain.IdentityRecordSeq(8))

	staleCheck := fx.keyKnown()
	staleCheck.CheckedAt = domain.TimeOf(ruleTestNow.Add(-25 * time.Hour))

	conflicted := fx.keyKnown()
	conflicted.KeyConflicts = 2

	// A stored key that no longer matches its pin is no key: before each use
	// SHA-256(ek) is checked against the pin, here by the decision.
	mismatched := fx.required()
	forged := ruleTestLayerKey(fx.t, 2)
	mismatched.CachedKey = domain.Some(forged)

	marked := fx.never()
	marked.ClassicUntilKeys = true

	released := fx.required()
	released.Standing = domain.LayerRequirementReleasedAt(5)
	released.LastNegative = domain.Some(domain.NegativeLayerSignal{Seq: 6, At: ruleTestNow.Add(-time.Hour)})

	cases := []struct {
		name        string
		requirement domain.ContactLayerRequirement
		prefer      expectedDecision
		require     expectedDecision
	}{
		{
			name:        "row 1: required, downgraded — the downgrade wins over a known key",
			requirement: downgraded,
			prefer:      expectedDecision{action: protectionHold, hold: holdFor(holdContactDowngraded), lookup: lookupNone, classicOffered: true},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdContactDowngraded), lookup: lookupNone},
		},
		{
			name:        "row 2: required, pinned key known and checked",
			requirement: fx.keyKnown(),
			prefer:      expectedDecision{action: protectionSendLayered, lookup: lookupNone},
			require:     expectedDecision{action: protectionSendLayered, lookup: lookupNone},
		},
		{
			name:        "row 2: a record older than a day is refreshed in the background",
			requirement: staleCheck,
			prefer:      expectedDecision{action: protectionSendLayered, lookup: lookupInBackground},
			require:     expectedDecision{action: protectionSendLayered, lookup: lookupInBackground},
		},
		{
			name:        "row 2: a key conflict still sends under the pinned key, marked",
			requirement: conflicted,
			prefer:      expectedDecision{action: protectionSendLayered, lookup: lookupNone, keyConflict: true},
			require:     expectedDecision{action: protectionSendLayered, lookup: lookupNone, keyConflict: true},
		},
		{
			name:        "row 3: required, key unknown",
			requirement: fx.required(),
			prefer:      expectedDecision{action: protectionHold, hold: holdFor(holdAwaitingKey), lookup: lookupBeforeSending, classicOffered: true},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdAwaitingKey), lookup: lookupBeforeSending},
		},
		{
			name:        "row 3: a stored key that fails its pin is unknown",
			requirement: mismatched,
			prefer:      expectedDecision{action: protectionHold, hold: holdFor(holdAwaitingKey), lookup: lookupBeforeSending, classicOffered: true},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdAwaitingKey), lookup: lookupBeforeSending},
		},
		{
			name:        "row 4: not required, fresh negative answer",
			requirement: fx.negative(time.Hour),
			prefer:      expectedDecision{action: protectionSendClassic, lookup: lookupNone, withoutLayer: domain.Some(domain.ClassicRecipientHasNoLayer)},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdPolicyRequiresLayer), lookup: lookupNone},
		},
		{
			name:        "row 4: a released requirement is not required",
			requirement: released,
			prefer:      expectedDecision{action: protectionSendClassic, lookup: lookupNone, withoutLayer: domain.Some(domain.ClassicRecipientHasNoLayer)},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdPolicyRequiresLayer), lookup: lookupNone},
		},
		{
			name:        "row 5: not required, unknown, marked classic until keys",
			requirement: marked,
			prefer:      expectedDecision{action: protectionSendClassic, lookup: lookupNone, withoutLayer: domain.Some(domain.ClassicContactMarked)},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdPolicyRequiresLayer), lookup: lookupNone},
		},
		{
			name:        "row 6: not required, unknown",
			requirement: fx.never(),
			prefer:      expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending, classicOffered: true},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending},
		},
		{
			name:        "row 6: a negative answer older than a day is unknown",
			requirement: fx.negative(25 * time.Hour),
			prefer:      expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending, classicOffered: true},
			require:     expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for policy, want := range map[domain.DMProtectionPolicy]expectedDecision{
				domain.DMProtectionPreferLayered:  tc.prefer,
				domain.DMProtectionRequireLayered: tc.require,
			} {
				got, err := decideProtection(tc.requirement, availableKeyChannel, policy)
				if err != nil {
					t.Fatalf("%s: %v", policy, err)
				}
				requireDecision(t, got, want)
			}
		})
	}
}

func TestProtectionDecisionSendsUnderThePinnedKey(t *testing.T) {
	fx := newRequirementFixtures(t)
	conflicted := fx.keyKnown()
	conflicted.KeyConflicts = 1
	got, err := decideProtection(conflicted, availableKeyChannel, domain.DMProtectionPreferLayered)
	if err != nil {
		t.Fatal(err)
	}
	key, ok := got.key.Get()
	if !ok || key.KID != fx.key.KID {
		t.Fatal("the decision does not send under the pinned key")
	}
}

// TestKeyChannelUnavailable is §14 "Datagrams off": a known key is used as
// ever; without it the message waits, the reason says why, and nothing is
// asked of the network that could not answer.
func TestKeyChannelUnavailable(t *testing.T) {
	fx := newRequirementFixtures(t)
	off := protectionSignals{now: ruleTestNow, keyChannel: layerKeyChannelUnavailable}

	known, err := decideProtection(fx.keyKnown(), off, domain.DMProtectionRequireLayered)
	if err != nil {
		t.Fatal(err)
	}
	requireDecision(t, known, expectedDecision{action: protectionSendLayered, lookup: lookupNone})

	for policy, offered := range map[domain.DMProtectionPolicy]bool{
		domain.DMProtectionPreferLayered:  true,
		domain.DMProtectionRequireLayered: false,
	} {
		unknown, err := decideProtection(fx.required(), off, policy)
		if err != nil {
			t.Fatal(err)
		}
		requireDecision(t, unknown, expectedDecision{action: protectionHold, hold: holdFor(holdKeyChannelUnavailable), lookup: lookupNone, classicOffered: offered})
	}
}

// TestRequirementWithoutKeyThenNegativeAnswerIsDowngrade is §14
// "Requirement without ek": the kind is required by a holder's record, the
// key was never fetched, and then the contact's own node answers live
// without the kind and with a higher seq. The contact downgraded; the
// message does not wait for a key that will never come.
func TestRequirementWithoutKeyThenNegativeAnswerIsDowngrade(t *testing.T) {
	fx := newRequirementFixtures(t)
	holderRecord := fx.required()
	live := mergeNegativeLayerAnswer(holderRecord, domain.NegativeLayerSignal{Seq: 6, At: ruleTestNow}, ruleTestNow)
	if live.outcome != layerSignalApplied {
		t.Fatalf("live answer = %s", live.outcome)
	}
	got, err := decideProtection(live.next, availableKeyChannel, domain.DMProtectionPreferLayered)
	if err != nil {
		t.Fatal(err)
	}
	requireDecision(t, got, expectedDecision{action: protectionHold, hold: holdFor(holdContactDowngraded), lookup: lookupNone, classicOffered: true})
}

// TestDroppedKeyMaterialNeverFallsBackToClassic is §14 "Dropped
// key_material" for the decision: however many fetches failed, a contact
// whose record lists the kind waits for its key — classic only by the
// explicit button, and only under prefer_layered.
func TestDroppedKeyMaterialNeverFallsBackToClassic(t *testing.T) {
	fx := newRequirementFixtures(t)
	required := fx.required()
	for range 5 {
		// Every failed fetch leaves the stored state as it was: nothing in
		// it counts failures that could tip the decision.
		for _, policy := range []domain.DMProtectionPolicy{domain.DMProtectionPreferLayered, domain.DMProtectionRequireLayered} {
			got, err := decideProtection(required, availableKeyChannel, policy)
			if err != nil {
				t.Fatal(err)
			}
			if got.action != protectionHold || got.hold != holdFor(holdAwaitingKey) {
				t.Fatalf("%s: a required contact without its key got %s", policy, got.action)
			}
		}
	}
}

func TestProtectionDecisionRefusesWhatIsNoDecision(t *testing.T) {
	fx := newRequirementFixtures(t)
	if _, err := decideProtection(fx.never(), availableKeyChannel, domain.DMProtectionPolicy(0)); !errors.Is(err, domain.ErrInvalidDMProtectionPolicy) {
		t.Fatalf("unset policy = %v, want ErrInvalidDMProtectionPolicy", err)
	}
	if _, err := decideProtection(fx.never(), protectionSignals{now: ruleTestNow}, domain.DMProtectionPreferLayered); !errors.Is(err, errInvalidProtectionSignals) {
		t.Fatalf("unset key channel = %v, want errInvalidProtectionSignals", err)
	}
	if _, err := decideProtection(fx.never(), protectionSignals{keyChannel: layerKeyChannelAvailable}, domain.DMProtectionPreferLayered); !errors.Is(err, errInvalidProtectionSignals) {
		t.Fatalf("no time = %v, want errInvalidProtectionSignals", err)
	}
	unset := fx.never()
	unset.Standing = domain.LayerRequirementStanding{}
	if _, err := decideProtection(unset, availableKeyChannel, domain.DMProtectionPreferLayered); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
		t.Fatalf("unset standing = %v, want ErrInvalidContactLayerRequirement", err)
	}
}
