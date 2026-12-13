package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// contact_layer_resolution_test.go runs the chain of resolving a contact's
// layer (docs/protocol/layered-encryption.md, "Resolving a contact's layer
// key") on the service side: the node's answer — a record, live or stored,
// and a key — is merged into the stored requirement before the key is
// cached, and the decision then reads what was stored. Every partial
// outcome of the chain is its own path, and so is the case of the
// requirement failing to be written.

// layerChain is a resolution over a mocked node and the real store, with
// a clock the test moves.
type layerChain struct {
	resolution contactLayerResolution
	resolver   *MockLayerKeyResolver
	store      ContactLayerRequirements
	now        *time.Time
}

func newLayerChain(t *testing.T) layerChain {
	t.Helper()
	store, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	return newLayerChainOver(t, store)
}

func newLayerChainOver(t *testing.T, store ContactLayerRequirements) layerChain {
	t.Helper()
	now := ruleTestNow
	resolver := NewMockLayerKeyResolver(t)
	return layerChain{
		resolution: contactLayerResolution{
			resolver: resolver,
			recorder: newContactLayerRequirementRecorder(contactLayerRequirementRecorderOpts{
				Store: store,
				Clock: func() time.Time { return now },
				Log:   zerolog.Nop(),
			}),
		},
		resolver: resolver,
		store:    store,
		now:      &now,
	}
}

// answers makes the node answer the next resolution with result and err,
// and checks the request names the pin the stored state holds, if any.
func (c layerChain) answers(t *testing.T, pinned domain.Optional[domain.LayerKeyAnnouncement], result domain.LayerKeyResult, err error) {
	t.Helper()
	key := ruleTestKey(t)
	c.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.MatchedBy(func(request domain.LayerKeyRequest) bool {
		return request.Network == key.Network && request.Peer == key.Peer && request.Kind == key.Kind && request.Pinned == pinned
	})).Return(result, err).Once()
}

func (c layerChain) decide(t *testing.T, requirement domain.ContactLayerRequirement, policy domain.DMProtectionPolicy) protectionDecision {
	t.Helper()
	decision, err := decideProtection(requirement, protectionSignals{now: *c.now, keyChannel: layerKeyChannelAvailable}, policy)
	if err != nil {
		t.Fatal(err)
	}
	return decision
}

func recordAndKey(record domain.VerifiedRecordView, key domain.LayerPublicKey) domain.LayerKeyResult {
	return domain.LayerKeyResult{Record: domain.Some(record), Key: domain.Some(key)}
}

func recordOnly(record domain.VerifiedRecordView) domain.LayerKeyResult {
	return domain.LayerKeyResult{Record: domain.Some(record)}
}

func answeredLive(record domain.VerifiedRecordView, at time.Time) domain.VerifiedRecordView {
	record.LiveAnswer = domain.TimeOf(at)
	return record
}

var noPin = domain.None[domain.LayerKeyAnnouncement]()

// Row 1 of the chain: the record and the key. The requirement and its pin
// are written, then the key is cached under that pin, and the next message
// is sealed under both layers. The next resolution asks for the pinned key.
func TestContactLayerRefreshRecordAndKey(t *testing.T) {
	t.Parallel()
	chain := newLayerChain(t)
	key := ruleTestLayerKey(t, 1)
	chain.answers(t, noPin, recordAndKey(answeredLive(recordListing(t, 5, key), ruleTestNow), key), nil)

	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if refreshed.lookup != nil {
		t.Fatalf("lookup = %v, want a full resolution", refreshed.lookup)
	}
	requireStanding(t, refreshed.requirement.Standing, domain.LayerRequiredSince(5))
	if cached, ok := refreshed.requirement.CachedKey.Get(); !ok || cached.KID != key.KID {
		t.Fatal("the key was not cached")
	}
	decision := chain.decide(t, refreshed.requirement, domain.DMProtectionPreferLayered)
	if sealed, ok := decision.key.Get(); decision.action != protectionSendLayered || !ok || sealed.KID != key.KID {
		t.Fatalf("decision = %s, want both layers under the resolved key", decision.action)
	}

	chain.answers(t, domain.Some(announcementOfKey(key)), recordAndKey(recordListing(t, 5, key), key), nil)
	if _, err := chain.resolution.refresh(context.Background(), ruleTestKey(t)); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
}

// The requirement cannot be written (C fails): nothing is cached, and the
// error says the state was not stored — the caller retries on its schedule
// and never seals with a key the stored requirement does not pin.
func TestContactLayerRefreshRequirementWriteFails(t *testing.T) {
	t.Parallel()
	store := NewMockContactLayerRequirements(t)
	chain := newLayerChainOver(t, store)
	key := ruleTestLayerKey(t, 1)
	diskFull := errors.New("disk full")
	store.EXPECT().Load(mock.Anything, ruleTestKey(t)).Return(domain.NewContactLayerRequirement(ruleTestKey(t)), nil).Once()
	// Exactly one write is attempted: the requirement's. A second — the
	// key's — fails the mock.
	store.EXPECT().Update(mock.Anything, ruleTestKey(t), mock.Anything).Return(domain.ContactLayerRequirement{}, diskFull).Once()
	chain.answers(t, noPin, recordAndKey(answeredLive(recordListing(t, 5, key), ruleTestNow), key), nil)

	if _, err := chain.resolution.refresh(context.Background(), ruleTestKey(t)); !errors.Is(err, diskFull) {
		t.Fatalf("refresh = %v, want the store's error", err)
	}
}

// Row 2: the record, without the key. The requirement and its pin are
// written; the message waits for the key, and the lookup error says why.
func TestContactLayerRefreshRecordWithoutKey(t *testing.T) {
	t.Parallel()
	chain := newLayerChain(t)
	key := ruleTestLayerKey(t, 1)
	chain.answers(t, noPin, recordOnly(answeredLive(recordListing(t, 5, key), ruleTestNow)), node.ErrLayerKeyNotReceived)

	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if !errors.Is(refreshed.lookup, node.ErrLayerKeyNotReceived) {
		t.Fatalf("lookup = %v, want ErrLayerKeyNotReceived", refreshed.lookup)
	}
	requireStanding(t, refreshed.requirement.Standing, domain.LayerRequiredSince(5))
	if kid, ok := refreshed.requirement.Pins.Pinned(1); !ok || kid != key.KID || refreshed.requirement.CachedKey.Present() {
		t.Fatal("want the key pinned and not cached")
	}
	for _, policy := range []domain.DMProtectionPolicy{domain.DMProtectionPreferLayered, domain.DMProtectionRequireLayered} {
		if decision := chain.decide(t, refreshed.requirement, policy); decision.action != protectionHold || decision.hold != holdFor(holdAwaitingKey) {
			t.Fatalf("%s: %s, want the message to wait for the key", policy, decision.action)
		}
	}
}

// Row 3: no live answer; the trust store's record. A stored record listing
// the key still requires the layer (a positive record counts from any
// holder), and the key fetched by its kid is cached. A stored record
// without the kind is no negative signal: nothing is written for it.
func TestContactLayerRefreshStoredRecord(t *testing.T) {
	t.Parallel()
	key := ruleTestLayerKey(t, 1)

	chain := newLayerChain(t)
	chain.answers(t, noPin, recordAndKey(recordListing(t, 5, key), key), nil)
	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if _, required := refreshed.requirement.Standing.Required(); !required || !refreshed.requirement.CachedKey.Present() {
		t.Fatal("a stored record listing the key did not require the layer with its key")
	}

	silent := newLayerChain(t)
	holder := domain.VerifiedRecordView{Peer: ruleTestPeer, Seq: 4, LayerKeys: domain.AbsentRecordLayerKeys(), StoredAt: ruleTestNow}
	silent.answers(t, noPin, recordOnly(holder), node.ErrLayerKeyNotAnnounced)
	refreshed, err = silent.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if refreshed.requirement.LastNegative.Present() || refreshed.requirement.CheckedAt.Valid() {
		t.Fatal("a stored record without the kind was written as a signal")
	}
}

// Row 4: nothing known. The state stays as it was, and the lookup error
// says the contact is unknown.
func TestContactLayerRefreshNothingKnown(t *testing.T) {
	t.Parallel()
	chain := newLayerChain(t)
	chain.answers(t, noPin, domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown)

	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if !errors.Is(refreshed.lookup, node.ErrLayerKeyRecordUnknown) {
		t.Fatalf("lookup = %v, want ErrLayerKeyRecordUnknown", refreshed.lookup)
	}
	if fresh := domain.NewContactLayerRequirement(ruleTestKey(t)); refreshed.requirement.Standing != fresh.Standing || refreshed.requirement.CheckedAt.Valid() {
		t.Fatal("an unknown contact changed the stored state")
	}
	decision := chain.decide(t, refreshed.requirement, domain.DMProtectionPreferLayered)
	requireDecision(t, decision, expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending, classicOffered: true})
}

// §14 "Old addressee": the contact's own node answers live, just now,
// without the kind. prefer_layered sends classic at once, marked without
// the layer; require_layered holds the message.
func TestOldAddresseeFreshLiveAnswer(t *testing.T) {
	t.Parallel()
	chain := newLayerChain(t)
	chain.answers(t, noPin, recordOnly(liveRecordWithoutKeys(3, ruleTestNow)), node.ErrLayerKeyNotAnnounced)

	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if signal, ok := refreshed.requirement.LastNegative.Get(); !ok || signal.Seq != 3 || !signal.At.Equal(ruleTestNow) {
		t.Fatalf("the negative answer was not recorded with its seq and time: %+v", signal)
	}
	requireDecision(t, chain.decide(t, refreshed.requirement, domain.DMProtectionPreferLayered),
		expectedDecision{action: protectionSendClassic, lookup: lookupNone, withoutLayer: domain.Some(domain.ClassicRecipientHasNoLayer)})
	requireDecision(t, chain.decide(t, refreshed.requirement, domain.DMProtectionRequireLayered),
		expectedDecision{action: protectionHold, hold: holdFor(holdPolicyRequiresLayer), lookup: lookupNone})
}

// §14 "Old addressee", everything that is not a fresh live answer: the
// message waits, with the "send without the layer" button under
// prefer_layered, and a lookup is asked for.
func TestOldAddresseeWithoutAFreshLiveAnswerWaits(t *testing.T) {
	t.Parallel()
	holderRecord := domain.VerifiedRecordView{Peer: ruleTestPeer, Seq: 3, LayerKeys: domain.AbsentRecordLayerKeys(), StoredAt: ruleTestNow}
	damaged := liveRecordWithoutKeys(3, ruleTestNow)
	damaged.LayerKeys = domain.DamagedRecordLayerKeys()

	cases := map[string]domain.LayerKeyResult{
		// A record relayed by somebody else says nothing about the
		// contact right now.
		"a holder's record": recordOnly(holderRecord),
		// A corsa: link carries a record the node stores like any other:
		// no live answer.
		"a corsa: link's record": recordOnly(holderRecord),
		// A live answer whose layer_keys cannot be read says nothing.
		"a damaged field": recordOnly(damaged),
	}
	for name, result := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			chain := newLayerChain(t)
			chain.answers(t, noPin, result, node.ErrLayerKeyNotAnnounced)
			refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
			if err != nil {
				t.Fatalf("refresh: %v", err)
			}
			requireOldAddresseeWaits(t, chain, refreshed.requirement)
		})
	}

	// An answer older than a day: answered live yesterday, unreachable now.
	t.Run("an answer older than 24 hours", func(t *testing.T) {
		t.Parallel()
		chain := newLayerChain(t)
		chain.answers(t, noPin, recordOnly(liveRecordWithoutKeys(3, ruleTestNow)), node.ErrLayerKeyNotAnnounced)
		if _, err := chain.resolution.refresh(context.Background(), ruleTestKey(t)); err != nil {
			t.Fatalf("first refresh: %v", err)
		}
		*chain.now = ruleTestNow.Add(25 * time.Hour)
		chain.answers(t, noPin, recordOnly(holderRecord), node.ErrLayerKeyNotAnnounced)
		refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
		if err != nil {
			t.Fatalf("second refresh: %v", err)
		}
		requireOldAddresseeWaits(t, chain, refreshed.requirement)
	})
}

func requireOldAddresseeWaits(t *testing.T, chain layerChain, requirement domain.ContactLayerRequirement) {
	t.Helper()
	requireDecision(t, chain.decide(t, requirement, domain.DMProtectionPreferLayered),
		expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending, classicOffered: true})
	requireDecision(t, chain.decide(t, requirement, domain.DMProtectionRequireLayered),
		expectedDecision{action: protectionHold, hold: holdFor(holdLayerUnknown), lookup: lookupBeforeSending})
}

// §14 "Requirement without ek" through the chain: a holder's record
// requires the layer, its key never arrives, and then the contact's own
// node answers live without the kind and with a higher seq. The contact
// downgraded; the message does not wait forever for a key.
func TestRequirementWithoutKeyThenLiveAnswerThroughTheChain(t *testing.T) {
	t.Parallel()
	chain := newLayerChain(t)
	key := ruleTestLayerKey(t, 1)
	chain.answers(t, noPin, recordOnly(recordListing(t, 5, key)), node.ErrLayerKeyNotReceived)
	if _, err := chain.resolution.refresh(context.Background(), ruleTestKey(t)); err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	chain.answers(t, domain.Some(announcementOfKey(key)), recordOnly(liveRecordWithoutKeys(6, ruleTestNow)), node.ErrLayerKeyNotReceived)
	refreshed, err := chain.resolution.refresh(context.Background(), ruleTestKey(t))
	if err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	if seq, ok := refreshed.requirement.Downgraded.Get(); !ok || seq != 6 {
		t.Fatal("the live answer without the kind did not downgrade the contact")
	}
	requireDecision(t, chain.decide(t, refreshed.requirement, domain.DMProtectionPreferLayered),
		expectedDecision{action: protectionHold, hold: holdFor(holdContactDowngraded), lookup: lookupNone, classicOffered: true})
}
