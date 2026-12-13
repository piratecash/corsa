package service

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_protection_test.go runs the gate every outgoing direct message passes
// (docs/protocol/layered-encryption.md, "Sending under two layers"): the
// stored requirement and the node's answers decide, the decision seals, and
// nothing is sealed that the stored requirement does not back. The node is
// a mock; the requirement store, the identities and the envelopes are real,
// so what a test reads back is what a recipient would.

const protectionTestID = domain.MessageID("3f0c7a44-8b1e-4c2d-9a6f-5e4d3c2b1a09")

// protectionTestClock is a clock a test moves while the gate runs.
type protectionTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *protectionTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *protectionTestClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// protectionHarness is alice's gate towards bob over a mocked node and a
// real store of requirements.
type protectionHarness struct {
	alice, bob *identity.Identity
	resolver   *MockLayerKeyResolver
	store      ContactLayerRequirements
	clock      *protectionTestClock
	protection *DMProtection
	key        domain.ContactLayerRequirementKey
	// noStoredRecord is the node holding no record of bob: the gate reads
	// the node's record before every decision about a contact required or
	// marked classic until it has keys, and most tests are about something
	// else. nodeHoldsRecord replaces it.
	noStoredRecord *MockLayerKeyResolver_VerifiedRecord_Call
}

func newProtectionHarness(t *testing.T, policy domain.DMProtectionPolicy) *protectionHarness {
	t.Helper()
	store, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	return newProtectionHarnessOver(t, store, policy)
}

func newProtectionHarnessOver(t *testing.T, store ContactLayerRequirements, policy domain.DMProtectionPolicy) *protectionHarness {
	t.Helper()
	alice, bob := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	h := &protectionHarness{
		alice:    alice,
		bob:      bob,
		resolver: NewMockLayerKeyResolver(t),
		store:    store,
		clock:    &protectionTestClock{now: ruleTestNow},
	}
	h.noStoredRecord = expectNoStoredRecord(h.resolver)
	protection, err := NewDMProtection(DMProtectionOpts{
		Resolver:       h.resolver,
		Requirements:   store,
		Identity:       alice,
		AuthorLayerKey: layerKeyOfForTest(t, alice),
		Network:        layerNoticeNetwork,
		Policy:         policy,
		Clock:          h.clock.Now,
	})
	if err != nil {
		t.Fatalf("NewDMProtection: %v", err)
	}
	h.protection = protection
	key, err := domain.NewContactLayerRequirementKey(layerNoticeNetwork, domain.PeerIdentityFromWire(alice.Address), domain.PeerIdentityFromWire(bob.Address), domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	h.key = key
	return h
}

func newEnvelopeIdentityForTest(t *testing.T) *identity.Identity {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	return id
}

// expectNoStoredRecord makes resolver's node hold no record of anybody,
// however often it is asked.
func expectNoStoredRecord(resolver *MockLayerKeyResolver) *MockLayerKeyResolver_VerifiedRecord_Call {
	call := resolver.EXPECT().VerifiedRecord(mock.Anything, mock.Anything).Return(domain.VerifiedRecordView{}, false)
	call.Maybe()
	return call
}

// nodeHoldsRecord makes the node hold view as bob's record. The returned
// expectation may be limited further (Once); once it is spent the node
// holds nothing again, since the default goes back behind it.
func (h *protectionHarness) nodeHoldsRecord(view domain.VerifiedRecordView) *MockLayerKeyResolver_VerifiedRecord_Call {
	h.noStoredRecord.Unset()
	held := h.resolver.EXPECT().VerifiedRecord(layerNoticeNetwork, h.bobPeer()).Return(view, true)
	h.noStoredRecord = expectNoStoredRecord(h.resolver)
	return held
}

func (h *protectionHarness) bobPeer() domain.PeerIdentity {
	return domain.PeerIdentityFromWire(h.bob.Address)
}

func (h *protectionHarness) bobKey(t *testing.T) domain.LayerPublicKey {
	t.Helper()
	return layerKeyOfForTest(t, h.bob)
}

func (h *protectionHarness) recipient() domain.DMRecipient {
	return domain.DMRecipient{Address: h.bobPeer(), BoxKeyBase64: identity.BoxPublicKeyBase64(h.bob.BoxPublicKey)}
}

func (h *protectionHarness) message(body string) domain.OutgoingDM {
	return domain.OutgoingDM{Body: body, CreatedAt: domain.TimeOf(h.clock.Now())}
}

func (h *protectionHarness) seal(ctx context.Context, body string) (sealedDM, error) {
	return h.protection.sealDirectMessage(ctx, h.recipient(), h.message(body), protectionTestID)
}

// sendAfterLookup is the gate as the senders that may wait use it — the
// router's composer, the queue's drain: the contact's resolution, when one
// is due, is waited for first, outside the seal, which itself never waits.
func (h *protectionHarness) sendAfterLookup(ctx context.Context, body string) (sealedDM, error) {
	if h.protection.lookupDue(ctx, h.bobPeer()) {
		h.protection.awaitLookupAnswer(ctx, h.bobPeer())
	}
	return h.seal(ctx, body)
}

// bobsRecord is a verified record of bob listing his real layer key.
func (h *protectionHarness) bobsRecord(t *testing.T, seq domain.IdentityRecordSeq) domain.VerifiedRecordView {
	t.Helper()
	return domain.VerifiedRecordView{
		Peer:      h.bobPeer(),
		Seq:       seq,
		LayerKeys: domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{announcementOfKey(h.bobKey(t))}, nil),
		StoredAt:  h.clock.Now(),
	}
}

// bobsOldBuildRecord is the live answer of a build that publishes no layer
// key: the record of v2.6.72.
func (h *protectionHarness) bobsOldBuildRecord(seq domain.IdentityRecordSeq) domain.VerifiedRecordView {
	now := h.clock.Now()
	return domain.VerifiedRecordView{
		Peer:       h.bobPeer(),
		Seq:        seq,
		LayerKeys:  domain.AbsentRecordLayerKeys(),
		StoredAt:   now,
		LiveAnswer: domain.TimeOf(now),
	}
}

// requireBobsKnown stores what a past resolution left: bob's record
// required the layer and his key is cached under the pin.
func (h *protectionHarness) requireBobsKnown(t *testing.T) {
	t.Helper()
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	ctx := context.Background()
	if _, err := recorder.ApplyVerifiedRecord(ctx, h.key, h.bobsRecord(t, 7)); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.CacheLayerKey(ctx, h.key, h.bobKey(t)); err != nil {
		t.Fatal(err)
	}
}

func (h *protectionHarness) stored(t *testing.T) domain.ContactLayerRequirement {
	t.Helper()
	requirement, err := h.store.Load(context.Background(), h.key)
	if err != nil {
		t.Fatal(err)
	}
	return requirement
}

// readAsBob opens what the gate sealed the way bob's node reads it and
// returns the protection the read found.
func (h *protectionHarness) readAsBob(t *testing.T, sealed sealedDM, body string) domain.MessageProtection {
	t.Helper()
	reader, err := directmsg.NewEnvelopeReader(layerNoticeNetwork)
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(protectionTestID), Sender: h.alice.Address, Recipient: h.bob.Address}
	opened, err := reader.OpenForMessage(h.bob, ref, identity.PublicKeyBase64(h.alice.PublicKey), sealed.ciphertext)
	if err != nil {
		t.Fatalf("bob cannot read what was sealed: %v", err)
	}
	if opened.Message.Body != body {
		t.Fatalf("bob read %q, want %q", opened.Message.Body, body)
	}
	return domain.MessageProtectionOfEnvelope(opened.Protection)
}

func requireLayered(t *testing.T, got domain.MessageProtection) {
	t.Helper()
	if profile, layered := got.LayerProfile(); !layered || profile != domain.LayerProfile1 {
		t.Fatalf("protection = %s, want both layers of profile 1", got)
	}
}

func requireClassic(t *testing.T, got domain.MessageProtection) {
	t.Helper()
	if !got.IsClassic() {
		t.Fatalf("protection = %s, want classic", got)
	}
}

func requirePending(t *testing.T, sealed sealedDM, err error) {
	t.Helper()
	if !errors.Is(err, ErrLayerKeyPending) {
		t.Fatalf("seal = %v, want ErrLayerKeyPending", err)
	}
	if sealed.ciphertext != "" {
		t.Fatal("a held message was sealed")
	}
}

// Row "the kind is required and the pinned key is known": both layers at
// once, without asking the node anything — the record is fresh.
func TestProtectionSealsBothLayersUnderTheKnownKey(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)

	sealed, err := h.seal(t.Context(), "two layers")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, sealed.protection)
	requireLayered(t, h.readAsBob(t, sealed, "two layers"))
}

// The author's own copy carries both layers too: alice reads her history
// under her own layer key.
func TestProtectionSealsTheAuthorsCopyUnderBothLayers(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	sealed, err := h.seal(t.Context(), "my own copy")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	reader, err := directmsg.NewEnvelopeReader(layerNoticeNetwork)
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(protectionTestID), Sender: h.alice.Address, Recipient: h.bob.Address}
	opened, err := reader.OpenForMessage(h.alice, ref, identity.PublicKeyBase64(h.alice.PublicKey), sealed.ciphertext)
	if err != nil || opened.Message.Body != "my own copy" {
		t.Fatalf("the author cannot read her own copy: %v", err)
	}
	requireLayered(t, domain.MessageProtectionOfEnvelope(opened.Protection))
}

// SHA-256(ek) = kid of the pinned generation is checked at the seal itself,
// not only when the key was cached: a key that is not the pinned one seals
// nothing.
func TestProtectionChecksThePinBeforeEveryUse(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	foreign := ruleTestLayerKey(t, 0x5a)
	sealed, err := h.protection.sealLayeredDM(h.recipient(), h.message("forged"), protectionTestID, foreign, h.bobKey(t).KID)
	if !errors.Is(err, errLayerKeyNotPinnedAtSeal) || sealed.ciphertext != "" {
		t.Fatalf("seal under a key that is not the pinned one = %v", err)
	}
}

// A cached key that does not hash to the pin of its generation is no key:
// the message waits instead of being sealed to it.
func TestProtectionCachedKeyNotMatchingThePinIsNoKey(t *testing.T) {
	t.Parallel()
	store, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	tampered := &tamperedCachedKeyStore{ContactLayerRequirements: store, foreign: ruleTestLayerKey(t, 0x33)}
	h := newProtectionHarnessOver(t, tampered, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).Return(domain.LayerKeyResult{}, node.ErrLayerKeyNotReceived).Once()

	sealed, err := h.sendAfterLookup(t.Context(), "tampered")
	requirePending(t, sealed, err)
}

// tamperedCachedKeyStore reads back a cached key that is not the pinned one,
// as a database written behind the service's back would.
type tamperedCachedKeyStore struct {
	ContactLayerRequirements
	foreign domain.LayerPublicKey
}

func (s *tamperedCachedKeyStore) Load(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	stored, err := s.ContactLayerRequirements.Load(ctx, key)
	if err == nil && stored.CachedKey.Present() {
		stored.CachedKey = domain.Some(s.foreign)
	}
	return stored, err
}

// Case 1 — a contact of this build online, first message: nothing is
// known, the node answers live with the record and the key, the
// requirement is written, and the message goes out under both layers.
func TestProtectionResolvesTheFirstMessageBeforeSealing(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	live := answeredLive(h.bobsRecord(t, 3), h.clock.Now())
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.MatchedBy(func(request domain.LayerKeyRequest) bool {
		return request.Peer == h.bobPeer() && request.Network == layerNoticeNetwork && !request.Pinned.Present()
	})).Return(recordAndKey(live, h.bobKey(t)), nil).Once()

	sealed, err := h.sendAfterLookup(t.Context(), "first message")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, h.readAsBob(t, sealed, "first message"))
	stored := h.stored(t)
	if seq, required := stored.Standing.Required(); !required || seq != 3 {
		t.Fatalf("the positive answer did not require the layer: %+v", stored.Standing)
	}
	if !stored.CachedKey.Present() {
		t.Fatal("the fetched key was not cached")
	}
}

// Step C before D: when the requirement the answer calls for cannot be
// written, nothing is sealed under the answer — the message waits, as for a
// contact that did not answer, and the store's failure is the resolution's
// to log.
func TestProtectionSealsNothingWhenTheRequirementIsNotWritten(t *testing.T) {
	t.Parallel()
	store, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	failing := &failingUpdateStore{ContactLayerRequirements: store}
	h := newProtectionHarnessOver(t, failing, domain.DMProtectionPreferLayered)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(recordAndKey(answeredLive(h.bobsRecord(t, 3), h.clock.Now()), h.bobKey(t)), nil).Once()

	sealed, err := h.sendAfterLookup(t.Context(), "not without the requirement")
	requirePending(t, sealed, err)
	if _, required := h.stored(t).Standing.Required(); required {
		t.Fatal("a requirement the store refused to write was read back")
	}
}

var errRequirementWriteRefused = errors.New("test: the requirement write is refused")

type failingUpdateStore struct {
	ContactLayerRequirements
}

func (failingUpdateStore) Update(context.Context, domain.ContactLayerRequirementKey, domain.ContactLayerRequirementChange) (domain.ContactLayerRequirement, error) {
	return domain.ContactLayerRequirement{}, errRequirementWriteRefused
}

// Case 2 — a contact of this build offline, its record with the kind in
// the trust store, the key not cached: the requirement is written from the
// stored record, the key cannot be fetched, the message waits.
func TestProtectionOfflineContactWithARecordWaitsForTheKey(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(recordOnly(h.bobsRecord(t, 4)), node.ErrLayerKeyNotReceived).Once()

	sealed, err := h.sendAfterLookup(t.Context(), "waits for the key")
	requirePending(t, sealed, err)
	if _, required := h.stored(t).Standing.Required(); !required {
		t.Fatal("the stored record did not require the layer")
	}
}

// Case 2 with the key cached: an offline contact needs no answer, both
// layers at once.
func TestProtectionOfflineContactWithACachedKeySealsAtOnce(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	sealed, err := h.seal(t.Context(), "cached key")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, h.readAsBob(t, sealed, "cached key"))
}

// Case 3 — v2.6.72 online: its live answer lists no layer key. In
// prefer_layered that is classic at once, marked as sent without the
// layer; in require_layered the message waits.
func TestProtectionOldBuildOnline(t *testing.T) {
	t.Parallel()
	for policy, wantClassic := range map[domain.DMProtectionPolicy]bool{
		domain.DMProtectionPreferLayered:  true,
		domain.DMProtectionRequireLayered: false,
	} {
		t.Run(policy.String(), func(t *testing.T) {
			t.Parallel()
			h := newProtectionHarness(t, policy)
			h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
				Return(recordOnly(h.bobsOldBuildRecord(9)), node.ErrLayerKeyNotAnnounced).Once()
			sealed, err := h.sendAfterLookup(t.Context(), "to an old build")
			if !wantClassic {
				requirePending(t, sealed, err)
				return
			}
			if err != nil {
				t.Fatalf("seal: %v", err)
			}
			requireClassic(t, sealed.protection)
			requireClassic(t, h.readAsBob(t, sealed, "to an old build"))
		})
	}
}

// Case 4 — v2.6.72 offline (or any contact nothing is known about and that
// does not answer): no signal of either sign, so the message waits.
func TestProtectionUnknownSilentContactWaits(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Once()
	sealed, err := h.sendAfterLookup(t.Context(), "nobody answers")
	requirePending(t, sealed, err)
}

// A contact required and downgraded waits without asking anything.
func TestProtectionDowngradedContactWaits(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	recorder := newTestRecorder(h.store, h.clock.Now(), &syncBuffer{})
	if _, err := recorder.ApplyVerifiedRecord(t.Context(), h.key, h.bobsOldBuildRecord(8)); err != nil {
		t.Fatal(err)
	}
	if !h.stored(t).Downgraded.Present() {
		t.Fatal("fixture: the contact is not downgraded")
	}
	sealed, err := h.seal(t.Context(), "downgraded")
	requirePending(t, sealed, err)
}

// One recipient, one lookup: concurrent sends that need the contact's key
// share the call in flight, and each reads its outcome.
func TestProtectionOneLookupPerRecipient(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	release := make(chan struct{})
	entered := make(chan struct{})
	live := answeredLive(h.bobsRecord(t, 3), h.clock.Now())
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			close(entered)
			<-release
			return recordAndKey(live, h.bobKey(t)), nil
		}).Once()

	const senders = 4
	results := make(chan error, senders)
	go func() { _, err := h.sendAfterLookup(t.Context(), "first"); results <- err }()
	select {
	case <-entered:
	case err := <-results:
		t.Fatalf("the first sender did not ask the node: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the first sender did not ask the node")
	}
	for range senders - 1 {
		go func() { _, err := h.sendAfterLookup(t.Context(), "joined"); results <- err }()
	}
	// The joiners reach the lookup in flight before it ends.
	waitUntil(t, "every sender joined the lookup", func() bool { return h.protection.lookups.waiters(h.bobPeer()) == senders })
	close(release)
	for range senders {
		if err := <-results; err != nil {
			t.Fatalf("a sender that shared the lookup failed: %v", err)
		}
	}
}

// After a lookup that found nothing, the next sends within the pause do
// not ask again: they wait without holding the sender for another budget.
func TestProtectionDoesNotRepeatALookupWithinThePause(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Once()
	sealed, err := h.sendAfterLookup(t.Context(), "one")
	requirePending(t, sealed, err)
	sealed, err = h.sendAfterLookup(t.Context(), "two")
	requirePending(t, sealed, err)

	h.clock.advance(layerLookupPause + time.Second)
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).
		Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Once()
	sealed, err = h.sendAfterLookup(t.Context(), "after the pause")
	requirePending(t, sealed, err)
}

// A sender whose own wait ends before the lookup does is answered
// "pending"; the lookup goes on and its result is stored for the next send.
func TestProtectionLookupOutlivesAnImpatientSender(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	release := make(chan struct{})
	live := answeredLive(h.bobsRecord(t, 3), h.clock.Now())
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			<-release
			return recordAndKey(live, h.bobKey(t)), nil
		}).Once()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if answer := h.protection.awaitLookupAnswer(ctx, h.bobPeer()); answer != layerLookupNotRun {
		t.Fatalf("an impatient wait = %d, want not run", answer)
	}
	sealed, err := h.seal(t.Context(), "impatient")
	requirePending(t, sealed, err)
	close(release)
	waitUntil(t, "the lookup stored the key", func() bool { return h.stored(t).CachedKey.Present() })

	sealed, err = h.seal(t.Context(), "next")
	if err != nil {
		t.Fatalf("the next send did not use the key the lookup stored: %v", err)
	}
	requireLayered(t, sealed.protection)
}

// A record checked longer ago than a day is refreshed in the background:
// the send does not wait for it.
func TestProtectionRefreshesAStaleRecordWithoutWaiting(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	h.requireBobsKnown(t)
	h.clock.advance(layerRecordRefreshAge + time.Hour)
	release := make(chan struct{})
	asked := make(chan struct{})
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			close(asked)
			<-release
			return domain.LayerKeyResult{}, node.ErrLayerKeyNotReceived
		}).Once()

	sealed, err := h.seal(t.Context(), "stale record")
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	requireLayered(t, sealed.protection)
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the stale record was not refreshed")
	}
	close(release)
	waitUntil(t, "the background lookup ended", func() bool { return !h.protection.lookups.inFlight(h.bobPeer()) })
}

// A message to oneself is sealed under one's own key on both copies: no
// requirement is ever kept for oneself.
func TestProtectionSealsAMessageToOneself(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	self := domain.DMRecipient{Address: domain.PeerIdentityFromWire(h.alice.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(h.alice.BoxPublicKey)}
	sealed, err := h.protection.sealDirectMessage(t.Context(), self, h.message("note to self"), protectionTestID)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	reader, err := directmsg.NewEnvelopeReader(layerNoticeNetwork)
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(protectionTestID), Sender: h.alice.Address, Recipient: h.alice.Address}
	opened, err := reader.OpenForMessage(h.alice, ref, identity.PublicKeyBase64(h.alice.PublicKey), sealed.ciphertext)
	if err != nil || opened.Message.Body != "note to self" {
		t.Fatalf("the note to self is unreadable: %v", err)
	}
	requireLayered(t, domain.MessageProtectionOfEnvelope(opened.Protection))
}

// The QA dm-v2 branch is classic only, so it is refused for a contact the
// layer is required for, and allowed for one it is not.
func TestProtectionRefusesClassicOnlySealForARequiredContact(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	if err := h.protection.refuseClassicOnly(t.Context(), h.bobPeer()); err != nil {
		t.Fatalf("classic-only seal refused for a contact nothing is required of: %v", err)
	}
	h.requireBobsKnown(t)
	crypto := DMCrypto{id: h.alice, protection: h.protection}
	padded := domain.MessageRef{Topic: "dm ", ID: "id", Sender: " " + h.alice.Address, Recipient: h.bob.Address + " "}
	if err := crypto.admitRawOwnEnvelope(t.Context(), padded, "invalid"); !errors.Is(err, ErrClassicRefusedForRequiredLayer) {
		t.Fatalf("padded raw DM for a required contact: %v", err)
	}
	if err := h.protection.refuseClassicOnly(t.Context(), h.bobPeer()); !errors.Is(err, ErrClassicRefusedForRequiredLayer) {
		t.Fatalf("classic-only seal for a required contact = %v, want ErrClassicRefusedForRequiredLayer", err)
	}
}

func TestNewDMProtectionRefusesMissingDependencies(t *testing.T) {
	t.Parallel()
	alice := newEnvelopeIdentityForTest(t)
	store := NewMockContactLayerRequirements(t)
	valid := func() DMProtectionOpts {
		return DMProtectionOpts{Resolver: NewMockLayerKeyResolver(t), Requirements: store, Identity: alice,
			AuthorLayerKey: layerKeyOfForTest(t, alice), Network: layerNoticeNetwork,
			Policy: domain.DefaultDMProtectionPolicy, Clock: time.Now}
	}
	var nilNode *node.Service
	cases := map[string]func(*DMProtectionOpts){
		"no resolver":        func(o *DMProtectionOpts) { o.Resolver = nil },
		"a nil node":         func(o *DMProtectionOpts) { o.Resolver = nilNode },
		"no requirements":    func(o *DMProtectionOpts) { o.Requirements = nil },
		"no identity":        func(o *DMProtectionOpts) { o.Identity = nil },
		"no clock":           func(o *DMProtectionOpts) { o.Clock = nil },
		"no network":         func(o *DMProtectionOpts) { o.Network = "" },
		"no policy":          func(o *DMProtectionOpts) { o.Policy = 0 },
		"another author key": func(o *DMProtectionOpts) { o.AuthorLayerKey = layerKeyOfForTest(t, newEnvelopeIdentityForTest(t)) },
	}
	for name, mutate := range cases {
		opts := valid()
		mutate(&opts)
		if protection, err := NewDMProtection(opts); err == nil || protection != nil {
			t.Fatalf("%s: NewDMProtection = %v, %v; want a refusal", name, protection, err)
		}
	}
}

// The seal itself never waits for the contact's resolution: a contact that
// needs one is held at once, and the resolution is started for the queue
// that sends the message once it has answered.
func TestProtectionSealNeverWaitsForTheLookup(t *testing.T) {
	t.Parallel()
	h := newProtectionHarness(t, domain.DMProtectionPreferLayered)
	entered, release := make(chan struct{}), make(chan struct{})
	live := answeredLive(h.bobsRecord(t, 3), h.clock.Now())
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			close(entered)
			<-release
			return recordAndKey(live, h.bobKey(t)), nil
		}).Once()

	sealed, err := h.seal(t.Context(), "held at once")
	requirePending(t, sealed, err)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the held message started no resolution")
	}
	close(release)
	waitUntil(t, "the resolution stored the key", func() bool { return h.stored(t).CachedKey.Present() })
	sealed, err = h.seal(t.Context(), "after the resolution")
	if err != nil {
		t.Fatalf("seal after the resolution: %v", err)
	}
	requireLayered(t, sealed.protection)
}
