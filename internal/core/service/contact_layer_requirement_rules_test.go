package service

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_requirement_rules_test.go pins the merge rules of the
// contact layer requirement (docs/protocol/layered-encryption.md, "Contact
// layer requirement"): what a positive record, a live negative answer, a
// fetched key and an explicit release do to the stored state. The rules are
// pure, so every case is one call on a value.

var (
	ruleTestSelf = domain.PeerIdentityFromWire("aabbccdd11223344aabbccdd11223344aabbccdd")
	ruleTestPeer = domain.PeerIdentityFromWire("1122334455667788112233445566778811223344")
	ruleTestNow  = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
)

func ruleTestKey(t *testing.T) domain.ContactLayerRequirementKey {
	t.Helper()
	key, err := domain.NewContactLayerRequirementKey("corsa", ruleTestSelf, ruleTestPeer, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// ruleTestLayerKey is a well-formed kind-1 key of generation 1; fill makes
// two keys differ.
func ruleTestLayerKey(t *testing.T, fill byte) domain.LayerPublicKey {
	t.Helper()
	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, bytes.Repeat([]byte{fill}, 1184))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func announcementOfKey(key domain.LayerPublicKey) domain.LayerKeyAnnouncement {
	return domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: key.Gen, KID: key.KID}
}

func requireStanding(t *testing.T, got, want domain.LayerRequirementStanding) {
	t.Helper()
	if got != want {
		gotSeq, gotRequired := got.Required()
		wantSeq, wantRequired := want.Required()
		t.Fatalf("standing: required %v at %d, want required %v at %d (%+v vs %+v)", gotRequired, gotSeq, wantRequired, wantSeq, got, want)
	}
}

func TestPositiveRecordRequiresTheKindAndPinsTheKey(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	current := domain.NewContactLayerRequirement(ruleTestKey(t))
	current.ClassicUntilKeys = true

	merge, err := mergePositiveLayerRecord(current, 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if merge.outcome != layerSignalApplied {
		t.Fatalf("outcome = %s", merge.outcome)
	}
	next := merge.next
	requireStanding(t, next.Standing, domain.LayerRequiredSince(5))
	if kid, ok := next.Pins.Pinned(1); !ok || kid != key.KID {
		t.Fatalf("pin = %v, %v", kid, ok)
	}
	if next.ClassicUntilKeys {
		t.Fatal("a record with the kind did not clear the classic-until-keys mark")
	}
	if !next.CheckedAt.Valid() || !next.CheckedAt.Time().Equal(ruleTestNow) {
		t.Fatalf("checked at = %v", next.CheckedAt)
	}

	// The same kid again is no error and no conflict; a higher seq raises
	// the seq of the requirement, a lower one never lowers it.
	again, err := mergePositiveLayerRecord(next, 9, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil || again.outcome != layerSignalApplied {
		t.Fatalf("repeated record = %s, %v", again.outcome, err)
	}
	requireStanding(t, again.next.Standing, domain.LayerRequiredSince(9))
	older, err := mergePositiveLayerRecord(again.next, 2, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, older.next.Standing, domain.LayerRequiredSince(9))
}

// TestKeyConflictChangesOnlyTheCounter is §14 "Key conflict" for the merge:
// a record naming another kid for a pinned generation changes nothing but
// the conflict counter — not the pin, not the seq, not the downgrade, not
// the cached key.
func TestKeyConflictChangesOnlyTheCounter(t *testing.T) {
	pinned := ruleTestLayerKey(t, 1)
	forged := ruleTestLayerKey(t, 2)
	current := domain.NewContactLayerRequirement(ruleTestKey(t))
	first, err := mergePositiveLayerRecord(current, 5, []domain.LayerKeyAnnouncement{announcementOfKey(pinned)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := cacheVerifiedLayerKey(first.next, pinned)
	if err != nil {
		t.Fatal(err)
	}
	stored.Downgraded = domain.Some(domain.IdentityRecordSeq(7))

	merge, err := mergePositiveLayerRecord(stored, 20, []domain.LayerKeyAnnouncement{announcementOfKey(forged)}, ruleTestNow.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if merge.outcome != layerSignalKeyConflict || len(merge.conflicts) != 1 || merge.conflicts[0] != 1 {
		t.Fatalf("outcome = %s, conflicts %v", merge.outcome, merge.conflicts)
	}
	next := merge.next
	if next.KeyConflicts != stored.KeyConflicts+1 {
		t.Fatalf("conflicts = %d, want %d", next.KeyConflicts, stored.KeyConflicts+1)
	}
	if kid, _ := next.Pins.Pinned(1); kid != pinned.KID {
		t.Fatal("a conflicting record replaced the pin")
	}
	requireStanding(t, next.Standing, stored.Standing)
	if next.Downgraded != stored.Downgraded || next.CheckedAt != stored.CheckedAt {
		t.Fatal("a conflicting record changed the state beyond its counter")
	}
	if cached, ok := next.CachedKey.Get(); !ok || cached.KID != pinned.KID {
		t.Fatal("a conflicting record dropped the pinned key")
	}
}

func TestLayerKeyIsCachedOnlyUnderItsPin(t *testing.T) {
	pinned := ruleTestLayerKey(t, 1)
	other := ruleTestLayerKey(t, 2)
	unpinned := domain.NewContactLayerRequirement(ruleTestKey(t))
	if _, err := cacheVerifiedLayerKey(unpinned, pinned); !errors.Is(err, errLayerKeyNotPinned) {
		t.Fatalf("caching without a pin = %v, want errLayerKeyNotPinned", err)
	}

	merge, err := mergePositiveLayerRecord(unpinned, 5, []domain.LayerKeyAnnouncement{announcementOfKey(pinned)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cacheVerifiedLayerKey(merge.next, other); !errors.Is(err, errLayerKeyNotPinned) {
		t.Fatalf("caching another key = %v, want errLayerKeyNotPinned", err)
	}
	// A key whose bytes no longer hash to its own id is refused before the
	// pin is even asked.
	tampered := pinned
	tampered.EK = bytes.Repeat([]byte{9}, 1184)
	if _, err := cacheVerifiedLayerKey(merge.next, tampered); !errors.Is(err, errLayerKeyNotPinned) {
		t.Fatalf("caching a tampered key = %v, want errLayerKeyNotPinned", err)
	}

	cached, err := cacheVerifiedLayerKey(merge.next, pinned)
	if err != nil {
		t.Fatalf("caching the pinned key: %v", err)
	}
	if got, ok := cached.CachedKey.Get(); !ok || got.KID != pinned.KID {
		t.Fatal("the pinned key was not cached")
	}
}

// TestDowngradeDoesNotExpireAndOldRecordsDoNotClearIt: "downgraded" keeps
// its seq, no amount of time clears it, and a record with the kind clears
// it only with a seq above the stored one.
func TestDowngradeDoesNotExpireAndOldRecordsDoNotClearIt(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	required, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}

	negative := mergeNegativeLayerAnswer(required.next, domain.NegativeLayerSignal{Seq: 8, At: ruleTestNow}, ruleTestNow)
	if negative.outcome != layerSignalApplied {
		t.Fatalf("negative outcome = %s", negative.outcome)
	}
	if seq, ok := negative.next.Downgraded.Get(); !ok || seq != 8 {
		t.Fatalf("downgraded = %d, %v, want 8", seq, ok)
	}
	requireStanding(t, negative.next.Standing, domain.LayerRequiredSince(5))

	// A day and a year later nothing about it has changed: the merge never
	// expires it, and a stale copy of the old record does not clear it.
	for _, later := range []time.Duration{25 * time.Hour, 365 * 24 * time.Hour} {
		for _, seq := range []domain.IdentityRecordSeq{5, 8} {
			old, err := mergePositiveLayerRecord(negative.next, seq, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow.Add(later))
			if err != nil {
				t.Fatal(err)
			}
			if got, ok := old.next.Downgraded.Get(); !ok || got != 8 {
				t.Fatalf("a record of seq %d after %s cleared the downgrade", seq, later)
			}
		}
	}

	upgraded, err := mergePositiveLayerRecord(negative.next, 9, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if upgraded.next.Downgraded.Present() {
		t.Fatal("a record with the kind and a higher seq did not clear the downgrade")
	}
	requireStanding(t, upgraded.next.Standing, domain.LayerRequiredSince(9))
}

func TestNegativeAnswerIsKeptWithItsSeqAndTime(t *testing.T) {
	current := domain.NewContactLayerRequirement(ruleTestKey(t))
	at := ruleTestNow.Add(-time.Hour)

	merge := mergeNegativeLayerAnswer(current, domain.NegativeLayerSignal{Seq: 3, At: at}, ruleTestNow)
	if merge.outcome != layerSignalApplied {
		t.Fatalf("outcome = %s", merge.outcome)
	}
	signal, ok := merge.next.LastNegative.Get()
	if !ok || signal.Seq != 3 || !signal.At.Equal(at) {
		t.Fatalf("negative = %+v, %v", signal, ok)
	}
	requireStanding(t, merge.next.Standing, domain.LayerNeverRequired())
	if merge.next.Downgraded.Present() {
		t.Fatal("a negative answer downgraded a contact that never required the kind")
	}

	// An answer older than the freshness window is no signal at all.
	stale := mergeNegativeLayerAnswer(current, domain.NegativeLayerSignal{Seq: 3, At: ruleTestNow.Add(-25 * time.Hour)}, ruleTestNow)
	if stale.outcome != layerSignalStale || stale.next.LastNegative.Present() {
		t.Fatalf("stale answer = %s, stored %v", stale.outcome, stale.next.LastNegative.Present())
	}
	// Nor is one whose record is older than the best known.
	outdated := mergeNegativeLayerAnswer(merge.next, domain.NegativeLayerSignal{Seq: 2, At: ruleTestNow}, ruleTestNow)
	if outdated.outcome != layerSignalOutdated {
		t.Fatalf("outdated answer = %s", outdated.outcome)
	}
	if got, _ := outdated.next.LastNegative.Get(); got.Seq != 3 {
		t.Fatal("an outdated answer replaced the newer one")
	}
}

// TestNegativeAnswerAtTheRequiredSeqIsNoDowngrade: the contact downgrades
// only with a seq above the one that required the kind.
func TestNegativeAnswerAtTheRequiredSeqIsNoDowngrade(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	required, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	merge := mergeNegativeLayerAnswer(required.next, domain.NegativeLayerSignal{Seq: 5, At: ruleTestNow}, ruleTestNow)
	if merge.next.Downgraded.Present() {
		t.Fatal("a negative answer at the required seq downgraded the contact")
	}
	requireStanding(t, merge.next.Standing, domain.LayerRequiredSince(5))
}

// TestRequirementIsMonotonic: no signal removes the requirement; only the
// explicit release does, and after it only a record with the kind and a
// higher seq makes the kind required again.
func TestRequirementIsMonotonic(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	required, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	afterNegative := mergeNegativeLayerAnswer(required.next, domain.NegativeLayerSignal{Seq: 30, At: ruleTestNow}, ruleTestNow)
	requireStanding(t, afterNegative.next.Standing, domain.LayerRequiredSince(5))

	released, changed := releaseLayerRequirement(afterNegative.next, 6)
	if !changed {
		t.Fatal("the release of a required kind changed nothing")
	}
	// Released at the best seq known, not below it: the negative answer of
	// seq 30 is known, so a record of seq 30 or lower is not newer.
	requireStanding(t, released.Standing, domain.LayerRequirementReleasedAt(30))
	if kid, ok := released.Pins.Pinned(1); !ok || kid != key.KID {
		t.Fatal("the release removed a pin")
	}
	released.KeyConflicts = 4
	if again, changed := releaseLayerRequirement(released, 40); changed || again.Standing != released.Standing {
		t.Fatal("releasing a released requirement changed it")
	}

	for _, seq := range []domain.IdentityRecordSeq{5, 30} {
		old, err := mergePositiveLayerRecord(released, seq, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
		if err != nil {
			t.Fatal(err)
		}
		requireStanding(t, old.next.Standing, domain.LayerRequirementReleasedAt(30))
		if old.next.KeyConflicts != 4 {
			t.Fatal("a record after the release reset the conflict counter")
		}
	}
	again, err := mergePositiveLayerRecord(released, 31, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, again.next.Standing, domain.LayerRequiredSince(31))

	never := domain.NewContactLayerRequirement(ruleTestKey(t))
	if same, changed := releaseLayerRequirement(never, 3); changed || same.Standing != never.Standing {
		t.Fatal("releasing a kind that was never required changed it")
	}
}

// TestPositiveRecordWithAnUnsupportedGenerationPinsIt: a newer build's
// generation is pinned for good, but is not what this build uses.
func TestPositiveRecordWithAnUnsupportedGenerationPinsIt(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	newer := domain.LayerKeyAnnouncement{Kind: domain.LayerKindMLKEM768, Gen: 3, KID: domain.LayerKeyIDOf([]byte("generation three"))}
	merge, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5,
		[]domain.LayerKeyAnnouncement{announcementOfKey(key), newer}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if kid, ok := merge.next.Pins.Pinned(3); !ok || kid != newer.KID {
		t.Fatal("the newer generation was not pinned")
	}
	if gen, kid, ok := merge.next.BestPinned(); !ok || gen != 1 || kid != key.KID {
		t.Fatalf("best pinned = %d, %v, %v", gen, kid, ok)
	}
	if _, err := mergePositiveLayerRecord(merge.next, 6, []domain.LayerKeyAnnouncement{{Kind: domain.LayerKindClassic, Gen: 1, KID: key.KID}}, ruleTestNow); err == nil {
		t.Fatal("an announcement of another kind was merged")
	}
}

// TestUnreadableNoticeDowngradesAtTheBestKnownSeq: an authenticated
// decrypt_failed without an outer-layer outcome about a layered message is
// the contact downgrading. It is kept at the best seq known when it came, so
// the record that required the layer — or any older copy — does not clear
// it, and only a record with the kind and a higher seq does. Everything else
// the state holds stays, and a repeat changes nothing.
func TestUnreadableNoticeDowngradesAtTheBestKnownSeq(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	required, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := cacheVerifiedLayerKey(required.next, key)
	if err != nil {
		t.Fatal(err)
	}

	downgraded := downgradeOnUnreadableNotice(cached)
	if seq, ok := downgraded.Downgraded.Get(); !ok || seq != 5 {
		t.Fatalf("downgraded = %d, %v; want at the required seq 5", seq, ok)
	}
	requireStanding(t, downgraded.Standing, domain.LayerRequiredSince(5))
	if !reflect.DeepEqual(downgraded.Pins, cached.Pins) || !downgraded.CachedKey.Present() || downgraded.CheckedAt != cached.CheckedAt {
		t.Fatalf("the notice changed more than the downgrade: %+v", downgraded)
	}
	if again := downgradeOnUnreadableNotice(downgraded); again.Downgraded != downgraded.Downgraded {
		t.Fatalf("a repeat moved the downgrade: %+v", again.Downgraded)
	}

	stale, err := mergePositiveLayerRecord(downgraded, 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow.Add(48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if !stale.next.Downgraded.Present() {
		t.Fatal("the record that required the layer cleared a downgrade it came before")
	}
	upgraded, err := mergePositiveLayerRecord(downgraded, 6, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if upgraded.next.Downgraded.Present() {
		t.Fatal("a record with the kind and a higher seq did not clear the downgrade")
	}

	// A later live answer already downgraded the contact at a higher seq:
	// the notice keeps that one.
	negative := mergeNegativeLayerAnswer(cached, domain.NegativeLayerSignal{Seq: 8, At: ruleTestNow}, ruleTestNow)
	if seq, _ := downgradeOnUnreadableNotice(negative.next).Downgraded.Get(); seq != 8 {
		t.Fatalf("downgraded = %d; want the higher seq 8 kept", seq)
	}

	// Nothing known of the contact's records: any record with the kind
	// clears it.
	unknown := downgradeOnUnreadableNotice(domain.NewContactLayerRequirement(ruleTestKey(t)))
	if seq, ok := unknown.Downgraded.Get(); !ok || seq != 0 {
		t.Fatalf("downgraded without a known seq = %d, %v; want 0", seq, ok)
	}
}
