package service

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/layerrequirement"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

// contact_layer_requirement_recorder_test.go runs the merge rules through
// the recorder: which signal a verified record is, what reaches the store,
// what is logged, and that the result survives reopening the database.

// syncBuffer is a log sink the recorder may write from any goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newTestRecorder(store ContactLayerRequirements, now time.Time, sink *syncBuffer) *contactLayerRequirementRecorder {
	return newContactLayerRequirementRecorder(contactLayerRequirementRecorderOpts{
		Store: store,
		Clock: func() time.Time { return now },
		Log:   zerolog.New(sink),
	})
}

func openRequirementStore(t *testing.T, path string) (*layerrequirement.Store, func()) {
	t.Helper()
	database, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: path,
		Owner:        ruleTestSelf,
		Catalog:      migrations.Catalog(),
	})
	if err != nil {
		t.Fatalf("open state database: %v", err)
	}
	closeOnce := sync.OnceFunc(func() { _ = database.Close() })
	t.Cleanup(closeOnce)
	return layerrequirement.NewStore(database.Executor()), closeOnce
}

func recordListing(t *testing.T, seq domain.IdentityRecordSeq, keys ...domain.LayerPublicKey) domain.VerifiedRecordView {
	t.Helper()
	announcements := make([]domain.LayerKeyAnnouncement, 0, len(keys))
	for _, key := range keys {
		announcements = append(announcements, announcementOfKey(key))
	}
	return domain.VerifiedRecordView{
		Peer:      ruleTestPeer,
		Seq:       seq,
		LayerKeys: domain.DeclaredRecordLayerKeys(announcements, nil),
		StoredAt:  ruleTestNow,
	}
}

func liveRecordWithoutKeys(seq domain.IdentityRecordSeq, at time.Time) domain.VerifiedRecordView {
	return domain.VerifiedRecordView{
		Peer:       ruleTestPeer,
		Seq:        seq,
		LayerKeys:  domain.AbsentRecordLayerKeys(),
		StoredAt:   at,
		LiveAnswer: domain.TimeOf(at),
	}
}

// TestRequirementsSurviveReopeningTheDatabase is §14 "Restore — saved
// database": the requirement, its pin, its cached key and its downgrade are
// read back whole after the database is closed and opened again.
func TestRequirementsSurviveReopeningTheDatabase(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.db")
	key := ruleTestKey(t)
	layerKey := ruleTestLayerKey(t, 1)

	store, closeStore := openRequirementStore(t, path)
	recorder := newTestRecorder(store, ruleTestNow, &syncBuffer{})
	ctx := context.Background()
	if _, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 5, layerKey)); err != nil {
		t.Fatalf("positive record: %v", err)
	}
	if _, err := recorder.CacheLayerKey(ctx, key, layerKey); err != nil {
		t.Fatalf("cache key: %v", err)
	}
	if _, err := recorder.ApplyVerifiedRecord(ctx, key, liveRecordWithoutKeys(8, ruleTestNow)); err != nil {
		t.Fatalf("negative answer: %v", err)
	}
	closeStore()

	reopened, _ := openRequirementStore(t, path)
	got, err := reopened.Load(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, got.Standing, domain.LayerRequiredSince(5))
	if kid, ok := got.Pins.Pinned(1); !ok || kid != layerKey.KID {
		t.Fatal("the pin did not survive")
	}
	if cached, ok := got.CachedKey.Get(); !ok || cached.KID != layerKey.KID {
		t.Fatal("the cached key did not survive")
	}
	if seq, ok := got.Downgraded.Get(); !ok || seq != 8 {
		t.Fatal("the downgrade did not survive")
	}
	if signal, ok := got.LastNegative.Get(); !ok || signal.Seq != 8 || !signal.At.Equal(ruleTestNow) {
		t.Fatalf("the negative answer did not survive: %+v", signal)
	}
}

// TestRecorderKeyConflictChangesOnlyTheCounterAndWarns is §14 "Key
// conflict" through the recorder: the store sees one update whose result
// differs from what was stored only by the counter, and the warning names
// the contact and the generation.
func TestRecorderKeyConflictChangesOnlyTheCounterAndWarns(t *testing.T) {
	t.Parallel()
	fx := newRequirementFixtures(t)
	stored := fx.keyKnown()
	forged := ruleTestLayerKey(t, 2)

	store := NewMockContactLayerRequirements(t)
	var written domain.ContactLayerRequirement
	store.EXPECT().Update(mock.Anything, stored.Key, mock.Anything).RunAndReturn(
		func(_ context.Context, _ domain.ContactLayerRequirementKey, change domain.ContactLayerRequirementChange) (domain.ContactLayerRequirement, error) {
			next, err := change(stored)
			written = next
			return next, err
		}).Once()

	sink := &syncBuffer{}
	recorder := newTestRecorder(store, ruleTestNow.Add(time.Hour), sink)
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), stored.Key, recordListing(t, 40, forged)); err != nil {
		t.Fatalf("conflicting record: %v", err)
	}

	if written.KeyConflicts != stored.KeyConflicts+1 {
		t.Fatalf("conflicts = %d", written.KeyConflicts)
	}
	conflictFree := written
	conflictFree.KeyConflicts = stored.KeyConflicts
	requireStanding(t, conflictFree.Standing, stored.Standing)
	if kid, _ := conflictFree.Pins.Pinned(1); kid != fx.key.KID || conflictFree.CheckedAt != stored.CheckedAt || conflictFree.ClassicUntilKeys != stored.ClassicUntilKeys {
		t.Fatal("a conflicting record changed the stored state beyond its counter")
	}

	logged := sink.String()
	for _, want := range []string{`"level":"warn"`, ruleTestPeer.String(), `"gen":1`, "layer_key_conflict"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("the conflict warning lacks %s: %s", want, logged)
		}
	}
}

// TestRecordWithoutASignalIsNotWritten: a holder's record without the kind
// and a damaged field say nothing about the kind — the store is read and
// not written.
func TestRecordWithoutASignalIsNotWritten(t *testing.T) {
	t.Parallel()
	key := ruleTestKey(t)
	holder := liveRecordWithoutKeys(4, ruleTestNow)
	holder.LiveAnswer = domain.OptionalTime{}
	damaged := recordListing(t, 4)
	damaged.LayerKeys = domain.DamagedRecordLayerKeys()
	damaged.LiveAnswer = domain.TimeOf(ruleTestNow)

	for name, record := range map[string]domain.VerifiedRecordView{
		"holder without the kind": holder,
		"damaged field, live":     damaged,
	} {
		store := NewMockContactLayerRequirements(t)
		store.EXPECT().Load(mock.Anything, key).Return(domain.NewContactLayerRequirement(key), nil).Once()
		recorder := newTestRecorder(store, ruleTestNow, &syncBuffer{})
		if _, err := recorder.ApplyVerifiedRecord(context.Background(), key, record); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestRecordOfAnotherContactIsRefused(t *testing.T) {
	t.Parallel()
	key := ruleTestKey(t)
	record := recordListing(t, 4, ruleTestLayerKey(t, 1))
	record.Peer = domain.PeerIdentityFromWire("9988776655443322998877665544332299887766")
	recorder := newTestRecorder(NewMockContactLayerRequirements(t), ruleTestNow, &syncBuffer{})
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), key, record); !errors.Is(err, errLayerRecordOfAnotherContact) {
		t.Fatalf("another contact's record = %v, want errLayerRecordOfAnotherContact", err)
	}
}

// TestCachingAKeyThatFailsThePinWritesNothing: SHA-256(ek) must name the
// pinned kid of its generation, or the stored state stays as it was.
func TestCachingAKeyThatFailsThePinWritesNothing(t *testing.T) {
	t.Parallel()
	store, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	recorder := newTestRecorder(store, ruleTestNow, &syncBuffer{})
	key := ruleTestKey(t)
	pinned := ruleTestLayerKey(t, 1)
	ctx := context.Background()
	if _, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 5, pinned)); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.CacheLayerKey(ctx, key, ruleTestLayerKey(t, 2)); !errors.Is(err, errLayerKeyNotPinned) {
		t.Fatalf("caching another key = %v, want errLayerKeyNotPinned", err)
	}
	got, err := store.Load(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.CachedKey.Present() {
		t.Fatal("a key that fails its pin was cached")
	}
}

// TestReleaseThroughTheRecorder: the release is stored, and only a record
// with the kind and a seq above the release makes the kind required again.
func TestReleaseThroughTheRecorder(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.db")
	store, closeStore := openRequirementStore(t, path)
	recorder := newTestRecorder(store, ruleTestNow, &syncBuffer{})
	key := ruleTestKey(t)
	layerKey := ruleTestLayerKey(t, 1)
	ctx := context.Background()
	if _, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 5, layerKey)); err != nil {
		t.Fatal(err)
	}
	released, err := recorder.ReleaseRequirement(ctx, key, 5)
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, released.Standing, domain.LayerRequirementReleasedAt(5))
	closeStore()

	reopened, _ := openRequirementStore(t, path)
	recorder = newTestRecorder(reopened, ruleTestNow, &syncBuffer{})
	same, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 5, layerKey))
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, same.Standing, domain.LayerRequirementReleasedAt(5))
	again, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 6, layerKey))
	if err != nil {
		t.Fatal(err)
	}
	requireStanding(t, again.Standing, domain.LayerRequiredSince(6))
}

// TestUnreadableNoticeDowngradeIsStoredAndLogged: the recorder stores the
// downgrade a decrypt_failed without an outer-layer outcome stands for, and
// names its source in the log line, so a reader can tell it from the one a
// live answer of the contact's node set.
func TestUnreadableNoticeDowngradeIsStoredAndLogged(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.db")
	store, _ := openRequirementStore(t, path)
	sink := &syncBuffer{}
	recorder := newTestRecorder(store, ruleTestNow, sink)
	key := ruleTestKey(t)
	ctx := context.Background()
	if _, err := recorder.ApplyVerifiedRecord(ctx, key, recordListing(t, 5, ruleTestLayerKey(t, 1))); err != nil {
		t.Fatal(err)
	}
	stored, err := recorder.MarkDowngradedByUnreadableNotice(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if seq, ok := stored.Downgraded.Get(); !ok || seq != 5 {
		t.Fatalf("downgraded = %d, %v", seq, ok)
	}
	if reread, err := store.Load(ctx, key); err != nil || !reread.Downgraded.Present() {
		t.Fatalf("the downgrade was not stored: %+v, %v", reread.Downgraded, err)
	}
	logged := sink.String()
	for _, want := range []string{ruleTestPeer.String(), `"downgraded_seq":5`, `"source":"decrypt_failed"`, "layer_contact_downgraded"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("the downgrade line lacks %s: %s", want, logged)
		}
	}
}
