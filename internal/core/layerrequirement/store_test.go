package layerrequirement

import (
	"bytes"
	"context"
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

var (
	testSelf = domain.PeerIdentityFromWire("aabbccdd11223344aabbccdd11223344aabbccdd")
	testPeer = domain.PeerIdentityFromWire("1122334455667788112233445566778811223344")
)

// openTestStore opens the shared state database at path through the real
// storage layer and migration catalog: the queries here and the tables of
// migration 0010 must be the same schema, and a test-only table is how they
// would drift apart.
func openTestStore(t *testing.T, path string) (*Store, func()) {
	t.Helper()
	database, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: path,
		Owner:        testSelf,
		Catalog:      migrations.Catalog(),
	})
	if err != nil {
		t.Fatalf("open state database: %v", err)
	}
	closeOnce := sync.OnceFunc(func() { _ = database.Close() })
	t.Cleanup(closeOnce)
	return NewStore(database.Executor()), closeOnce
}

func newTestStore(t *testing.T) *Store {
	t.Helper()
	store, _ := openTestStore(t, filepath.Join(t.TempDir(), "state.db"))
	return store
}

func testKey(t *testing.T, peer domain.PeerIdentity) domain.ContactLayerRequirementKey {
	t.Helper()
	key, err := domain.NewContactLayerRequirementKey("corsa", testSelf, peer, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func testLayerKey(t *testing.T, fill byte) domain.LayerPublicKey {
	t.Helper()
	key, err := domain.NewLayerPublicKey(domain.LayerKindMLKEM768, 1, bytes.Repeat([]byte{fill}, 1184))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// replaceWith is a change that ignores what is stored and writes next.
func replaceWith(next domain.ContactLayerRequirement) domain.ContactLayerRequirementChange {
	return func(domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) { return next, nil }
}

// fullRequirement states every optional part, so a round trip that drops
// one is visible.
func fullRequirement(t *testing.T, key domain.ContactLayerRequirementKey, required domain.LayerRequirementStanding) domain.ContactLayerRequirement {
	t.Helper()
	cached := testLayerKey(t, 5)
	pins, err := domain.NewLayerKeyPins(map[domain.LayerGeneration]domain.LayerKeyID{
		1: cached.KID,
		2: domain.LayerKeyIDOf([]byte("generation two")),
	})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 12, 10, 30, 15, 123456789, time.UTC)
	requirement := domain.NewContactLayerRequirement(key)
	requirement.Standing = required
	requirement.Pins = pins
	requirement.CachedKey = domain.Some(cached)
	requirement.Downgraded = domain.Some(domain.IdentityRecordSeq(math.MaxUint64))
	requirement.LastNegative = domain.Some(domain.NegativeLayerSignal{Seq: 0, At: at})
	requirement.KeyConflicts = 3
	requirement.CheckedAt = domain.TimeOf(at.Add(time.Minute))
	requirement.ClassicUntilKeys = true
	requirement.FileKeyRequired = true
	return requirement
}

func requireSameRequirement(t *testing.T, got, want domain.ContactLayerRequirement) {
	t.Helper()
	if got.Key != want.Key {
		t.Fatalf("key = %+v, want %+v", got.Key, want.Key)
	}
	if got.Standing != want.Standing {
		t.Fatalf("standing = %+v, want %+v", got.Standing, want.Standing)
	}
	gotPins, wantPins := got.Pins.ByGeneration(), want.Pins.ByGeneration()
	if len(gotPins) != len(wantPins) {
		t.Fatalf("pins = %v, want %v", gotPins, wantPins)
	}
	for gen, kid := range wantPins {
		if gotPins[gen] != kid {
			t.Fatalf("pin of generation %d = %v, want %v", gen, gotPins[gen], kid)
		}
	}
	gotKey, gotCached := got.CachedKey.Get()
	wantKey, wantCached := want.CachedKey.Get()
	if gotCached != wantCached || (wantCached && (gotKey.Kind != wantKey.Kind || gotKey.Gen != wantKey.Gen || gotKey.KID != wantKey.KID || !bytes.Equal(gotKey.EK, wantKey.EK))) {
		t.Fatalf("cached key = %v %+v, want %v %+v", gotCached, gotKey.KID, wantCached, wantKey.KID)
	}
	if got.Downgraded != want.Downgraded {
		t.Fatalf("downgraded = %+v, want %+v", got.Downgraded, want.Downgraded)
	}
	gotNegative, gotHas := got.LastNegative.Get()
	wantNegative, wantHas := want.LastNegative.Get()
	if gotHas != wantHas || gotNegative.Seq != wantNegative.Seq || !gotNegative.At.Equal(wantNegative.At) {
		t.Fatalf("negative = %v %+v, want %v %+v", gotHas, gotNegative, wantHas, wantNegative)
	}
	if !got.CheckedAt.Equal(want.CheckedAt) {
		t.Fatalf("checked at = %v, want %v", got.CheckedAt, want.CheckedAt)
	}
	if got.KeyConflicts != want.KeyConflicts || got.ClassicUntilKeys != want.ClassicUntilKeys || got.FileKeyRequired != want.FileKeyRequired {
		t.Fatalf("flags = %d/%v/%v, want %d/%v/%v", got.KeyConflicts, got.ClassicUntilKeys, got.FileKeyRequired,
			want.KeyConflicts, want.ClassicUntilKeys, want.FileKeyRequired)
	}
}

func TestLoadOfAnUnknownContactIsANewRequirement(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)

	got, err := store.Load(context.Background(), key)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	requireSameRequirement(t, got, domain.NewContactLayerRequirement(key))
}

func TestUpdateRoundTripsEveryPart(t *testing.T) {
	t.Parallel()
	for name, standing := range map[string]domain.LayerRequirementStanding{
		"required": domain.LayerRequiredSince(math.MaxUint64 - 1),
		"released": domain.LayerRequirementReleasedAt(7),
		"never":    domain.LayerNeverRequired(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			key := testKey(t, testPeer)
			want := fullRequirement(t, key, standing)

			written, err := store.Update(context.Background(), key, replaceWith(want))
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			requireSameRequirement(t, written, want)
			got, err := store.Load(context.Background(), key)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			requireSameRequirement(t, got, want)
		})
	}
}

// TestUpdateHandsTheChangeWhatIsStored: the change decides from the stored
// state, not from a copy the caller read earlier.
func TestUpdateHandsTheChangeWhatIsStored(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)
	want := fullRequirement(t, key, domain.LayerRequiredSince(4))
	if _, err := store.Update(context.Background(), key, replaceWith(want)); err != nil {
		t.Fatal(err)
	}
	var seen domain.ContactLayerRequirement
	if _, err := store.Update(context.Background(), key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		seen = current
		return current, nil
	}); err != nil {
		t.Fatal(err)
	}
	requireSameRequirement(t, seen, want)
}

func TestPinsAreWrittenOnceAndNeverChanged(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)
	first := fullRequirement(t, key, domain.LayerRequiredSince(4))
	if _, err := store.Update(context.Background(), key, replaceWith(first)); err != nil {
		t.Fatal(err)
	}

	// The same pins again are no error: a repeated record pins nothing new.
	if _, err := store.Update(context.Background(), key, replaceWith(first)); err != nil {
		t.Fatalf("repeating the pins: %v", err)
	}

	rewritten := first
	other, err := domain.NewLayerKeyPins(map[domain.LayerGeneration]domain.LayerKeyID{
		1: domain.LayerKeyIDOf([]byte("a forged key")),
		2: domain.LayerKeyIDOf([]byte("generation two")),
	})
	if err != nil {
		t.Fatal(err)
	}
	rewritten.Pins = other
	rewritten.KeyConflicts = 99
	if _, err := store.Update(context.Background(), key, replaceWith(rewritten)); !errors.Is(err, ErrPinChanged) {
		t.Fatalf("rewriting a pin = %v, want ErrPinChanged", err)
	}

	dropped := first
	dropped.Pins = domain.LayerKeyPins{}
	dropped.KeyConflicts = 99
	if _, err := store.Update(context.Background(), key, replaceWith(dropped)); !errors.Is(err, ErrPinChanged) {
		t.Fatalf("dropping a pin = %v, want ErrPinChanged", err)
	}

	// Neither refused update left anything behind, not even its other parts.
	got, err := store.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	requireSameRequirement(t, got, first)
}

func TestARefusedChangeWritesNothing(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)
	refusal := errors.New("the rule refused")

	_, err := store.Update(context.Background(), key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		return fullRequirement(t, key, domain.LayerRequiredSince(1)), refusal
	})
	if !errors.Is(err, refusal) {
		t.Fatalf("Update = %v, want the change's error", err)
	}
	got, err := store.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	requireSameRequirement(t, got, domain.NewContactLayerRequirement(key))

	// A change may not move the state to another contact's key.
	elsewhere := fullRequirement(t, testKey(t, domain.PeerIdentityFromWire("9988776655443322998877665544332299887766")), domain.LayerRequiredSince(1))
	if _, err := store.Update(context.Background(), key, replaceWith(elsewhere)); !errors.Is(err, ErrKeyChanged) {
		t.Fatalf("moving the state = %v, want ErrKeyChanged", err)
	}
	// Nor write a standing that is none of the three.
	unset := fullRequirement(t, key, domain.LayerRequiredSince(1))
	unset.Standing = domain.LayerRequirementStanding{}
	if _, err := store.Update(context.Background(), key, replaceWith(unset)); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
		t.Fatalf("an unset standing = %v, want ErrInvalidContactLayerRequirement", err)
	}
}

func TestKeysAreScopedByNetworkSelfPeerAndKind(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)
	if _, err := store.Update(context.Background(), key, replaceWith(fullRequirement(t, key, domain.LayerRequiredSince(4)))); err != nil {
		t.Fatal(err)
	}
	otherNetwork, err := domain.NewContactLayerRequirementKey("corsa-test", testSelf, testPeer, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	otherSelf, err := domain.NewContactLayerRequirementKey("corsa", domain.PeerIdentityFromWire("ffeeddccbbaa99887766ffeeddccbbaa99887766"), testPeer, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	for name, other := range map[string]domain.ContactLayerRequirementKey{
		"other network": otherNetwork,
		"other self":    otherSelf,
		"other peer":    testKey(t, domain.PeerIdentityFromWire("9988776655443322998877665544332299887766")),
	} {
		got, err := store.Load(context.Background(), other)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		requireSameRequirement(t, got, domain.NewContactLayerRequirement(other))
	}
}

func TestAnInvalidKeyIsRefused(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	invalid := domain.ContactLayerRequirementKey{Network: "corsa", Self: testSelf, Peer: testPeer, Kind: domain.LayerKindClassic}
	if _, err := store.Load(context.Background(), invalid); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
		t.Fatalf("Load = %v, want ErrInvalidContactLayerRequirement", err)
	}
	if _, err := store.Update(context.Background(), invalid, replaceWith(domain.ContactLayerRequirement{Key: invalid})); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
		t.Fatalf("Update = %v, want ErrInvalidContactLayerRequirement", err)
	}
}

// TestRequirementsSurviveReopening: the requirement is durable — closing the
// database and opening the same file reads it back whole.
func TestRequirementsSurviveReopening(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.db")
	key := testKey(t, testPeer)
	want := fullRequirement(t, key, domain.LayerRequiredSince(12))

	first, closeFirst := openTestStore(t, path)
	if _, err := first.Update(context.Background(), key, replaceWith(want)); err != nil {
		t.Fatal(err)
	}
	closeFirst()

	reopened, _ := openTestStore(t, path)
	got, err := reopened.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	requireSameRequirement(t, got, want)
}

// TestConcurrentUpdatesAreSerialised: every change sees the result of the
// one before it, so no increment is lost between a read and a write.
func TestConcurrentUpdatesAreSerialised(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	key := testKey(t, testPeer)
	const writers = 16

	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.Update(context.Background(), key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
				current.KeyConflicts++
				return current, nil
			})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
	}
	got, err := store.Load(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if got.KeyConflicts != writers {
		t.Fatalf("key conflicts = %d after %d increments", got.KeyConflicts, writers)
	}
}

func TestMainnet33Preserves32PinsOnFirstWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	store, closeStore := openTestStore(t, path)
	key := testKey(t, testPeer)
	key.Network = domain.LegacyMainnetID
	old := fullRequirement(t, key, domain.LayerRequiredSince(4))
	old.Pins, _ = domain.NewLayerKeyPins(map[domain.LayerGeneration]domain.LayerKeyID{1: testLayerKey(t, 5).KID})
	if _, err := store.Update(t.Context(), key, replaceWith(old)); err != nil {
		t.Fatal(err)
	}
	closeStore()
	store, _ = openTestStore(t, path)
	key.Network = domain.MainnetID
	prior, err := store.Load(t.Context(), key)
	if err != nil || prior.Standing != old.Standing || prior.Key != key {
		t.Fatalf("policy lost: %v", err)
	}
	_, err = store.Update(t.Context(), key, func(current domain.ContactLayerRequirement) (domain.ContactLayerRequirement, error) {
		pins := current.Pins.ByGeneration()
		pins[2] = domain.LayerKeyIDOf([]byte("second"))
		next, e := domain.NewLayerKeyPins(pins)
		current.Pins = next
		return current, e
	})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(t.Context(), key)
	if kid, ok := loaded.Pins.Pinned(1); err != nil || !ok || kid != testLayerKey(t, 5).KID || loaded.Standing != old.Standing {
		t.Fatalf("lost original pin or policy: %v", err)
	}
	unchanged, err := store.Load(t.Context(), old.Key)
	if _, ok := unchanged.Pins.Pinned(2); err != nil || ok {
		t.Fatal("v32 row overwritten")
	}
}
