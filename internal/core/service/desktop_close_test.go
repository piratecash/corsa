package service

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/domain"
)

// desktop_close_test.go: the client's own background work ends with the
// client. A resolution of a contact's layer is started by a send and outlives
// it — its answer is kept for the next message — so before the composition
// root releases the state database, the client has to stop it and wait for
// it, or it writes the answer into a closed database.

// requirementStoreAfterClose counts every call that reaches the requirement
// store once the client reported itself closed.
type requirementStoreAfterClose struct {
	ContactLayerRequirements
	closed     atomic.Bool
	afterClose atomic.Int32
}

func (s *requirementStoreAfterClose) note() {
	if s.closed.Load() {
		s.afterClose.Add(1)
	}
}

func (s *requirementStoreAfterClose) Load(ctx context.Context, key domain.ContactLayerRequirementKey) (domain.ContactLayerRequirement, error) {
	s.note()
	return s.ContactLayerRequirements.Load(ctx, key)
}

func (s *requirementStoreAfterClose) Update(ctx context.Context, key domain.ContactLayerRequirementKey, change domain.ContactLayerRequirementChange) (domain.ContactLayerRequirement, error) {
	s.note()
	return s.ContactLayerRequirements.Update(ctx, key, change)
}

// TestClientCloseEndsTheLayerResolutionsItStarted: a send to a contact
// nothing is known about starts the contact's resolution in the background.
// Close, called while the node is still being asked, cancels the question
// and returns only once the resolution has ended; nothing it would have
// stored reaches the store afterwards, and a send after Close starts none.
func TestClientCloseEndsTheLayerResolutionsItStarted(t *testing.T) {
	t.Parallel()
	client, _ := newTestDesktopClientWithNode(t)
	inner, _ := openRequirementStore(t, filepath.Join(t.TempDir(), "state.db"))
	store := &requirementStoreAfterClose{ContactLayerRequirements: inner}
	h := newProtectionHarnessOver(t, store, domain.DMProtectionPreferLayered)
	client.dm.protection = h.protection

	asked := make(chan struct{})
	release := make(chan struct{})
	var cancelled atomic.Bool
	h.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			close(asked)
			select {
			case <-ctx.Done():
				cancelled.Store(true)
				return domain.LayerKeyResult{}, ctx.Err()
			case <-release:
				return recordAndKey(answeredLive(h.bobsRecord(t, 3), h.clock.Now()), h.bobKey(t)), nil
			}
		}).Once()
	// Whatever the outcome, the question is answered before the test ends,
	// so a resolution Close left running cannot call the mock afterwards.
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		waitUntil(t, "the resolution ended", func() bool { return !h.protection.lookups.inFlight(h.bobPeer()) })
	})

	sealed, err := h.seal(t.Context(), "nothing is known about bob")
	requirePending(t, sealed, err)
	select {
	case <-asked:
	case <-time.After(5 * time.Second):
		t.Fatal("the send did not start the contact's resolution")
	}

	if !client.Close(5 * time.Second) {
		t.Fatal("Close did not join the client's background work")
	}
	store.closed.Store(true)

	if h.protection.lookups.inFlight(h.bobPeer()) {
		t.Fatal("a resolution is still running after Close returned")
	}
	if !cancelled.Load() {
		t.Fatal("Close did not cancel the question the resolution was asking")
	}

	close(release)
	if _, err := h.seal(context.Background(), "after close"); err == nil {
		t.Fatal("a send after Close was sealed for a contact nothing is known about")
	}
	if h.protection.lookups.inFlight(h.bobPeer()) {
		t.Fatal("a send after Close started a new resolution")
	}
	if calls := store.afterClose.Load(); calls > 1 {
		// The one expected call is the seal above reading the requirement;
		// anything more is a resolution writing past Close.
		t.Fatalf("%d calls reached the requirement store after Close; want only the send's own read", calls)
	}
}

// TestClientCloseWithoutAGateIsImmediate: a client built without a node or a
// state database has no gate and nothing to wait for.
func TestClientCloseWithoutAGateIsImmediate(t *testing.T) {
	t.Parallel()
	client, _ := newTestDesktopClientWithNode(t)
	client.dm.protection = nil
	if !client.Close(time.Millisecond) {
		t.Fatal("Close of a client without a gate did not report done")
	}
}
