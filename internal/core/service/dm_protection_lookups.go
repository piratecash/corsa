package service

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_protection_lookups.go keeps one resolution of a contact's layer at a
// time: every send that needs the contact resolved joins the call in
// flight rather than asking the node again, so the node is asked once per
// contact however many messages are waiting, and two answers never race
// each other into the stored requirement.

// layerLookups owns the resolutions in flight and the pauses after
// fruitless ones. mu guards both maps and every call's waiters; a call's
// outcome is written once, before its done channel closes, and read only
// after it.
type layerLookups struct {
	mu          sync.Mutex
	inflight    map[domain.PeerIdentity]*layerLookupCall
	pausedUntil map[domain.PeerIdentity]time.Time
}

// layerLookupCall is one resolution of a contact.
type layerLookupCall struct {
	done    chan struct{}
	waiters int
	outcome layerLookupOutcome
}

// layerLookupOutcome is what a finished resolution left: err is a failure
// of the store (nothing after it ran), refreshed.lookup the part the node
// did not resolve.
type layerLookupOutcome struct {
	refreshed contactLayerRefresh
	err       error
}

func newLayerLookups() *layerLookups {
	return &layerLookups{
		inflight:    make(map[domain.PeerIdentity]*layerLookupCall),
		pausedUntil: make(map[domain.PeerIdentity]time.Time),
	}
}

// await joins the resolution of peer in flight, or starts one with run, and
// waits for it within ctx. finished is false when no resolution ran — the
// contact is paused — or ctx ended first; the resolution itself goes on.
func (l *layerLookups) await(ctx context.Context, peer domain.PeerIdentity, clock func() time.Time, run func() (contactLayerRefresh, error)) (layerLookupOutcome, bool) {
	l.mu.Lock()
	call, running := l.joinOrStartLocked(peer, clock, run)
	if !running {
		l.mu.Unlock()
		return layerLookupOutcome{}, false
	}
	call.waiters++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		call.waiters--
		l.mu.Unlock()
	}()
	select {
	case <-call.done:
		return call.outcome, true
	case <-ctx.Done():
		return layerLookupOutcome{}, false
	}
}

// startInBackground starts a resolution of peer nobody waits for, unless
// one is in flight or the contact is paused.
func (l *layerLookups) startInBackground(peer domain.PeerIdentity, clock func() time.Time, run func() (contactLayerRefresh, error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.joinOrStartLocked(peer, clock, run)
}

// mayRun reports whether a send to peer would get a resolution: one is in
// flight, or the contact is not paused.
func (l *layerLookups) mayRun(peer domain.PeerIdentity, clock func() time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, inFlight := l.inflight[peer]; inFlight {
		return true
	}
	return !l.pausedLocked(peer, clock())
}

// joinOrStartLocked returns the call of peer in flight, starting it with
// run when none is and the contact is not paused. Caller holds l.mu.
func (l *layerLookups) joinOrStartLocked(peer domain.PeerIdentity, clock func() time.Time, run func() (contactLayerRefresh, error)) (*layerLookupCall, bool) {
	if call, inFlight := l.inflight[peer]; inFlight {
		return call, true
	}
	if l.pausedLocked(peer, clock()) {
		return nil, false
	}
	call := &layerLookupCall{done: make(chan struct{})}
	l.inflight[peer] = call
	// The resolution outlives the sender that started it — its answer is
	// stored for the next message — and is bounded by run's own budget.
	go l.finish(peer, call, clock, run)
	return call, true
}

// finish runs the resolution and publishes its outcome: the pause is set
// when the node did not resolve both the record and the key, and cleared
// when it did.
func (l *layerLookups) finish(peer domain.PeerIdentity, call *layerLookupCall, clock func() time.Time, run func() (contactLayerRefresh, error)) {
	refreshed, err := run()
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Msg("layer_lookup_store_failed")
	}
	l.mu.Lock()
	call.outcome = layerLookupOutcome{refreshed: refreshed, err: err}
	delete(l.inflight, peer)
	if err != nil || refreshed.lookup != nil {
		l.pausedUntil[peer] = clock().Add(layerLookupPause)
	} else {
		delete(l.pausedUntil, peer)
	}
	l.mu.Unlock()
	close(call.done)
}

// pausedLocked reports whether peer is within the pause after a fruitless
// resolution, dropping a pause that has run out. Caller holds l.mu.
func (l *layerLookups) pausedLocked(peer domain.PeerIdentity, now time.Time) bool {
	until, paused := l.pausedUntil[peer]
	if !paused {
		return false
	}
	if !now.Before(until) {
		delete(l.pausedUntil, peer)
		return false
	}
	return true
}

// liftPause ends the pause of peer: something new is known about the
// contact — a route to it appeared, it was seen alive — so the stored state
// the pause stands on is stale.
func (l *layerLookups) liftPause(peer domain.PeerIdentity) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.pausedUntil, peer)
}

// waiters is how many senders wait for the resolution of peer in flight.
func (l *layerLookups) waiters(peer domain.PeerIdentity) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if call, inFlight := l.inflight[peer]; inFlight {
		return call.waiters
	}
	return 0
}

// inFlight reports whether a resolution of peer is running.
func (l *layerLookups) inFlight(peer domain.PeerIdentity) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, running := l.inflight[peer]
	return running
}
