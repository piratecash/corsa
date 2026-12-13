package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_protection_lookups.go keeps one resolution of a contact's layer at a
// time: every send that needs the contact resolved joins the call in
// flight rather than asking the node again, so the node is asked once per
// contact however many messages are waiting, and two answers never race
// each other into the stored requirement.

// layerLookups owns the resolutions in flight and the pauses after
// fruitless ones. mu guards both maps, every call's waiters and stopped; a
// call's outcome is written once, before its done channel closes, and read
// only after it.
//
// A resolution outlives the send that started it, so it cannot run on that
// send's context: it runs on lifetime, which stop cancels, and running is
// what stop waits on before the owner releases the state database the
// resolution writes to. running.Add happens under mu and only while not
// stopped, so no Add races stop's Wait.
type layerLookups struct {
	mu          sync.Mutex
	inflight    map[domain.PeerIdentity]*layerLookupCall
	pausedUntil map[domain.PeerIdentity]layerLookupPauseEntry
	stopped     bool

	lifetime context.Context
	cancel   context.CancelFunc
	running  sync.WaitGroup
}

// layerLookupPauseEntry is the pause after a fruitless resolution of a
// contact and what that resolution found: whether this node had no key
// channel to ask with. The author is shown the latter as the reason a
// message waits, for as long as the pause stands on it.
type layerLookupPauseEntry struct {
	until              time.Time
	channelUnavailable bool
}

// layerLookupRun is one resolution, run on the lookups' lifetime.
type layerLookupRun func(lifetime context.Context) (contactLayerRefresh, error)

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

// newLayerLookups builds the owner of the resolutions. Its lifetime is a
// root of its own: no caller's context may bound a resolution, and stop is
// the one thing that ends it.
func newLayerLookups() *layerLookups {
	lifetime, cancel := context.WithCancel(context.Background())
	return &layerLookups{
		inflight:    make(map[domain.PeerIdentity]*layerLookupCall),
		pausedUntil: make(map[domain.PeerIdentity]layerLookupPauseEntry),
		lifetime:    lifetime,
		cancel:      cancel,
	}
}

// await joins the resolution of peer in flight, or starts one with run, and
// waits for it within ctx. finished is false when no resolution ran — the
// contact is paused, or the lookups are stopped — or ctx ended first; the
// resolution itself goes on.
func (l *layerLookups) await(ctx context.Context, peer domain.PeerIdentity, clock func() time.Time, run layerLookupRun) (layerLookupOutcome, bool) {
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
// one is in flight, the contact is paused, or the lookups are stopped.
func (l *layerLookups) startInBackground(peer domain.PeerIdentity, clock func() time.Time, run layerLookupRun) {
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
// run when none is, the contact is not paused and the lookups are not
// stopped. Caller holds l.mu.
func (l *layerLookups) joinOrStartLocked(peer domain.PeerIdentity, clock func() time.Time, run layerLookupRun) (*layerLookupCall, bool) {
	if call, inFlight := l.inflight[peer]; inFlight {
		return call, true
	}
	if l.stopped || l.pausedLocked(peer, clock()) {
		return nil, false
	}
	call := &layerLookupCall{done: make(chan struct{})}
	l.inflight[peer] = call
	// The resolution outlives the sender that started it — its answer is
	// stored for the next message — and is bounded by run's own budget and
	// by the lookups' lifetime, which stop ends and waits out.
	l.running.Add(1)
	go l.finish(peer, call, clock, run)
	return call, true
}

// finish runs the resolution and publishes its outcome: the pause is set
// when the node did not resolve both the record and the key, and cleared
// when it did.
func (l *layerLookups) finish(peer domain.PeerIdentity, call *layerLookupCall, clock func() time.Time, run layerLookupRun) {
	defer l.running.Done()
	refreshed, err := run(l.lifetime)
	if err != nil {
		log.Warn().Err(err).Str("peer", peer.String()).Msg("layer_lookup_store_failed")
	}
	l.mu.Lock()
	call.outcome = layerLookupOutcome{refreshed: refreshed, err: err}
	delete(l.inflight, peer)
	if err != nil || refreshed.lookup != nil {
		l.pausedUntil[peer] = layerLookupPauseEntry{
			until:              clock().Add(layerLookupPause),
			channelUnavailable: errors.Is(refreshed.lookup, node.ErrLayerKeyChannelUnavailable),
		}
	} else {
		delete(l.pausedUntil, peer)
	}
	l.mu.Unlock()
	close(call.done)
}

// pausedLocked reports whether peer is within the pause after a fruitless
// resolution, dropping a pause that has run out. Caller holds l.mu.
func (l *layerLookups) pausedLocked(peer domain.PeerIdentity, now time.Time) bool {
	pause, paused := l.pausedUntil[peer]
	if !paused {
		return false
	}
	if !now.Before(pause.until) {
		delete(l.pausedUntil, peer)
		return false
	}
	return true
}

// keyChannelUnavailable reports whether the last resolution of peer found no
// key channel on this node, while the pause after it lasts.
func (l *layerLookups) keyChannelUnavailable(peer domain.PeerIdentity, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.pausedLocked(peer, now) && l.pausedUntil[peer].channelUnavailable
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

// stop ends every resolution: none starts any more, the ones running are
// cancelled, and stop waits — bounded by timeout — for them to return.
// Reports whether they all did; a false answer means one may still be
// writing, and the owner must not release what it writes to. Calling it
// again waits again.
func (l *layerLookups) stop(timeout time.Duration) bool {
	l.mu.Lock()
	l.stopped = true
	l.mu.Unlock()
	l.cancel()

	done := make(chan struct{})
	go func() {
		l.running.Wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
