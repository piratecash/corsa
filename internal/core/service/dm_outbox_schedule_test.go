package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

// dm_outbox_schedule_test.go is the queue's scheduler alone: who drains a
// recipient, how many at a time, and when it is tried again.

type scheduleTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *scheduleTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *scheduleTestClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newScheduleTestOutbox(t *testing.T, clock func() time.Time, drain func(context.Context, outboxDrainRequest) outboxDrainResult) *dmOutbox {
	t.Helper()
	outbox, err := newDMOutbox(dmOutboxOpts{
		Clock:             clock,
		Drain:             drain,
		PendingRecipients: func(context.Context) ([]domain.PeerIdentity, error) { return nil, nil },
		Bell:              newPendingQueueBell(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return outbox
}

func scheduleTestPeer(i int) domain.PeerIdentity {
	return domaintest.ID(fmt.Sprintf("peer-%02d", i))
}

// §14 "parallel wake-ups": a burst of wake-ups for one recipient — route
// changes, presence, a new message — while its queue is being drained
// never starts a second drain beside it; it is remembered, and drains the
// recipient once more after.
func TestParallelWakeUpsDrainARecipientOneAtATime(t *testing.T) {
	t.Parallel()
	peer := scheduleTestPeer(1)
	var running, maxRunning, drains atomic.Int32
	release := make(chan struct{})
	entered := make(chan struct{}, 8)
	outbox := newScheduleTestOutbox(t, time.Now, func(_ context.Context, req outboxDrainRequest) outboxDrainResult {
		now := running.Add(1)
		for {
			seen := maxRunning.Load()
			if now <= seen || maxRunning.CompareAndSwap(seen, now) {
				break
			}
		}
		if drains.Add(1) == 1 {
			entered <- struct{}{}
			<-release
		}
		running.Add(-1)
		return outboxDrained
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); outbox.run(ctx) }()

	outbox.note(peer)
	<-entered
	var wakers sync.WaitGroup
	for i := 0; i < 64; i++ {
		wakers.Add(1)
		go func() { defer wakers.Done(); outbox.note(peer) }()
	}
	wakers.Wait()
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for drains.Load() < 2 || outbox.tracked(peer) {
		if time.Now().After(deadline) {
			t.Fatalf("drains = %d, tracked = %v", drains.Load(), outbox.tracked(peer))
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if maxRunning.Load() != 1 || drains.Load() != 2 {
		t.Fatalf("max concurrent drains of one recipient = %d, drains = %d; want 1 and 2", maxRunning.Load(), drains.Load())
	}
}

// The drains of different recipients share a bounded pool: the node is
// never asked for more keys at once than the pool allows.
func TestDrainsShareABoundedPool(t *testing.T) {
	t.Parallel()
	var running, maxRunning, finished atomic.Int32
	outbox := newScheduleTestOutbox(t, time.Now, func(context.Context, outboxDrainRequest) outboxDrainResult {
		now := running.Add(1)
		for {
			seen := maxRunning.Load()
			if now <= seen || maxRunning.CompareAndSwap(seen, now) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		finished.Add(1)
		return outboxDrained
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); outbox.run(ctx) }()
	const recipients = 24
	for i := 0; i < recipients; i++ {
		outbox.note(scheduleTestPeer(i))
	}
	deadline := time.Now().Add(10 * time.Second)
	for finished.Load() < recipients {
		if time.Now().After(deadline) {
			t.Fatalf("drained %d of %d recipients", finished.Load(), recipients)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if got := maxRunning.Load(); got > outboxDrainSlots || got < 2 {
		t.Fatalf("concurrent drains = %d, want 2..%d", got, outboxDrainSlots)
	}
}

// A head still waiting for its key is tried again after a pause that grows
// from 30 s to 11 min on the clock; a refusal by a busy node is retried
// after the same pause, not a longer one.
func TestWaitingHeadIsRetriedOnAGrowingPause(t *testing.T) {
	t.Parallel()
	clock := &scheduleTestClock{now: time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)}
	peer := scheduleTestPeer(1)
	outbox := newScheduleTestOutbox(t, clock.Now, func(context.Context, outboxDrainRequest) outboxDrainResult { return outboxDrained })
	outbox.note(peer)

	want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 11 * time.Minute, 11 * time.Minute}
	for i, pause := range want {
		request, claimed := outbox.claimDue(peer)
		if !claimed {
			t.Fatalf("step %d: the recipient is not due", i)
		}
		outbox.finish(request.peer, outboxWaitingForKey)
		if due := outbox.dueIn(peer); due != pause {
			t.Fatalf("step %d: next attempt in %v, want %v", i, due, pause)
		}
		if _, claimed := outbox.claimDue(peer); claimed {
			t.Fatalf("step %d: due again before its pause", i)
		}
		clock.advance(pause)
	}
	request, _ := outbox.claimDue(peer)
	outbox.finish(request.peer, outboxNodeBusy)
	if due := outbox.dueIn(peer); due != 11*time.Minute {
		t.Fatalf("after a busy refusal: next attempt in %v, want the same 11m", due)
	}
	clock.advance(11 * time.Minute)
	request, _ = outbox.claimDue(peer)
	outbox.finish(request.peer, outboxDrained)
	if outbox.tracked(peer) {
		t.Fatal("a drained recipient is still tracked")
	}
}

// A wake-up makes a waiting recipient due at once, and a drain it asked for
// that still finds the head waiting does not grow the pause: wake-ups come in
// bursts, and each would otherwise push the next attempt further away.
func TestWakeUpMakesAWaitingRecipientDueNow(t *testing.T) {
	t.Parallel()
	clock := &scheduleTestClock{now: time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)}
	peer := scheduleTestPeer(1)
	outbox := newScheduleTestOutbox(t, clock.Now, func(context.Context, outboxDrainRequest) outboxDrainResult { return outboxDrained })
	outbox.note(peer)
	request, _ := outbox.claimDue(peer)
	outbox.finish(request.peer, outboxWaitingForKey)
	outbox.note(peer)
	if _, claimed := outbox.claimDue(peer); !claimed {
		t.Fatal("a woken recipient is not due")
	}
	outbox.finish(peer, outboxWaitingForKey)
	if due := outbox.dueIn(peer); due != 30*time.Second {
		t.Fatalf("the pause after a woken drain is %v, want it unchanged at 30s", due)
	}
	clock.advance(30 * time.Second)
	request, _ = outbox.claimDue(peer)
	outbox.finish(request.peer, outboxWaitingForKey)
	if due := outbox.dueIn(peer); due != time.Minute {
		t.Fatalf("the pause after a scheduled drain is %v, want it grown to 1m", due)
	}
}
