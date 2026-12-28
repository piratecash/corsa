package service

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
)

// checkpointProbe swaps the store the checkpointer sees, so a test can
// make the truncation fail and then let it recover.
type checkpointProbe struct {
	mu      sync.Mutex
	store   *chatlog.Store
	calls   int
	reached chan struct{}
}

func (p *checkpointProbe) current() *chatlog.Store {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	store := p.store
	select {
	case p.reached <- struct{}{}:
	default:
	}
	return store
}

func (p *checkpointProbe) heal(store *chatlog.Store) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.store = store
}

func (p *checkpointProbe) attempts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// TestCheckpointRetriesAfterAFailedTruncation: a BUSY database is the
// normal reason wal_checkpoint(TRUNCATE) fails, and it is transient. Doing
// nothing leaves the pages of the deleted message in the -wal file until
// some unrelated deletion happens to ask again — which is not a guarantee,
// and the deletion promised one.
func TestCheckpointRetriesAfterAFailedTruncation(t *testing.T) {
	t.Parallel()

	owner := domain.PeerIdentityFromWire("1111111111111111111111111111111111111111")
	probe := &checkpointProbe{
		store:   newClosedChatlogStore(t, owner),
		reached: make(chan struct{}, 8),
	}
	checkpointer := &deleteCheckpointer{
		store:    probe.current,
		ctx:      context.Background,
		delay:    time.Millisecond,
		retryCap: 5 * time.Millisecond,
	}
	t.Cleanup(checkpointer.stop)

	checkpointer.request()

	// The first attempt fails against the closed database; the retry is
	// armed by the run itself, with nobody left to ask for it.
	waitForCheckpointAttempts(t, probe, 2)

	probe.heal(newTestChatlogStore(t, owner))
	before := probe.attempts()
	waitForCheckpointAttempts(t, probe, before+1)

	// Once it succeeds the retries stop.
	settled := probe.attempts()
	time.Sleep(40 * time.Millisecond)
	if got := probe.attempts(); got != settled {
		t.Errorf("the checkpointer kept running after a successful truncation: %d → %d", settled, got)
	}
}

// TestStoppedCheckpointerDoesNotRetry: shutdown must not leave a timer
// behind — the database closes right after, and the checkpoint writes.
func TestStoppedCheckpointerDoesNotRetry(t *testing.T) {
	t.Parallel()

	owner := domain.PeerIdentityFromWire("1111111111111111111111111111111111111111")
	probe := &checkpointProbe{
		store:   newClosedChatlogStore(t, owner),
		reached: make(chan struct{}, 8),
	}
	checkpointer := &deleteCheckpointer{
		store:    probe.current,
		ctx:      context.Background,
		delay:    time.Millisecond,
		retryCap: 5 * time.Millisecond,
	}

	checkpointer.request()
	waitForCheckpointAttempts(t, probe, 1)
	checkpointer.stop()

	settled := probe.attempts()
	time.Sleep(40 * time.Millisecond)
	if got := probe.attempts(); got != settled {
		t.Errorf("a stopped checkpointer kept retrying: %d → %d", settled, got)
	}
}

func waitForCheckpointAttempts(t *testing.T, probe *checkpointProbe, want int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for probe.attempts() < want {
		select {
		case <-probe.reached:
		case <-deadline:
			t.Fatalf("checkpoint attempts = %d, want %d", probe.attempts(), want)
		}
	}
}

// TestTheStartupCheckpointWaitsForTheDatabase pins the one request nobody
// re-issues.
//
// The router asks for a checkpoint as it starts, deliberately before the
// composition root is guaranteed to have finished opening the chatlog: the
// point of that request is to retire a write-ahead log that a busy reader kept
// alive through storage.Open, which holds the deletions of the PREVIOUS run.
// Treating "no store yet" as success cancelled exactly that request, and no
// other path would ever make it — the pages stay legible until some unrelated
// deletion happens to ask again.
func TestTheStartupCheckpointWaitsForTheDatabase(t *testing.T) {
	t.Parallel()

	owner := domain.PeerIdentityFromWire("1111111111111111111111111111111111111111")
	probe := &checkpointProbe{
		// Not open yet — the state the startup request can legitimately meet.
		store:   nil,
		reached: make(chan struct{}, 8),
	}
	checkpointer := &deleteCheckpointer{
		store:    probe.current,
		ctx:      context.Background,
		delay:    time.Millisecond,
		retryCap: 5 * time.Millisecond,
	}
	t.Cleanup(checkpointer.stop)

	checkpointer.request()
	// It comes back on its own while the database is still closed.
	waitForCheckpointAttempts(t, probe, 2)

	probe.heal(newTestChatlogStore(t, owner))
	before := probe.attempts()
	waitForCheckpointAttempts(t, probe, before+1)

	settled := probe.attempts()
	time.Sleep(40 * time.Millisecond)
	if got := probe.attempts(); got != settled {
		t.Errorf("the checkpointer kept running after it finally succeeded: %d → %d", settled, got)
	}
}

func TestShutdownDrainSharesOneRunningCheckpoint(t *testing.T) {
	for _, active := range []bool{false, true} {
		t.Run(map[bool]string{true: "running", false: "final"}[active], func(t *testing.T) {
			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			cp := newDeleteCheckpointer(func() *chatlog.Store {
				entered <- struct{}{}
				<-release
				return nil
			}, context.Background)
			cp.delay = time.Hour
			r := &DMRouter{deleteCheckpoint: cp}
			if active {
				go cp.run()
				<-entered
			} else {
				cp.request()
			}
			done := make(chan bool, 1)
			go func() { done <- r.ShutdownDrain(40 * time.Millisecond) }()
			select {
			case ok := <-done:
				if ok {
					t.Fatal("reported success while the writer was blocked")
				}
			case <-time.After(time.Second):
				t.Fatal("checkpoint exceeded the shutdown budget")
			}
			if !active {
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("no final write")
				}
			}
			for range 4 {
				if r.ShutdownDrain(time.Millisecond) {
					t.Fatal("lost original worker")
				}
			}
			if len(entered) != 0 {
				t.Fatal("overlapping final checkpoints")
			}
			unblock.Do(func() { close(release) })
			if !r.ShutdownDrain(2 * time.Second) {
				t.Fatal("retry failed to join")
			}
			if active && len(entered) != 1 {
				t.Fatal("final pass missing after in-flight write")
			}
		})
	}
}

func TestShutdownWaitReusesBlockedJoin(t *testing.T) {
	var w shutdownWait
	var calls atomic.Int32
	release := make(chan struct{})
	wait := func() { calls.Add(1); <-release }
	for range 8 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		ok := w.wait(ctx, wait)
		cancel()
		if ok {
			t.Fatal("early success")
		}
	}
	close(release)
	if !w.wait(t.Context(), wait) || calls.Load() != 1 {
		t.Fatalf("join ran %d times", calls.Load())
	}
}
