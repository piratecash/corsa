package ebus

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPublishAsync(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	var called atomic.Bool
	done := make(chan struct{})

	b.Subscribe("test.event", func(msg string, count int) {
		if msg != "hello" || count != 42 {
			t.Errorf("unexpected args: %q, %d", msg, count)
		}
		called.Store(true)
		close(done)
	})

	b.Publish("test.event", "hello", 42)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not called within timeout")
	}

	if !called.Load() {
		t.Fatal("handler was not called")
	}
}

func TestPublishSync(t *testing.T) {
	t.Parallel()
	b := New()

	var called bool
	b.Subscribe("sync.event", func(val int) {
		called = true
		if val != 7 {
			t.Errorf("expected 7, got %d", val)
		}
	}, WithSync())

	b.Publish("sync.event", 7)

	// Sync handler runs inline — must be called before Publish returns.
	if !called {
		t.Fatal("sync handler was not called before Publish returned")
	}
}

func TestMultipleSubscribers(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	var count atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 5; i++ {
		wg.Add(1)
		b.Subscribe("multi", func() {
			count.Add(1)
			wg.Done()
		})
	}

	b.Publish("multi")
	wg.Wait()

	if count.Load() != 5 {
		t.Fatalf("expected 5 calls, got %d", count.Load())
	}
}

func TestNoSubscribers(t *testing.T) {
	t.Parallel()
	b := New()

	// Should not panic.
	b.Publish("nobody.listens", "data")
}

func TestHandlerPanicDoesNotCrashPublisher(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	done := make(chan struct{})

	b.Subscribe("panic.event", func() {
		panic("boom")
	})
	b.Subscribe("panic.event", func() {
		close(done)
	})

	b.Publish("panic.event")

	select {
	case <-done:
		// Second handler ran despite first panicking.
	case <-time.After(2 * time.Second):
		t.Fatal("second handler was not called after first panicked")
	}
}

func TestShutdownWaitsForHandlers(t *testing.T) {
	t.Parallel()
	b := New()

	var finished atomic.Bool

	b.Subscribe("slow", func() {
		time.Sleep(100 * time.Millisecond)
		finished.Store(true)
	})

	b.Publish("slow")
	b.Shutdown()

	if !finished.Load() {
		t.Fatal("Shutdown returned before handler finished")
	}
}

func TestDifferentTopicsIsolated(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	var aCalled, bCalled atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)

	b.Subscribe("topic.a", func() {
		aCalled.Store(true)
		wg.Done()
	})
	b.Subscribe("topic.b", func() {
		bCalled.Store(true)
	})

	b.Publish("topic.a")
	wg.Wait()

	if !aCalled.Load() {
		t.Fatal("topic.a handler was not called")
	}
	if bCalled.Load() {
		t.Fatal("topic.b handler should not have been called")
	}
}

func TestNilBusSafe(t *testing.T) {
	t.Parallel()
	var b *Bus

	// None of these should panic on nil receiver.
	b.Subscribe("any", func() {})
	b.Publish("any")
	b.Shutdown()
}

func TestUnsubscribe(t *testing.T) {
	t.Parallel()
	b := New()

	var count atomic.Int32
	id := b.Subscribe("unsub", func() {
		count.Add(1)
	}, WithSync())

	b.Publish("unsub")
	if count.Load() != 1 {
		t.Fatalf("expected 1 call before unsubscribe, got %d", count.Load())
	}

	b.Unsubscribe(id)
	b.Publish("unsub")
	if count.Load() != 1 {
		t.Fatalf("expected 1 call after unsubscribe, got %d", count.Load())
	}
}

func TestUnsubscribeAsync(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	var count atomic.Int32
	// Buffered: the handler signals without blocking and may run before the
	// test reaches its receive; an unbuffered send would then be dropped.
	done := make(chan struct{}, 1)

	id := b.Subscribe("unsub.async", func() {
		count.Add(1)
		select {
		case done <- struct{}{}:
		default:
		}
	})

	b.Publish("unsub.async")
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not called")
	}

	b.Unsubscribe(id)
	b.Publish("unsub.async")

	// Give a moment for any spurious delivery.
	time.Sleep(50 * time.Millisecond)
	if count.Load() != 1 {
		t.Fatalf("expected 1 call after unsubscribe, got %d", count.Load())
	}
}

func TestUnsubscribeAll(t *testing.T) {
	t.Parallel()
	b := New()

	var count atomic.Int32
	id1 := b.Subscribe("topic.a", func() { count.Add(1) }, WithSync())
	id2 := b.Subscribe("topic.b", func() { count.Add(1) }, WithSync())
	// Third handler on topic.a should survive the batch removal.
	b.Subscribe("topic.a", func() { count.Add(10) }, WithSync())

	b.Publish("topic.a")
	b.Publish("topic.b")
	if count.Load() != 12 {
		t.Fatalf("expected 12 before UnsubscribeAll, got %d", count.Load())
	}

	count.Store(0)
	b.UnsubscribeAll([]SubscriptionID{id1, id2})

	b.Publish("topic.a")
	b.Publish("topic.b")
	// Only the surviving topic.a handler (+10) should fire.
	if count.Load() != 10 {
		t.Fatalf("expected 10 after UnsubscribeAll, got %d", count.Load())
	}
}

func TestUnsubscribeZeroAndDoubleRemove(t *testing.T) {
	t.Parallel()
	b := New()

	// Zero ID is a no-op.
	b.Unsubscribe(0)

	id := b.Subscribe("x", func() {}, WithSync())
	b.Unsubscribe(id)
	// Double remove should not panic.
	b.Unsubscribe(id)
}

// A bus shared with other components can outlive a stopped service. Its
// subscriber arrays must release the service's closures even on busy topics.
func TestUnsubscribeReleasesHandlersOnSharedBus(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	keep := b.Subscribe("shared", func() {}, WithSync())
	first := b.Subscribe("shared", func() {})
	second := b.Subscribe("shared", func() {})
	third := b.Subscribe("shared", func() {})
	only := b.Subscribe("private", func() {})

	check := func(want ...SubscriptionID) {
		t.Helper()
		subs := b.subs["shared"]
		if len(subs) != len(want) {
			t.Fatalf("got %d handlers, want %d", len(subs), len(want))
		}
		for i, id := range want {
			if subs[i].id != id {
				t.Fatalf("handler %d: got %d, want %d", i, subs[i].id, id)
			}
		}
		for _, sub := range subs[len(subs):cap(subs)] {
			if sub != nil {
				t.Fatal("vacated subscription slot still holds references")
			}
		}
	}
	b.Unsubscribe(third)
	check(keep, first, second)
	b.UnsubscribeAll([]SubscriptionID{first, second, only})
	check(keep)
	b.Unsubscribe(keep)
	if len(b.subs) != 0 {
		t.Fatal("topics without subscribers were retained")
	}
}

func TestNilBusUnsubscribeSafe(t *testing.T) {
	t.Parallel()
	var b *Bus
	// None of these should panic on nil receiver.
	b.Unsubscribe(42)
	b.UnsubscribeAll([]SubscriptionID{1, 2})
}

func TestInboxDropOnFull(t *testing.T) {
	t.Parallel()
	b := New()

	// Block the first call so exactly defaultInboxSize slots remain.
	entered := make(chan struct{})
	gate := make(chan struct{})
	var received atomic.Int32

	b.Subscribe("flood", func() {
		if received.Add(1) == 1 {
			close(entered)
			<-gate
		}
	})

	b.Publish("flood")
	<-entered
	for i := 0; i < defaultInboxSize; i++ {
		if delivered, dropped := b.PublishReporting("flood"); delivered != 1 || dropped != 0 {
			t.Errorf("slot %d: delivered=%d dropped=%d", i, delivered, dropped)
		}
	}
	if delivered, dropped := b.PublishReporting("flood"); delivered != 0 || dropped != 1 {
		t.Errorf("full inbox: delivered=%d dropped=%d", delivered, dropped)
	}
	close(gate)
	b.Shutdown()
	if got := received.Load(); got != defaultInboxSize+1 {
		t.Fatalf("processed %d events, want %d", got, defaultInboxSize+1)
	}
}

// The first handler runs after the topic snapshot and before either of the
// other subscribers has been offered the event. No scheduler timing needed.
func TestPublishReportingRetiredSnapshot(t *testing.T) {
	for _, mode := range []string{"single", "batch", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			b := New()
			var first, second, third SubscriptionID
			var calls atomic.Int32
			first = b.Subscribe("test", func() {
				calls.Add(1)
				switch mode {
				case "single":
					b.Unsubscribe(first)
					b.Unsubscribe(second)
					b.Unsubscribe(third)
				case "batch":
					b.UnsubscribeAll([]SubscriptionID{first, second, third, second})
				case "shutdown":
					b.Shutdown()
				}
			}, WithSync())
			second = b.Subscribe("test", func() { calls.Add(1) })
			third = b.Subscribe("test", func() { calls.Add(1) }, WithSync())
			delivered, dropped := b.PublishReporting("test")
			if next, lost := b.PublishReporting("test"); next != 0 || lost != 0 {
				t.Errorf("empty topic: delivered=%d dropped=%d", next, lost)
			}
			b.Shutdown()
			if delivered != 1 || dropped != 2 || calls.Load() != 1 {
				t.Fatalf("delivered=%d dropped=%d processed=%d", delivered, dropped, calls.Load())
			}
		})
	}
}

func TestAsyncSelfUnsubscribeDrainsAcceptedEvents(t *testing.T) {
	b := New()
	entered, release, removed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var id SubscriptionID
	var calls []int
	id = b.Subscribe("test", func(n int) {
		calls = append(calls, n)
		if n == 1 {
			close(entered)
			<-release
			b.Unsubscribe(id)
			close(removed)
		}
	})
	b.Publish("test", 1)
	<-entered
	delivered, dropped := b.PublishReporting("test", 2)
	close(release)
	<-removed
	b.Publish("test", 3)
	b.Shutdown()
	if delivered != 1 || dropped != 0 || len(calls) != 2 || calls[0] != 1 || calls[1] != 2 {
		t.Fatalf("delivered=%d dropped=%d calls=%v", delivered, dropped, calls)
	}
}

func TestConcurrentPublishReportingMatchesDrain(t *testing.T) {
	for range 16 {
		b := New()
		var processed, acceptedCount atomic.Int64
		handler := func() { processed.Add(1) }
		first := b.Subscribe("test", handler)
		second := b.Subscribe("test", handler)
		b.Subscribe("test", handler)
		publish := func() {
			delivered, _ := b.PublishReporting("test")
			acceptedCount.Add(int64(delivered))
		}
		publish()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				<-start
				for range 8 {
					publish()
				}
			})
		}
		wg.Go(func() { <-start; b.Unsubscribe(first) })
		wg.Go(func() { <-start; b.UnsubscribeAll([]SubscriptionID{first, second}) })
		wg.Go(func() { <-start; b.Shutdown() })
		wg.Go(func() { <-start; b.Shutdown() })
		close(start)
		wg.Wait()
		if processed.Load() != acceptedCount.Load() {
			t.Fatalf("processed %d events, accepted %d", processed.Load(), acceptedCount.Load())
		}
	}
}

// TestConcurrentPublishUnsubscribe verifies that Publish and Unsubscribe
// running concurrently do not panic (no "send on closed channel").
// Run with -race to verify no data races.
func TestConcurrentPublishUnsubscribe(t *testing.T) {
	t.Parallel()
	b := New()
	defer b.Shutdown()

	// Subscribe many handlers and concurrently publish + unsubscribe.
	const n = 50
	ids := make([]SubscriptionID, n)
	for i := 0; i < n; i++ {
		ids[i] = b.Subscribe("race.topic", func(v int) {
			// noop — just receiving is enough
		})
	}

	var wg sync.WaitGroup

	// Publishers: blast events as fast as possible.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				b.Publish("race.topic", j)
			}
		}()
	}

	// Unsubscribers: remove handlers while publishers are running.
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id SubscriptionID) {
			defer wg.Done()
			// Small jitter so unsubscribes interleave with publishes.
			time.Sleep(time.Duration(id%5) * time.Millisecond)
			b.Unsubscribe(id)
		}(ids[i])
	}

	wg.Wait()
	// If we reach here without a panic, the test passes.
}

// TestConcurrentPublish verifies that Publish is safe to call from many
// goroutines simultaneously. Uses WithSync() so every event is delivered
// inline — no inbox buffer means no drop-on-full, letting us assert exact
// delivery count.
func TestConcurrentPublish(t *testing.T) {
	t.Parallel()
	b := New()

	var count atomic.Int64

	b.Subscribe("concurrent", func(n int) {
		count.Add(int64(n))
	}, WithSync())

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Publish("concurrent", 1)
		}()
	}

	wg.Wait()

	if count.Load() != 100 {
		t.Fatalf("expected 100, got %d", count.Load())
	}
}

func TestShutdownClosesSubscriptionAdmission(t *testing.T) {
	b := New()
	start := make(chan struct{})
	var producers sync.WaitGroup
	for i := 0; i < 32; i++ {
		producers.Go(func() {
			<-start
			b.Subscribe("race", func() {})
		})
	}
	done := make(chan struct{})
	go func() { <-start; b.Shutdown(); close(done) }()
	close(start)
	producers.Wait()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown missed a registered worker")
	}
	defer b.Shutdown()
	if b.Subscribe("late", func() {}) != 0 || b.Subscribe("late", func() {}, WithSync()) != 0 {
		t.Fatal("accepted subscription after shutdown")
	}
	if sent, dropped := b.PublishReporting("race"); sent != 0 || dropped != 0 {
		t.Fatal("subscriptions survived shutdown")
	}
}
