package netcore

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// Use the real enqueue/dequeue paths but let the test be the sole reader.
// One slot exposes the gap between a dequeue and the producer running again.
func fullWriterSlot(t *testing.T, observed bool) *NetCore {
	t.Helper()
	pc := &NetCore{
		sendCh:       make(chan sendItem, 1),
		closing:      make(chan struct{}),
		writerDone:   make(chan struct{}),
		writerExited: make(chan struct{}),
	}
	if observed {
		pc.writerQueueObservation = newWriterQueueObservation()
	}
	if st := pc.SendRaw([]byte("initial")); st != SendOK {
		t.Fatal(st)
	}
	return pc
}

func expectWriterSlot(t *testing.T, pc *NetCore, want string) {
	t.Helper()
	item, ok := pc.nextWriterItem()
	if !ok || string(item.data) != want {
		t.Fatalf("got %q, ok=%t, want %q", item.data, ok, want)
	}
}

func TestWriterQueueFIFOReservesFreedSlot(t *testing.T) {
	for _, mode := range []string{"ordinary", "observed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pc := fullWriterSlot(t, mode == "observed")
				first := parkBlockingCtxSend(t, pc, t.Context(), []byte("first"))
				ctx, cancel := context.WithCancel(t.Context())
				middle := parkBlockingCtxSend(t, pc, ctx, []byte("cancelled"))
				last := parkBlockingCtxSend(t, pc, t.Context(), []byte("last"))
				cancel()
				if st := <-middle; st != SendCtxCancelled {
					t.Fatal(st)
				}

				for _, step := range []struct {
					head string
					next <-chan SendStatus
				}{{"initial", first}, {"first", last}} {
					expectWriterSlot(t, pc, step.head)
					// No scheduler yield between freeing the slot and the
					// competing offer. A waiter owns the slot either way.
					if st := pc.SendRaw([]byte("late")); st != SendBufferFull {
						t.Fatalf("late offer after %s = %v", step.head, st)
					}
					if st := <-step.next; st != SendOK {
						t.Fatal(st)
					}
				}
				expectWriterSlot(t, pc, "last")
				if st := pc.SendRaw([]byte("after")); st != SendOK {
					t.Fatalf("reservation survived last waiter: %v", st)
				}
				expectWriterSlot(t, pc, "after")
				if mode == "observed" {
					cut := pc.WriterQueueObservation()
					if cut.Depth != 0 || cut.Enqueued != 4 || cut.Taken != 4 || cut.Drained != 0 || cut.UnknownReason != "" {
						t.Fatalf("queue cut = %+v", cut)
					}
				}
			})
		})
	}
}

func TestWriterQueueFIFOAbandonedReservationPassesToNext(t *testing.T) {
	for _, want := range []SendStatus{SendCtxCancelled, SendTimeout} {
		t.Run(want.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pc := fullWriterSlot(t, true)
				cancel := make(chan struct{})
				deadline := make(chan time.Time)
				first := make(chan SendStatus, 1)
				go func() {
					first <- pc.queueFrameBlocking(sendItem{data: []byte("abandoned")}, cancel, deadline, 0)
				}()
				synctest.Wait()
				second := parkBlockingCtxSend(t, pc, t.Context(), []byte("second"))

				// Perform a dequeue and cancel before the first waiter
				// can retake the mutex. No more writer activity follows.
				o := pc.writerQueueObservation
				o.mu.Lock()
				<-pc.sendCh
				o.recordLocked(&o.state.Taken)
				if want == SendTimeout {
					close(deadline)
				} else {
					close(cancel)
				}
				pc.refillObservedSlotLocked()
				o.mu.Unlock()
				if st := <-first; st != want {
					t.Fatalf("first = %v, want %v", st, want)
				}
				if st := <-second; st != SendOK {
					t.Fatal(st)
				}
				expectWriterSlot(t, pc, "second")
				cut := pc.WriterQueueObservation()
				if cut.Depth != 0 || cut.Enqueued != 2 || cut.Taken != 2 || cut.UnknownReason != "" || o.waiters.Len() != 0 {
					t.Fatalf("queue cut = %+v, waiters = %d", cut, o.waiters.Len())
				}
			})
		})
	}
}

func TestWriterQueueFIFOTeardownReleasesWaiters(t *testing.T) {
	for _, want := range []SendStatus{SendChanClosed, SendWriterDone} {
		t.Run(want.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				near, far := net.Pipe()
				pc := New(101, near, Inbound, Options{ObserveWriterQueue: true})
				defer pc.Close()
				defer func() { _ = far.Close() }()
				c := blockingCtxConn{pc: pc}
				queued := c.saturate(t)
				var pending []<-chan SendStatus
				for range 4 {
					pending = append(pending, parkBlockingCtxSend(t, pc, t.Context(), []byte("parked")))
				}
				if want == SendChanClosed {
					pc.Close()
				} else {
					_ = far.Close()
				}
				for _, result := range pending {
					if st := <-result; st != want {
						t.Fatalf("waiter = %v, want %v", st, want)
					}
				}
				pc.Close()
				cut := pc.WriterQueueObservation()
				if !cut.WriterExited || cut.UnknownReason != "" || cut.Depth != 0 || cut.Enqueued != uint64(len(queued)) ||
					cut.Taken+cut.Drained != cut.Enqueued || pc.writerQueueObservation.waiters.Len() != 0 {
					t.Fatalf("terminal cut = %+v, waiters = %d", cut, pc.writerQueueObservation.waiters.Len())
				}
			})
		})
	}
}

func TestWriterQueueFIFOSecondFreedSlotIsAvailable(t *testing.T) {
	for _, observed := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			pc := &NetCore{sendCh: make(chan sendItem, 2), closing: make(chan struct{}), writerDone: make(chan struct{})}
			if observed {
				pc.writerQueueObservation = newWriterQueueObservation()
			}
			if pc.SendRaw([]byte("one")) != SendOK || pc.SendRaw([]byte("two")) != SendOK {
				t.Fatal("initial offers")
			}
			waiting := parkBlockingCtxSend(t, pc, t.Context(), []byte("third"))
			expectWriterSlot(t, pc, "one")
			if observed {
				cut := pc.WriterQueueObservation()
				if cut.Depth != 2 || cut.Enqueued != 3 || cut.Taken != 1 || cut.UnknownReason != "" {
					t.Fatalf("slot was not reassigned at dequeue: %+v", cut)
				}
			}
			expectWriterSlot(t, pc, "two")
			if st := pc.SendRaw([]byte("late")); st != SendOK {
				t.Fatalf("observed=%v: second slot refused: %v", observed, st)
			}
			if st := <-waiting; st != SendOK {
				t.Fatal(st)
			}
			expectWriterSlot(t, pc, "third")
			expectWriterSlot(t, pc, "late")
		})
	}
}

func TestObservedSyncBlockingDoesNotLoseFlushDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pc := fullWriterSlot(t, true)
		result := make(chan SendStatus, 1)
		start := time.Now()
		go func() { result <- pc.SendRawSyncBlocking([]byte("wait")) }()
		synctest.Wait()
		time.Sleep(syncFlushTimeout / 2)
		expectWriterSlot(t, pc, "initial")
		expectWriterSlot(t, pc, "wait")
		// Nobody acknowledges the admitted frame. The same budget bounds both phases.
		if status := <-result; status != SendTimeout {
			t.Fatalf("got %v", status)
		}
		if elapsed := time.Since(start); elapsed != syncFlushTimeout {
			t.Fatalf("queue and flush took %v, want %v", elapsed, syncFlushTimeout)
		}
	})
}
