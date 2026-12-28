package netcore

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// Write would succeed. Hold the deadline operation until a second frame
// is already waiting, then refuse the deadline without touching the socket.
type refusingDeadlineConn struct {
	*gatedConn
	enteredDeadline chan struct{}
	releaseDeadline chan struct{}
	once            sync.Once
}

func (c *refusingDeadlineConn) SetWriteDeadline(at time.Time) error {
	if at.IsZero() {
		return nil
	}
	c.once.Do(func() { close(c.enteredDeadline) })
	<-c.releaseDeadline
	return errors.New("deadline unavailable")
}

type deadlineFailureTap struct {
	loadstandQueueTap
	attempted chan bool
}

func (s deadlineFailureTap) OnSendAttempt(_ []byte, ok bool) { s.attempted <- ok }

func TestWriteDeadlineFailureDrainsWithoutAcknowledging(t *testing.T) {
	for _, observed := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "observed"}[observed], func(t *testing.T) {
			conn := &refusingDeadlineConn{
				gatedConn: newAutoConn(), enteredDeadline: make(chan struct{}), releaseDeadline: make(chan struct{}),
			}
			pc := New(1, conn, Outbound, Options{ObserveWriterQueue: observed, LoadstandSessionID: [32]byte{1}})
			release := sync.OnceFunc(func() { close(conn.releaseDeadline) })
			defer pc.Close()
			defer release()
			tap := deadlineFailureTap{
				loadstandQueueTap: loadstandQueueTap{
					started: make(chan []byte, 2), prepared: make(chan []byte, 2), discarded: make(chan []byte, 2),
				},
				attempted: make(chan bool, 2),
			}
			pc.SetCaptureSink(tap)

			results := make(chan SendStatus, 2)
			go func() { results <- pc.SendRawSync([]byte("first\n")) }()
			select {
			case <-conn.enteredDeadline:
			case <-time.After(2 * time.Second):
				t.Fatal("writer did not set a deadline")
			}
			ack := make(chan struct{})
			if st := pc.queueFrame(sendItem{data: []byte("second\n"), ack: ack}); st != SendOK {
				t.Fatalf("queued frame: %v", st)
			}
			go func() { results <- pc.awaitFlush(ack, nil, nil) }()
			release()
			for range 2 {
				select {
				case st := <-results:
					if st != SendWriterDone {
						t.Fatalf("flush returned %v, want SendWriterDone", st)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("flush still waiting after deadline failure")
				}
			}
			if conn.closeCount() == 0 || conn.attemptCount() != 0 || len(tap.started) != 0 || len(tap.attempted) != 0 {
				t.Fatal("expected a closed socket without a write or capture attempt")
			}
			if len(tap.prepared) != 2 || len(tap.discarded) != 2 {
				t.Fatalf("loadstand prepared=%d discarded=%d", len(tap.prepared), len(tap.discarded))
			}
			if observed {
				cut := pc.WriterQueueObservation()
				if cut.Depth != 0 || cut.Enqueued != 2 || cut.Taken != 1 || cut.Drained != 1 || cut.UnknownReason != "" {
					t.Fatalf("queue after deadline failure: %+v", cut)
				}
			}
			for range 2 {
				prepared, discarded := <-tap.prepared, <-tap.discarded
				if &prepared[0] != &discarded[0] {
					t.Fatal("wrong loadstand offer discarded")
				}
			}
			if st := pc.SendRaw([]byte("late\n")); st != SendWriterDone {
				t.Fatalf("late offer: %v", st)
			}
		})
	}
}
