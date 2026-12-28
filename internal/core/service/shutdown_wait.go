package service

import (
	"context"
	"sync"
)

// shutdownWait joins a stage after its admission gate closes. A timed-out
// caller leaves exactly one waiter, shared by every subsequent attempt.
type shutdownWait struct {
	once sync.Once
	done chan struct{}
}

func (w *shutdownWait) wait(ctx context.Context, join func()) bool {
	w.once.Do(func() {
		w.done = make(chan struct{})
		go func() { join(); close(w.done) }()
	})
	select {
	case <-w.done:
		return true
	case <-ctx.Done():
		return false
	}
}
