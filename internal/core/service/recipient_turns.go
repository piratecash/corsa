package service

import (
	"context"
	"sync"

	"github.com/piratecash/corsa/internal/core/domain"
)

// recipientTurns lines up the sends to each recipient: one runs at a time,
// in the order their turns were taken. Taking a turn never blocks, so a
// caller fixes its place at the moment it is asked to send and waits for
// it later, wherever the wait belongs.
//
// The zero value is ready to use. Ownership: mu guards lines and is a leaf:
// nothing else is taken under it, and it is never held while a turn waits
// or while its holder sends.
type recipientTurns struct {
	mu    sync.Mutex
	lines map[domain.PeerIdentity][]*recipientTurn
}

// recipientTurn is one place in a recipient's line. Its holder must leave
// it exactly once, whether or not the turn came.
type recipientTurn struct {
	owner *recipientTurns
	peer  domain.PeerIdentity
	// came is closed when the turn is at the head of its line.
	came chan struct{}
	left sync.Once
}

// take puts a new turn at the end of peer's line.
func (t *recipientTurns) take(peer domain.PeerIdentity) *recipientTurn {
	turn := &recipientTurn{owner: t, peer: peer, came: make(chan struct{})}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lines == nil {
		t.lines = make(map[domain.PeerIdentity][]*recipientTurn)
	}
	line := append(t.lines[peer], turn)
	t.lines[peer] = line
	if len(line) == 1 {
		close(turn.came)
	}
	return turn
}

// waiting is how many turns of peer's line have not come yet.
func (t *recipientTurns) waiting(peer domain.PeerIdentity) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return max(len(t.lines[peer])-1, 0)
}

// ready reports, without waiting, whether the turn has come.
func (turn *recipientTurn) ready() bool {
	select {
	case <-turn.came:
		return true
	default:
		return false
	}
}

// await waits until the turn comes or ctx ends; the error is ctx's. A turn
// that did not come must still be left.
func (turn *recipientTurn) await(ctx context.Context) error {
	select {
	case <-turn.came:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// leave takes the turn out of its line. When it was the head, the next
// turn comes; a turn that never came only gives up its place.
func (turn *recipientTurn) leave() {
	turn.left.Do(func() {
		turn.owner.remove(turn)
	})
}

func (t *recipientTurns) remove(turn *recipientTurn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	line := t.lines[turn.peer]
	for at, queued := range line {
		if queued != turn {
			continue
		}
		line = append(line[:at:at], line[at+1:]...)
		if at == 0 && len(line) > 0 {
			close(line[0].came)
		}
		break
	}
	if len(line) == 0 {
		delete(t.lines, turn.peer)
		return
	}
	t.lines[turn.peer] = line
}
