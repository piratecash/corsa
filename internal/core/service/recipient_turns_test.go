package service

import (
	"context"
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// Turns of one recipient come one at a time, in the order they were taken,
// whatever order their holders wait in.
func TestRecipientTurnsComeInTheOrderTaken(t *testing.T) {
	t.Parallel()
	var turns recipientTurns
	peer := domain.PeerIdentity{1}
	first, second, third := turns.take(peer), turns.take(peer), turns.take(peer)
	if !first.ready() || second.ready() || third.ready() {
		t.Fatalf("ready = %v %v %v, want only the first", first.ready(), second.ready(), third.ready())
	}
	if got := turns.waiting(peer); got != 2 {
		t.Fatalf("waiting = %d, want 2", got)
	}
	first.leave()
	if !second.ready() || third.ready() {
		t.Fatal("leaving the head did not hand the turn to the next one")
	}
	second.leave()
	if err := third.await(context.Background()); err != nil {
		t.Fatalf("the last turn never came: %v", err)
	}
	third.leave()
	if got := turns.waiting(peer); got != 0 {
		t.Fatalf("waiting after every turn left = %d", got)
	}
	if len(turns.lines) != 0 {
		t.Fatalf("an empty line is kept: %d lines", len(turns.lines))
	}
}

// A turn that gives up before it came leaves its place without handing the
// head's turn on, and the turns behind it keep their order.
func TestRecipientTurnLeftBeforeItCameKeepsTheLine(t *testing.T) {
	t.Parallel()
	var turns recipientTurns
	peer := domain.PeerIdentity{1}
	head, gaveUp, behind := turns.take(peer), turns.take(peer), turns.take(peer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := gaveUp.await(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("await on an ended context = %v, want context.Canceled", err)
	}
	gaveUp.leave()
	gaveUp.leave()
	if behind.ready() {
		t.Fatal("a turn came while the head still holds it")
	}
	head.leave()
	if !behind.ready() {
		t.Fatal("the turn behind the one that gave up never came")
	}
	behind.leave()
}

// Lines of different recipients do not wait for each other.
func TestRecipientTurnsOfOtherRecipientsDoNotWait(t *testing.T) {
	t.Parallel()
	var turns recipientTurns
	held := turns.take(domain.PeerIdentity{1})
	defer held.leave()
	other := turns.take(domain.PeerIdentity{2})
	defer other.leave()
	if !other.ready() {
		t.Fatal("a turn waits for another recipient's line")
	}
}
