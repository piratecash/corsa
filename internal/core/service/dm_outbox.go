package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_outbox.go schedules the queues of messages held for their recipients'
// layer keys (docs/protocol/layered-encryption.md, "The pending message").
// The queue itself is the store: a recipient's pending rows in the order
// each joined it (chatlog.AwaitingKeyOutgoingTo), which the send path keeps
// equal to the order they were written in (DMCrypto.sendTurns). What lives here is only who is drained
// when — one drain per recipient at a time, a bounded number of drains at
// once, and a pause that grows while a recipient's head keeps waiting.
//
// What a drain does is the router's (dm_router_outbox.go): it owns the
// conversation barriers a drain must pass.
//
// Ownership: mu guards recipients and inFlight. It is a leaf lock — nothing
// else is taken under it — and it is never held across a drain, a store
// read or a callback.

const (
	// outboxFirstPause is the pause after a drain that left its head
	// waiting for the key, and the start of the growing schedule.
	outboxFirstPause = 30 * time.Second
	// outboxMaxPause is where the pause stops growing, and how often the
	// store is read again for queues nothing announced.
	outboxMaxPause = 11 * time.Minute
	// outboxDrainSlots is how many recipients are drained at once. A drain
	// may wait for a layer-key request to the network; the node bounds its
	// own requests too, and a queue of many recipients must not turn into a
	// burst of them.
	outboxDrainSlots = 4
)

var errOutboxDependencyMissing = errors.New("service: dm outbox dependency missing")

// outboxDrainResult is how one drain of a recipient's queue ended.
type outboxDrainResult uint8

const (
	// outboxDrained — nothing waits for this recipient any more.
	outboxDrained outboxDrainResult = iota + 1
	// outboxWaitingForKey — the head still waits for the key: tried again
	// after a longer pause.
	outboxWaitingForKey
	// outboxNodeBusy — the node refused the key request as busy. That says
	// nothing about the contact: tried again after the same pause.
	outboxNodeBusy
	// outboxInterrupted — the drain could not run to the end: a removal of
	// the conversation, shutdown, a store fault. Tried again after the
	// first pause; the schedule is unchanged.
	outboxInterrupted
)

var outboxDrainResultNames = map[outboxDrainResult]string{
	outboxDrained:       "drained",
	outboxWaitingForKey: "waiting_for_key",
	outboxNodeBusy:      "node_busy",
	outboxInterrupted:   "interrupted",
}

func (r outboxDrainResult) String() string {
	if name, ok := outboxDrainResultNames[r]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(r))
}

// outboxDrainRequest is one drain of one recipient's queue.
type outboxDrainRequest struct {
	peer domain.PeerIdentity
	// dmRefused: the recipient's authoritative record turned direct
	// messages off. Every message waiting for it is settled, none is sent.
	dmRefused bool
}

// dmOutboxOpts is everything the scheduler is built from; every field is
// required.
type dmOutboxOpts struct {
	// Clock is the time the schedule is kept on.
	Clock func() time.Time
	// Drain drains one recipient's queue as far as it can.
	Drain func(context.Context, outboxDrainRequest) outboxDrainResult
	// PendingRecipients lists the recipients that have pending rows: the
	// pass at startup, and the periodic one that adopts queues nothing
	// announced.
	PendingRecipients func(context.Context) ([]domain.PeerIdentity, error)
	// Bell is rung by the client when a recipient's queue may move: every
	// hold of a message, whatever entry sent it, and the user's mark that
	// lets held messages go. The recipient is due at once.
	Bell *peerDoorbell
}

// outboxRecipient is the schedule of one recipient's queue.
type outboxRecipient struct {
	// claimed: a drain of this recipient is running. Nobody starts another.
	claimed bool
	// rerun: a wake-up arrived while claimed. The running drain may have
	// read the store before what woke it, so the recipient is due again the
	// moment it finishes.
	rerun bool
	due   time.Time
	// pause is the last pause after a waiting head; zero before the first.
	pause time.Duration
	// woken: the next drain was asked for by a wake-up, not by the schedule.
	// drainWoken is that answer for the drain running now.
	woken      bool
	drainWoken bool
	dmRefused  bool
}

// dmOutbox is the scheduler. See the file comment for ownership.
type dmOutbox struct {
	clock             func() time.Time
	drain             func(context.Context, outboxDrainRequest) outboxDrainResult
	pendingRecipients func(context.Context) ([]domain.PeerIdentity, error)
	bell              *peerDoorbell
	// wake is a one-slot doorbell for the run loop: a send never blocks,
	// and one pending ring covers any number of wake-ups.
	wake chan struct{}

	mu         sync.Mutex
	recipients map[domain.PeerIdentity]*outboxRecipient
	inFlight   int
	// nextPass is when the store is read again for queues nobody announced.
	nextPass time.Time
}

func newDMOutbox(opts dmOutboxOpts) (*dmOutbox, error) {
	switch {
	case opts.Clock == nil:
		return nil, fmt.Errorf("%w: clock", errOutboxDependencyMissing)
	case opts.Drain == nil:
		return nil, fmt.Errorf("%w: drain", errOutboxDependencyMissing)
	case opts.PendingRecipients == nil:
		return nil, fmt.Errorf("%w: pending recipients", errOutboxDependencyMissing)
	case opts.Bell == nil:
		return nil, fmt.Errorf("%w: pending queue bell", errOutboxDependencyMissing)
	}
	return &dmOutbox{
		clock:             opts.Clock,
		drain:             opts.Drain,
		pendingRecipients: opts.PendingRecipients,
		bell:              opts.Bell,
		wake:              make(chan struct{}, 1),
		recipients:        make(map[domain.PeerIdentity]*outboxRecipient),
	}, nil
}

// note says peer's queue may move now: a message was held for it, a route
// to it appeared, it was seen alive. It is due at once; a drain running for
// it is followed by another.
func (o *dmOutbox) note(peer domain.PeerIdentity) {
	if peer.IsZero() {
		return
	}
	o.mu.Lock()
	o.markDueLocked(o.recipientLocked(peer))
	o.mu.Unlock()
	o.ring()
}

// noteEveryRecipient is note for every queue known: a change of the routing
// table as a whole may have made any of them reachable.
func (o *dmOutbox) noteEveryRecipient() {
	o.mu.Lock()
	for _, recipient := range o.recipients {
		o.markDueLocked(recipient)
	}
	o.mu.Unlock()
	o.ring()
}

// noteDMAvailability records what the recipient's authoritative record says
// about direct messages. A refusal makes its queue due, to be settled.
func (o *dmOutbox) noteDMAvailability(peer domain.PeerIdentity, refused bool) {
	o.mu.Lock()
	recipient, known := o.recipients[peer]
	if !known && !refused {
		o.mu.Unlock()
		return
	}
	if !known {
		recipient = o.recipientLocked(peer)
	}
	recipient.dmRefused = refused
	if refused {
		o.markDueLocked(recipient)
	}
	o.mu.Unlock()
	o.ring()
}

// run drives the schedule until ctx ends, then waits for the drains it
// started.
func (o *dmOutbox) run(ctx context.Context) {
	var drains sync.WaitGroup
	defer drains.Wait()
	for {
		o.adoptPendingRecipientsIfDue(ctx)
		o.adoptRungRecipients()
		for _, request := range o.claimEveryDue() {
			drains.Add(1)
			go func(request outboxDrainRequest) {
				defer drains.Done()
				defer recoverLog("dmOutbox.drain")
				o.finish(request.peer, o.drain(ctx, request))
				o.ring()
			}(request)
		}
		timer := time.NewTimer(o.nextWait())
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-o.wake:
		case <-o.bell.rung:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// adoptPendingRecipientsIfDue reads the store for queues when the pass is
// due: at startup, then every outboxMaxPause. A queue already scheduled
// keeps its schedule; one nobody announced becomes due.
func (o *dmOutbox) adoptPendingRecipientsIfDue(ctx context.Context) {
	o.mu.Lock()
	due := !o.clock().Before(o.nextPass)
	o.mu.Unlock()
	if !due {
		return
	}
	peers, err := o.pendingRecipients(ctx)
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		log.Warn().Err(err).Msg("dm_outbox_pending_recipients_unreadable")
		o.nextPass = o.clock().Add(outboxFirstPause)
		return
	}
	for _, peer := range peers {
		if _, known := o.recipients[peer]; !known {
			o.markDueLocked(o.recipientLocked(peer))
		}
	}
	o.nextPass = o.clock().Add(outboxMaxPause)
}

// adoptRungRecipients makes due every recipient the bell was rung for since
// the last look: a message held for it may be the queue's first, or a drain
// running now may have read the store before it.
func (o *dmOutbox) adoptRungRecipients() {
	rung := o.bell.takeDue()
	if len(rung) == 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, peer := range rung {
		o.markDueLocked(o.recipientLocked(peer))
	}
}

// claimEveryDue claims every due recipient the free slots allow.
func (o *dmOutbox) claimEveryDue() []outboxDrainRequest {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.clock()
	var requests []outboxDrainRequest
	for peer, recipient := range o.recipients {
		if o.inFlight >= outboxDrainSlots {
			break
		}
		if recipient.claimed || recipient.due.After(now) {
			continue
		}
		requests = append(requests, o.claimLocked(peer, recipient))
	}
	return requests
}

// claimDue claims peer when it is due and a slot is free.
func (o *dmOutbox) claimDue(peer domain.PeerIdentity) (outboxDrainRequest, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	recipient, known := o.recipients[peer]
	if !known || recipient.claimed || recipient.due.After(o.clock()) || o.inFlight >= outboxDrainSlots {
		return outboxDrainRequest{}, false
	}
	return o.claimLocked(peer, recipient), true
}

// claimLocked marks the recipient drained by the caller. Caller holds o.mu.
func (o *dmOutbox) claimLocked(peer domain.PeerIdentity, recipient *outboxRecipient) outboxDrainRequest {
	recipient.claimed = true
	recipient.rerun = false
	recipient.drainWoken = recipient.woken
	recipient.woken = false
	o.inFlight++
	return outboxDrainRequest{peer: peer, dmRefused: recipient.dmRefused}
}

// finish releases the recipient after its drain and schedules what is
// left.
func (o *dmOutbox) finish(peer domain.PeerIdentity, result outboxDrainResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	recipient, known := o.recipients[peer]
	if !known || !recipient.claimed {
		return
	}
	recipient.claimed = false
	o.inFlight--
	now := o.clock()
	switch result {
	case outboxDrained:
		if !recipient.rerun {
			delete(o.recipients, peer)
			return
		}
	case outboxWaitingForKey:
		// Only an attempt the schedule made grows the pause. Wake-ups come
		// in bursts — a node's own start announces routes several times —
		// and each one that found the key still unknown would otherwise
		// push the attempt after the recipient's real return minutes away.
		if !recipient.drainWoken || recipient.pause == 0 {
			recipient.pause = nextOutboxPause(recipient.pause)
		}
		recipient.due = now.Add(recipient.pause)
	case outboxNodeBusy:
		if recipient.pause == 0 {
			recipient.pause = outboxFirstPause
		}
		recipient.due = now.Add(recipient.pause)
	default:
		recipient.due = now.Add(outboxFirstPause)
	}
	if recipient.rerun {
		recipient.due = now
		recipient.woken = true
	}
	log.Debug().Str("peer", logID(peer.String())).Str("result", result.String()).
		Dur("next_in", recipient.due.Sub(now)).Msg("dm_outbox_drain_finished")
}

// nextOutboxPause grows the pause after a waiting head the schedule tried:
// 30 s, doubled each time, up to 11 min.
func nextOutboxPause(previous time.Duration) time.Duration {
	if previous <= 0 {
		return outboxFirstPause
	}
	return min(previous*2, outboxMaxPause)
}

// nextWait is how long the run loop may sleep: until the earliest due
// recipient or the next pass over the store, whichever is first.
func (o *dmOutbox) nextWait() time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := o.clock()
	next := o.nextPass
	for _, recipient := range o.recipients {
		if !recipient.claimed && recipient.due.Before(next) {
			next = recipient.due
		}
	}
	return max(next.Sub(now), 0)
}

// drainRequestFor is the request a drain of peer would get now.
func (o *dmOutbox) drainRequestFor(peer domain.PeerIdentity) (outboxDrainRequest, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	recipient, known := o.recipients[peer]
	if !known {
		return outboxDrainRequest{}, false
	}
	return outboxDrainRequest{peer: peer, dmRefused: recipient.dmRefused}, true
}

// dueIn is how long until peer is due; zero when it is due or unknown.
func (o *dmOutbox) dueIn(peer domain.PeerIdentity) time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	recipient, known := o.recipients[peer]
	if !known {
		return 0
	}
	return max(recipient.due.Sub(o.clock()), 0)
}

// tracked reports whether peer has a schedule.
func (o *dmOutbox) tracked(peer domain.PeerIdentity) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, known := o.recipients[peer]
	return known
}

// recipientLocked returns peer's schedule, creating it. Caller holds o.mu.
func (o *dmOutbox) recipientLocked(peer domain.PeerIdentity) *outboxRecipient {
	recipient, known := o.recipients[peer]
	if !known {
		recipient = &outboxRecipient{}
		o.recipients[peer] = recipient
	}
	return recipient
}

// markDueLocked makes the recipient due now, or due again after the drain
// that is running. Caller holds o.mu.
func (o *dmOutbox) markDueLocked(recipient *outboxRecipient) {
	if recipient.claimed {
		recipient.rerun = true
		return
	}
	recipient.due = o.clock()
	recipient.woken = true
}

// ring wakes the run loop without blocking.
func (o *dmOutbox) ring() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}
