package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// dm_outbox_entries_test.go runs the entries other than the composer into
// the queue of messages held for a recipient's layer key: the SDK's send
// with residence, DesktopClient.SendDirectMessage and the router's
// synchronous send the RPC uses. None of them waits for the recipient's
// resolution, and none lets a later message overtake a held one.

// answerBudget is how long a send that does not wait for the recipient's
// resolution may take: local work only, far below the resolution's own
// budget the old send waited out.
const answerBudget = 2 * time.Second

// §14 "RPC and SDK answered at once": the SDK's send to a contact whose
// resolution hangs comes back at once, held, instead of waiting for the
// resolution within the caller's context.
func TestSDKSendAnswersAtOnceWhileTheContactIsResolved(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	started := time.Now()
	sent, err := g.client.SendDirectMessageWithOwnDMResidence(ctx, ctx, g.peer(), domain.OutgoingDM{Body: "while the contact is resolved"})
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("SDK send = %v, want the message held", err)
	}
	if elapsed > answerBudget {
		t.Fatalf("the SDK send answered after %s; it waited for the resolution", elapsed)
	}
	if outcome, known := sent.SendOutcome.Get(); !known || outcome != domain.SendProtectionAwaitingKey {
		t.Fatalf("SDK send outcome = %v (known %v), want awaiting_key", outcome, known)
	}
	if rows := awaitPendingRows(t, g, 1); rows[0].ID != sent.ID {
		t.Fatalf("pending row %s, echo %s", rows[0].ID, sent.ID)
	}
	// The send did not wait, but it did start the resolution the queue
	// will send the message on.
	waitEntered(t, entered)
}

// §14 "RPC and SDK answered at once": the router's synchronous send, which
// the RPC answers with, returns the message's id and its outcome without
// waiting for the recipient's resolution.
func TestRouterSendAnswersAtOnceWithTheIDAndTheOutcome(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	defer close(release)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	started := time.Now()
	queued, err := r.SendMessage(ctx, g.peer(), domain.OutgoingDM{Body: "over the RPC"})
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("SendMessage = %v", err)
	}
	if elapsed > answerBudget {
		t.Fatalf("SendMessage answered after %s; it waited for the resolution", elapsed)
	}
	if !queued.ID.IsValid() || queued.Protection != domain.SendProtectionAwaitingKey || queued.CreatedAt.IsZero() {
		t.Fatalf("SendMessage = %+v, want an id, a composition time and awaiting_key", queued)
	}
	if rows := awaitPendingRows(t, g, 1); rows[0].ID != string(queued.ID) {
		t.Fatalf("pending row %s, answer %s", rows[0].ID, queued.ID)
	}
	waitEntered(t, entered)
}

// A contact whose key is known: the router's synchronous send seals at once
// and answers queued.
func TestRouterSendOfAKnownContactAnswersQueued(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.switchableRecipient(t).Store(true)
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the contact was not resolved: %d", answer)
	}
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})

	queued, err := r.SendMessage(context.Background(), g.peer(), domain.OutgoingDM{Body: "known key"})
	if err != nil || queued.Protection != domain.SendProtectionQueued {
		t.Fatalf("SendMessage = %+v, %v; want queued", queued, err)
	}
	if row := storedRow(t, g, string(queued.ID)); row.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("stored row %s, want sent", row.DeliveryStatus)
	}
}

// A message held by DesktopClient.SendDirectMessage — no router in the call
// — reaches the queue that drains it: the queue learns of the recipient at
// once, not at its next pass over the store minutes later.
func TestHoldThroughTheClientWakesTheQueue(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	loopCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.outbox.run(loopCtx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	waitUntil(t, "the queue's first pass over the store", func() bool {
		r.outbox.mu.Lock()
		defer r.outbox.mu.Unlock()
		return !r.outbox.nextPass.IsZero()
	})

	if _, err := g.client.SendDirectMessage(context.Background(), g.peer(), domain.OutgoingDM{Body: "held by the client"}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the queue scheduled the recipient", func() bool { return r.outbox.tracked(g.peer()) })
}

// §14 "order" through the SDK's send: m1 waits for the key; m2, written
// once the key is known, waits behind it, and the queue sends m1 first.
func TestSDKSendNeverOvertakesAHeldMessage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	send := func(body string) *DirectMessage {
		t.Helper()
		sent, err := g.client.SendDirectMessageWithOwnDMResidence(ctx, ctx, g.peer(), domain.OutgoingDM{Body: body})
		if err != nil {
			t.Fatalf("SDK send of %q = %v", body, err)
		}
		return sent
	}
	assertQueueKeepsOrder(t, g, r, online, send)
}

// §14 "order" through DesktopClient.SendDirectMessage.
func TestClientSendNeverOvertakesAHeldMessage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	send := func(body string) *DirectMessage {
		t.Helper()
		sent, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: body})
		if err != nil {
			t.Fatalf("client send of %q = %v", body, err)
		}
		return sent
	}
	assertQueueKeepsOrder(t, g, r, online, send)
}

// assertQueueKeepsOrder: m1 is held, the key becomes known, m2 is sent
// through the same entry and is held behind m1 instead of going out; the
// drain then sends both, m1 first.
func assertQueueKeepsOrder(t *testing.T, g gatedClient, r *DMRouter, online interface{ Store(bool) }, send func(string) *DirectMessage) {
	t.Helper()
	first := send("m1")
	if first.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("m1 = %s, want awaiting_key", first.ReceiptStatus)
	}
	// Let the offline lookup finish before lifting its pause. Otherwise
	// awaitLayerLookup can join that same unsuccessful request.
	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the key was not resolved: %d", answer)
	}
	second := send("m2")
	if second.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("m2 = %s with m1 still waiting; it overtook m1", second.ReceiptStatus)
	}
	if got := r.drainPendingTo(context.Background(), outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	m1, m2 := storedRow(t, g, first.ID), storedRow(t, g, second.ID)
	if m1.DeliveryStatus != domain.DeliveryStatusSent || m2.DeliveryStatus != domain.DeliveryStatusSent || m1.RowID >= m2.RowID {
		t.Fatalf("after the drain: m1 %s/%d, m2 %s/%d", m1.DeliveryStatus, m1.RowID, m2.DeliveryStatus, m2.RowID)
	}
}
