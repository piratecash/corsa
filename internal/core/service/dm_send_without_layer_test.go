package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_send_without_layer_test.go runs the author's explicit choice to send
// waiting messages without the post-quantum layer through the queue
// (docs/protocol/layered-encryption.md, "What the interface shows"): the
// head and every message before the chosen one go classic, in order, and
// nothing behind it is touched.

func TestSendWithoutLayerCannotMarkLayeredResend(t *testing.T) {
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "held resend", RequireLayer: true}); err != nil {
		t.Fatal(err)
	}
	queue := awaitPendingRows(t, g, 1)
	view, err := g.client.ContactProtection(t.Context(), g.peer())
	if err != nil || len(view.Queue) != 1 || view.Queue[0].WithoutLayerOffered {
		t.Fatalf("queue = %+v, %v", view.Queue, err)
	}
	id := domain.MessageID(queue[0].ID)
	if n, err := g.client.SendWaitingWithoutLayer(t.Context(), g.peer(), id); !errors.Is(err, domain.ErrSendWithoutLayerRefused) || n != 0 {
		t.Fatalf("marked %d: %v", n, err)
	}
	// A choice recorded by an earlier build cannot relax the sealed retry.
	if _, err := g.client.chatLog.MarkSendWithoutLayer(t.Context(), g.peer(), []domain.MessageID{id}); err != nil {
		t.Fatal(err)
	}
	if got := r.drainPendingTo(t.Context(), outboxDrainRequest{peer: g.peer()}); got != outboxWaitingForKey {
		t.Fatalf("pending resend: %v", got)
	}
	if storedRow(t, g, string(id)).DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		t.Fatal("resend left the queue without a key")
	}
}

func TestSendWithoutLayerThroughTheChosenMessage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	for _, body := range []string{"first", "second", "third"} {
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	queue := awaitPendingRows(t, g, 3)

	view, err := g.client.ContactProtection(ctx, g.peer())
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Queue) != 3 || view.Queue[0].ID != domain.MessageID(queue[0].ID) {
		t.Fatalf("queue view = %+v", view.Queue)
	}

	chosen, err := g.client.SendWaitingWithoutLayer(ctx, g.peer(), domain.MessageID(queue[1].ID))
	if err != nil || chosen != 2 {
		t.Fatalf("send without the layer = %d, %v; want the head and the chosen one", chosen, err)
	}
	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxWaitingForKey {
		t.Fatalf("drain = %s, want the third still waiting", got)
	}
	for at, want := range []domain.DeliveryStatus{domain.DeliveryStatusSent, domain.DeliveryStatusSent, domain.DeliveryStatusAwaitingKey} {
		row := storedRow(t, g, queue[at].ID)
		if row.DeliveryStatus != want {
			t.Fatalf("message %d is %s, want %s", at, row.DeliveryStatus, want)
		}
		if want != domain.DeliveryStatusSent {
			continue
		}
		note, err := chatlog.OwnSendNoteFromMetadata(row.Metadata)
		if reason, ok := note.WithoutLayer.Get(); err != nil || !ok || reason != domain.ClassicSentByUser {
			t.Fatalf("message %d note = %+v, %v", at, note, err)
		}
		if shown := historyMessage(t, g, queue[at].ID); shown.Protection != domain.ClassicMessageProtection() {
			t.Fatalf("message %d went under %v", at, shown.Protection)
		}
	}
}

func TestSendWithoutLayerOfAMessageThatNoLongerWaits(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	_, err := g.client.SendWaitingWithoutLayer(context.Background(), g.peer(), domain.MessageID(testUUID(0x51)))
	if !errors.Is(err, domain.ErrHeldMessageNotFound) {
		t.Fatalf("err = %v, want ErrHeldMessageNotFound", err)
	}
}

// A head the author chose to send without the layer does not wait for the
// contact's resolution first: whatever it answers, the head goes classic.
func TestChosenHeadDoesNotWaitForALookup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	var lookups atomic.Int32
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			lookups.Add(1)
			return domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown
		}).Maybe()
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "only"}); err != nil {
		t.Fatal(err)
	}
	queue := awaitPendingRows(t, g, 1)
	awaitNoLayerLookup(t, g)
	if _, err := g.client.SendWaitingWithoutLayer(ctx, g.peer(), domain.MessageID(queue[0].ID)); err != nil {
		t.Fatal(err)
	}
	g.liftLookupPause()
	before := lookups.Load()
	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want drained", got)
	}
	if after := lookups.Load(); after != before {
		t.Fatalf("the drain asked the node %d more times for a head chosen without the layer", after-before)
	}
}

// sentAndSettled sends body classic and settles it undeliverable for
// reason, as the verdicts of a recipient that cannot read the layer do, and
// loads the conversation into the router's cache.
func sentAndSettled(t *testing.T, g gatedClient, r *DMRouter, body string, reason domain.UndeliverableReason) DirectMessage {
	t.Helper()
	ctx := context.Background()
	if err := g.client.MarkContactClassicUntilKeys(ctx, g.peer()); err != nil {
		t.Fatal(err)
	}
	sent, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.client.ClearContactClassicUntilKeys(ctx, g.peer()); err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: g.self.Address, Recipient: g.recipient.Address}
	if settled, err := g.client.chatLog.MarkUndeliverable(ctx, ref, domain.DeliveryStatusSent, reason); err != nil || !settled {
		t.Fatalf("settle: %v, %v", settled, err)
	}
	messages, err := g.client.FetchConversation(ctx, g.peer())
	if err != nil {
		t.Fatal(err)
	}
	r.cache.Load(g.peer(), messages, 0)
	return *sent
}

// A message its recipient could not read is sent again as a new message
// that names it, without the layer, by the author's choice.
func TestResendWithoutLayerIsANewMessageNamingTheOriginal(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	original := sentAndSettled(t, g, r, "read me again", domain.UndeliverableNoSignedReceipt)

	if err := r.ResendWithoutLayer(g.peer(), domain.MessageID(original.ID)); err != nil {
		t.Fatalf("resend: %v", err)
	}
	resend := awaitResendOf(t, g, original.ID)
	if resend.ID == original.ID || resend.Body != "read me again" || resend.Protection != domain.ClassicMessageProtection() {
		t.Fatalf("resend = %+v", resend)
	}
	if reason, ok := resend.OwnNote.Send.WithoutLayer.Get(); !ok || reason != domain.ClassicSentByUser {
		t.Fatalf("resend note = %+v", resend.OwnNote)
	}
	if row := storedRow(t, g, original.ID); row.DeliveryStatus != domain.DeliveryStatusUndeliverable {
		t.Fatalf("the original moved to %s", row.DeliveryStatus)
	}
}

func TestResendWithoutLayerIsOfferedOnlyForAnUnreadableLayer(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	rejected := sentAndSettled(t, g, r, "refused on its own grounds", domain.UndeliverableLayerRejected)
	if err := r.ResendWithoutLayer(g.peer(), domain.MessageID(rejected.ID)); !errors.Is(err, domain.ErrResendWithoutLayerNotOffered) {
		t.Fatalf("err = %v, want ErrResendWithoutLayerNotOffered", err)
	}
}

// awaitResendOf waits for the resend of original with its send note.
func awaitResendOf(t *testing.T, g gatedClient, original string) DirectMessage {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		messages, err := g.client.FetchConversation(context.Background(), g.peer())
		if err != nil {
			t.Fatal(err)
		}
		// The note is written right after the node stored the row, so a
		// read between the two sees the row without it.
		for _, msg := range messages {
			if msg.RetryOf == domain.MessageID(original) && !msg.OwnNote.Send.Empty() {
				return msg
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no resend of %s in %+v", original, messages)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Under require_layered no message goes without the layer, not even by the
// author's choice: neither the waiting ones nor a resend.
func TestRequireLayeredRefusesEveryChoiceWithoutTheLayer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	original := sentAndSettled(t, g, r, "unreadable", domain.UndeliverableNoSignedReceipt)
	g.client.dm.protection.policy = domain.DMProtectionRequireLayered

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "held under require"}); err != nil {
		t.Fatal(err)
	}
	queue := awaitPendingRows(t, g, 1)
	if _, err := g.client.SendWaitingWithoutLayer(ctx, g.peer(), domain.MessageID(queue[0].ID)); !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("waiting: err = %v, want ErrSendWithoutLayerRefused", err)
	}
	if err := r.ResendWithoutLayer(g.peer(), domain.MessageID(original.ID)); !errors.Is(err, domain.ErrSendWithoutLayerRefused) {
		t.Fatalf("resend: err = %v, want ErrSendWithoutLayerRefused", err)
	}
}
