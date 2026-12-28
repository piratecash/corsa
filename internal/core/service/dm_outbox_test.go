package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_outbox_test.go runs the queue of messages held for a recipient's layer
// key through the router: what is stored while the message waits, how it
// leaves the queue, and what nothing may do to the order of a recipient's
// messages.

// switchableRecipient makes the recipient's node answer nothing until the
// returned switch is turned on, and its record and key after.
func (g gatedClient) switchableRecipient(t *testing.T) *atomic.Bool {
	t.Helper()
	var online atomic.Bool
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			if online.Load() {
				return g.liveAnswer(t), nil
			}
			return domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown
		}).Maybe()
	return &online
}

// liftLookupPause ends the pause the gate keeps after a fruitless
// resolution, so the next drain asks the node again at once.
func (g gatedClient) liftLookupPause() {
	g.client.dm.liftLayerLookupPause(g.peer())
}

func lookupPaused(g gatedClient) bool {
	lookups := g.client.dm.protection.lookups
	lookups.mu.Lock()
	defer lookups.mu.Unlock()
	_, paused := lookups.pausedUntil[g.peer()]
	return paused
}

func TestEmptyOutboxDoesNotResolveKeys(t *testing.T) {
	g := newGatedClient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if got := r.drainPendingTo(t.Context(), outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("empty queue: %v", got)
	}
	g.resolver.AssertNumberOfCalls(t, "EnsureLayerKey", 0)
}

// News about one recipient — a route to it, evidence it is up — lifts the
// gate's pause on it, so the drain it wakes asks the node instead of
// answering from the pause; a refresh of the table as a whole lifts nothing,
// since it comes with every announcement cycle.
func TestNewsAboutARecipientLiftsTheLookupPause(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if answer := g.client.dm.awaitLayerLookup(ctx, g.peer()); answer != layerLookupFinished {
		t.Fatalf("lookup = %v, want finished", answer)
	}
	if !lookupPaused(g) {
		t.Fatal("a fruitless resolution left no pause")
	}

	r.noteRouteChange(ebus.RouteTableChange{Reason: domain.RouteChangeSnapshot})
	if !lookupPaused(g) {
		t.Fatal("a refresh of the whole table lifted the pause")
	}
	r.noteRouteChange(ebus.RouteTableChange{Reason: domain.RouteChangeAnnouncement, PeerID: g.peer()})
	if lookupPaused(g) {
		t.Fatal("a route to the recipient left the pause in place")
	}
}

func TestDMOutboxRetriesHeldMessagesOnIdentityProof(t *testing.T) {
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	for _, body := range []string{"first", "second"} {
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	held := awaitPendingRows(t, g, 2)
	awaitNoLayerLookup(t, g)
	online.Store(true)
	state := ebus.IdentityResolutionState{
		Target: g.peer(), Authority: domain.IdentityAuthorityAuthoritative, DMAvailable: domain.DMAvailabilityYes,
		Usable: true, Lifecycle: domain.IdentityResolutionActive,
	}
	r.noteRecipientResolution(state)
	if !lookupPaused(g) {
		t.Fatal("an unfinished lookup lifted the pause")
	}
	state.Lifecycle = domain.IdentityResolutionSucceeded
	r.noteRecipientResolution(state)
	due := r.outbox.claimEveryDue()
	if len(due) != 1 || due[0].peer != g.peer() || r.drainPendingTo(t.Context(), due[0]) != outboxDrained {
		t.Fatal("completed lookup did not drain the queue")
	}
	for _, row := range held {
		if storedRow(t, g, row.ID).DeliveryStatus != domain.DeliveryStatusSent {
			t.Fatal("message still held after proof")
		}
	}
}

func awaitPendingRows(t *testing.T, g gatedClient, n int) []chatlog.Entry {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rows, err := g.client.chatLog.AwaitingKeyOutgoingTo(context.Background(), g.peer())
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == n {
			return rows
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending rows = %d, want %d", len(rows), n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// storedRow is the row of one message as the conversation holds it.
func storedRow(t *testing.T, g gatedClient, id string) chatlog.Entry {
	t.Helper()
	entries, err := g.client.chatLog.Read(context.Background(), "dm", g.peer())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.ID == id {
			return entry
		}
	}
	t.Fatalf("message %s is not in the conversation", id)
	return chatlog.Entry{}
}

func rowStored(t *testing.T, g gatedClient, id string) bool {
	t.Helper()
	entries, err := g.client.chatLog.Read(context.Background(), "dm", g.peer())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.ID == id {
			return true
		}
	}
	return false
}

// assertNoPlaintextOnDisk reads every file the database may have written
// the text into: the database itself, its write-ahead log and its rollback
// journal.
func assertNoPlaintextOnDisk(t *testing.T, dbPath, text string) {
	t.Helper()
	for _, path := range []string{dbPath, dbPath + "-wal", dbPath + "-journal"} {
		raw, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(text)) {
			t.Fatalf("%s holds the pending message in plaintext", filepath.Base(path))
		}
	}
}

func historyMessage(t *testing.T, g gatedClient, id string) DirectMessage {
	t.Helper()
	history, err := g.client.dm.FetchConversation(context.Background(), g.peer())
	if err != nil {
		t.Fatal(err)
	}
	for _, msg := range history {
		if msg.ID == id {
			return msg
		}
	}
	t.Fatalf("message %s is not in the history (%d messages)", id, len(history))
	return DirectMessage{}
}

// §14 "first message, the recipient is unreachable": the message waits in
// its own row, sealed locally — nothing of its text reaches SQLite, its log
// or its journal — and the history shows it with its text, awaiting the
// key. Once the key is known it is sealed under both layers and replaces
// that row in place: same rowid, same composition time.
func TestHeldMessageLeavesNoPlaintextOnDiskAndIsReplacedInPlace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	g := newGatedClientAt(t, dbPath)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})

	const text = "boris-is-unreachable-7f3a9c"
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: text, FromComposer: true}); err != nil {
		t.Fatal(err)
	}
	held := awaitPendingRows(t, g, 1)[0]
	assertNoPlaintextOnDisk(t, dbPath, text)
	if shown := historyMessage(t, g, held.ID); shown.Body != text || shown.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("pending message reads as %q / %q", shown.Body, shown.ReceiptStatus)
	}

	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	sent := storedRow(t, g, held.ID)
	if sent.DeliveryStatus != domain.DeliveryStatusSent || sent.RowID != held.RowID || sent.CreatedAt != held.CreatedAt {
		t.Fatalf("replaced row: status %s rowid %d created_at %s; want sent, %d, %s",
			sent.DeliveryStatus, sent.RowID, sent.CreatedAt, held.RowID, held.CreatedAt)
	}
	if strings.HasPrefix(sent.Body, identity.PendingSealPrefix) || strings.HasPrefix(sent.Body, mainnetPendingPrefix) {
		t.Fatal("the replaced row still holds the pending seal")
	}
	layered, err := domain.LayeredMessageProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	if shown := historyMessage(t, g, held.ID); shown.Body != text || shown.Protection != layered {
		t.Fatalf("sent message reads as %q under %v, want under both layers", shown.Body, shown.Protection)
	}
	assertNoPlaintextOnDisk(t, dbPath, text)
}

// §14 "order": while a message to the recipient waits, the next one waits
// behind it even when the key is already known, through every send path.
// The queue then leaves head first.
func TestMessageBehindAPendingOneWaitsToo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "first"}); err != nil {
		t.Fatal(err)
	}
	awaitPendingRows(t, g, 1)
	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "second"}); err != nil {
		t.Fatal(err)
	}
	awaitPendingRows(t, g, 2)
	if third, err := g.client.SendDirectMessageWithOwnDMResidence(ctx, ctx, g.peer(), domain.OutgoingDM{Body: "third"}); err != nil || third.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("a send past the queue = %+v, %v; want it held behind", third, err)
	}
	queue := awaitPendingRows(t, g, 3)

	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	first, second, third := storedRow(t, g, queue[0].ID), storedRow(t, g, queue[1].ID), storedRow(t, g, queue[2].ID)
	for _, row := range []chatlog.Entry{first, second, third} {
		if row.DeliveryStatus != domain.DeliveryStatusSent {
			t.Fatalf("after the drain: %s is %s", row.ID, row.DeliveryStatus)
		}
	}
	if first.RowID >= second.RowID || second.RowID >= third.RowID {
		t.Fatalf("after the drain the order is %d, %d, %d", first.RowID, second.RowID, third.RowID)
	}
	if shown := historyMessage(t, g, queue[0].ID); shown.Body != "first" {
		t.Fatalf("head reads %q", shown.Body)
	}
}

// §14 "head of the queue": a head that does not open is settled
// undeliverable(pending_open_failed) — announced, never sealed or sent —
// and the message behind it goes out.
func TestHeadThatDoesNotOpenIsSettledAndTheQueueMovesOn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	bus := ebus.New()
	settled := make(chan ebus.MessageUndeliverable, 2)
	bus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) { settled <- event })
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: bus})
	for _, body := range []string{"damaged", "intact"} {
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	queue := awaitPendingRows(t, g, 2)
	// A body sealed for another row: valid in form, wrong in its binding.
	foreign, err := g.self.SealPending(identity.PendingMessage{
		Network: g.client.localNode.LayerNetwork(), Recipient: g.peer(), ID: domain.MessageID(queue[1].ID),
		CreatedAt: time.Now().UTC(), Decision: mustPendingDecision(t),
	}, []byte(`{"body":"planted"}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.db.ExecContext(ctx, `UPDATE messages SET body = ? WHERE id = ?`, string(foreign), queue[0].ID); err != nil {
		t.Fatal(err)
	}

	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	head := storedRow(t, g, queue[0].ID)
	reason, ok, err := chatlog.UndeliverableReasonFromMetadata(head.Metadata)
	if err != nil || !ok || head.DeliveryStatus != domain.DeliveryStatusUndeliverable || reason != domain.UndeliverablePendingOpenFailed {
		t.Fatalf("head = %s (%v %v %v), want undeliverable(pending_open_failed)", head.DeliveryStatus, reason, ok, err)
	}
	if next := storedRow(t, g, queue[1].ID); next.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("the message behind the head is %s, want sent", next.DeliveryStatus)
	}
	select {
	case event := <-settled:
		if event.Ref.ID != queue[0].ID || event.Reason != domain.UndeliverablePendingOpenFailed {
			t.Fatalf("announced %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the settlement was not announced")
	}
}

// §14 "head of the queue": a recipient whose authoritative record turns
// direct messages off while messages wait for its key settles every one of
// them undeliverable(recipient_refused_dm), head first; nothing is sealed.
func TestRecipientRefusingDMsSettlesTheQueue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	for _, body := range []string{"one", "two"} {
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	queue := awaitPendingRows(t, g, 2)

	r.noteRecipientResolution(ebus.IdentityResolutionState{
		Target: g.peer(), Authority: domain.IdentityAuthorityAuthoritative, DMAvailable: domain.DMAvailabilityNo,
	})
	request, known := r.outbox.drainRequestFor(g.peer())
	if !known || !request.dmRefused {
		t.Fatalf("the queue did not record the refusal: %+v %v", request, known)
	}
	if got := r.drainPendingTo(ctx, request); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	for _, row := range queue {
		stored := storedRow(t, g, row.ID)
		reason, ok, err := chatlog.UndeliverableReasonFromMetadata(stored.Metadata)
		if err != nil || !ok || reason != domain.UndeliverableRecipientRefusedDM {
			t.Fatalf("%s = %s (%v %v %v), want undeliverable(recipient_refused_dm)", row.ID, stored.DeliveryStatus, reason, ok, err)
		}
	}
}

// §14 "deleting a pending message": the message is removed locally and the
// peer is asked nothing — it never had it — and the drain sends what is
// left of the queue and never the deleted one.
func TestDeletingAPendingMessageAsksThePeerNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	for _, body := range []string{"regretted", "kept"} {
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	queue := awaitPendingRows(t, g, 2)

	route, err := r.SendMessageDelete(ctx, g.peer(), domain.MessageID(queue[0].ID))
	if err != nil || route != domain.MessageDeleteRouteRecalled {
		t.Fatalf("delete of a pending message = %q, %v; want %q", route, err, domain.MessageDeleteRouteRecalled)
	}
	var intents int
	if err := g.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_delete_intents`).Scan(&intents); err != nil || intents != 0 {
		t.Fatalf("delete intents = %d, %v; the peer must not be asked", intents, err)
	}

	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if got := r.drainPendingTo(ctx, outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	if rowStored(t, g, queue[0].ID) {
		t.Fatal("the deleted message came back")
	}
	if kept := storedRow(t, g, queue[1].ID); kept.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("the message behind the deleted one is %s, want sent", kept.DeliveryStatus)
	}
}

// A replacement for a row deleted between the drain's read and its write is
// discarded by the store: nothing is inserted and the drain goes on.
func TestReplacementOfAVanishedRowIsDiscarded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "vanishing"}); err != nil {
		t.Fatal(err)
	}
	held := awaitPendingRows(t, g, 1)[0]
	if _, err := g.db.ExecContext(ctx, `DELETE FROM messages WHERE id = ?`, held.ID); err != nil {
		t.Fatal(err)
	}
	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if answer := g.client.dm.awaitLayerLookup(ctx, g.peer()); answer != layerLookupFinished {
		t.Fatalf("the recipient's key was not resolved: %d", answer)
	}
	outcome, err := g.client.dm.replacePendingDM(ctx, held, admitEveryPendingRow)
	if err != nil || outcome.step != pendingReplacementDiscarded {
		t.Fatalf("replacement of a vanished row = %+v, %v; want discarded", outcome, err)
	}
	if rowStored(t, g, held.ID) {
		t.Fatal("the replacement inserted the vanished row")
	}
}

// A message held at compose time is held to the size the strictest
// profile can carry: one that could never be sealed is refused while the
// author is still there, not discovered too large once the key arrives.
func TestHeldMessageTooLargeForTheLayerIsRefusedAtCompose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	_, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: strings.Repeat("a", 17200)})
	if !errors.Is(err, directmsg.ErrEnvelopeTooLarge) {
		t.Fatalf("oversized held message = %v, want ErrEnvelopeTooLarge", err)
	}
	if rows, err := g.client.chatLog.AwaitingKeyOutgoingTo(ctx, g.peer()); err != nil || len(rows) != 0 {
		t.Fatalf("an oversized message was held: %d rows, %v", len(rows), err)
	}
}

// §14 "load": many messages to many recipients wait and all of them leave,
// each recipient's in order, through a bounded number of drains at a time.
// The order is the one the composer sent them in: it is the queue's order,
// the conversation's (rowid) and the order they leave in.
func TestQueueUnderLoad(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	const messages = 60
	composed := make([]domain.MessageID, messages)
	for i := range composed {
		composed[i] = newTestMessageID(t)
		if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "load " + strings.Repeat("x", i), PresetID: composed[i]}); err != nil {
			t.Fatal(err)
		}
	}
	queue := awaitPendingRows(t, g, messages)
	for i, row := range queue {
		if domain.MessageID(row.ID) != composed[i] {
			t.Fatalf("queue position %d holds the message sent as %d", i, slices.Index(composed, domain.MessageID(row.ID)))
		}
	}
	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()

	loopCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.outbox.run(loopCtx)
	}()
	awaitPendingRows(t, g, 0)
	cancel()
	<-done
	previous := int64(0)
	for i, row := range queue {
		stored := storedRow(t, g, row.ID)
		if stored.DeliveryStatus != domain.DeliveryStatusSent || stored.RowID <= previous {
			t.Fatalf("message %d: %s rowid %d after %d", i, stored.DeliveryStatus, stored.RowID, previous)
		}
		previous = stored.RowID
	}
}

// admitEveryPendingRow is the admission of a drain that refuses nothing.
func admitEveryPendingRow(pendingRow) domain.Optional[domain.UndeliverableReason] {
	return domain.None[domain.UndeliverableReason]()
}

func mustPendingDecision(t *testing.T) domain.PendingDMDecision {
	t.Helper()
	decision, err := domain.NewPendingDMDecision(domain.DefaultDMProtectionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	return decision
}

// A held message was not sent: the router's status line says it waits,
// not "message sent".
func TestHeldMessageIsNotReportedAsSent(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "held"}); err != nil {
		t.Fatal(err)
	}
	awaitPendingRows(t, g, 1)
	// SQLite can expose the row before the async sender publishes its status.
	if !r.DrainSends(5 * time.Second) {
		t.Fatal("sender did not finish")
	}
	if got := r.Snapshot().SendStatus; got != "message waits for the recipient's key" {
		t.Fatalf("send status = %q", got)
	}
}
