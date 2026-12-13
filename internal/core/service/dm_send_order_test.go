package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// dm_send_order_test.go holds the order of one author's messages to one
// recipient: the order they were sent in is the order they are stored in,
// queued in and handed to the node in, whichever entry sent them and
// whatever each of them waited for.

func newTestMessageID(t *testing.T) domain.MessageID {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	return domain.MessageID(id)
}

// releaseOnFailure returns the release of a blocked call, and releases it
// when the test ends without having done so: a failed check must not leave
// the call, and the test's cleanups behind it, waiting.
func releaseOnFailure(t *testing.T, release chan struct{}) func() {
	t.Helper()
	var once sync.Once
	releaseNow := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseNow)
	return releaseNow
}

// A message the composer sent while an earlier one to the same recipient
// waits for the recipient's key waits behind it — outside the wipe barrier
// — even when it needs no key itself, and is stored after it.
func TestComposerSendWaitsForTheEarlierSendToTheSameRecipient(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	releaseOnce := releaseOnFailure(t, release)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	earlier, later := newTestMessageID(t), newTestMessageID(t)

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "earlier", PresetID: earlier}); err != nil {
		t.Fatal(err)
	}
	waitEntered(t, entered)
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "later", PresetID: later, WithoutLayer: true}); err != nil {
		t.Fatal(err)
	}
	// Whether the later send ran to its end or waits for its turn, it holds
	// no place under the barrier: a wipe must not wait for the earlier
	// message's key either.
	waitUntil(t, "the later send left the wipe barrier", func() bool { return inflightSends(r, g.peer()) == 0 })
	if rowStored(t, g, string(later)) {
		t.Fatal("the later message was stored while the earlier one waited for the recipient's key")
	}

	releaseOnce()
	waitUntil(t, "both messages are stored", func() bool {
		return rowStored(t, g, string(earlier)) && rowStored(t, g, string(later))
	})
	first, second := storedRow(t, g, string(earlier)), storedRow(t, g, string(later))
	if first.RowID >= second.RowID {
		t.Fatalf("the earlier message is stored at rowid %d, after the later one at %d", first.RowID, second.RowID)
	}
	waitUntil(t, "the sends released their places", func() bool { return inflightSends(r, g.peer()) == 0 })
}

// blockFirstRecordRead makes the node's first answer about the recipient's
// record wait for release, and reports when it was asked. Every later
// answer is the default one: no record.
func (g gatedClient) blockFirstRecordRead(t *testing.T) (entered, release chan struct{}) {
	t.Helper()
	entered, release = make(chan struct{}), make(chan struct{})
	var asked atomic.Int32
	g.noStoredRecord.Unset()
	g.resolver.EXPECT().VerifiedRecord(mock.Anything, mock.Anything).RunAndReturn(
		func(domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, bool) {
			if asked.Add(1) == 1 {
				close(entered)
				<-release
			}
			return domain.VerifiedRecordView{}, false
		}).Maybe()
	return entered, release
}

// A send to a recipient does not start while an earlier send to it, from
// any entry, is still deciding and writing: the later one reads the queue
// and the contact only once the earlier one is held or handed to the node.
func TestSendWaitsForTheEarlierSendToTheSameRecipient(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	online.Store(true)
	if answer := g.client.dm.awaitLayerLookup(ctx, g.peer()); answer != layerLookupFinished {
		t.Fatalf("the recipient's key was not resolved: %d", answer)
	}
	// The contact is required now, and every decision about it reads the
	// record the node holds: that read is where the earlier send stops.
	entered, release := g.blockFirstRecordRead(t)
	releaseOnce := releaseOnFailure(t, release)
	earlier, later := newTestMessageID(t), newTestMessageID(t)

	earlierDone := make(chan error, 1)
	go func() {
		_, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: "earlier", PresetID: earlier})
		earlierDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the earlier send never asked for the recipient's record")
	}
	laterDone := make(chan error, 1)
	go func() {
		_, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: "later", PresetID: later})
		laterDone <- err
	}()
	waitUntil(t, "the later send finished or waits for its turn", func() bool {
		return len(laterDone) == 1 || g.client.dm.sendTurns.waiting(g.peer()) == 1
	})
	if rowStored(t, g, string(later)) {
		t.Fatal("the later message was stored while the earlier one was still being sent")
	}

	releaseOnce()
	for name, done := range map[string]chan error{"earlier": earlierDone, "later": laterDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s send: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("the %s send never finished", name)
		}
	}
	first, second := storedRow(t, g, string(earlier)), storedRow(t, g, string(later))
	if first.RowID >= second.RowID {
		t.Fatalf("the earlier message is stored at rowid %d, after the later one at %d", first.RowID, second.RowID)
	}
}

// Sends from many callers at once to a recipient whose key is not known are
// all held, and the queue they form is the order they were written in: the
// time each joined is never below the time of a message written before it.
func TestConcurrentHeldSendsQueueInTheOrderTheyWereWritten(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	const senders = 30
	var sends sync.WaitGroup
	failures := make(chan error, senders)
	for i := 0; i < senders; i++ {
		sends.Add(1)
		go func() {
			defer sends.Done()
			if _, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: "concurrent"}); err != nil {
				failures <- err
			}
		}()
	}
	sends.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("send: %v", err)
	}
	queue := awaitPendingRows(t, g, senders)
	for at := 1; at < len(queue); at++ {
		if queue[at].RowID <= queue[at-1].RowID {
			t.Fatalf("queue position %d holds rowid %d after rowid %d: the queue is not the order the messages were written in",
				at, queue[at].RowID, queue[at-1].RowID)
		}
	}
}

// A file announce keeps its place among the composer's messages as a text
// does: a text sent after it waits for it, even one that needs no key while
// the announce waits for the recipient's.
func TestComposerSendWaitsForAnEarlierFileAnnounce(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	releaseOnce := releaseOnFailure(t, release)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New(), FileBridge: &FileTransferBridge{}})
	// The announce goes out as the message it carries; what the file
	// manager does with it is not this test's.
	r.prepareAndSend = func(ctx context.Context, to domain.PeerIdentity, msg domain.OutgoingDM, _ domain.FileAnnouncePayload) (*AnnounceResult, error) {
		sent, err := g.client.SendDirectMessage(ctx, to, msg)
		if err != nil {
			return nil, err
		}
		return &AnnounceResult{Sent: sent, FileID: domain.FileID(sent.ID), Ref: directMessageRef(*sent)}, nil
	}
	announce, later := newTestMessageID(t), newTestMessageID(t)

	if err := r.SendFileAnnounce(context.Background(), g.peer(), domain.OutgoingDM{Body: "file", PresetID: announce}, fileReplyMeta, nil); err != nil {
		t.Fatal(err)
	}
	waitEntered(t, entered)
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "later", PresetID: later, WithoutLayer: true}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the later send left the wipe barrier", func() bool { return inflightSends(r, g.peer()) == 0 })
	if rowStored(t, g, string(later)) {
		t.Fatal("the later message was stored while the earlier file announce waited for the recipient's key")
	}

	releaseOnce()
	waitUntil(t, "both messages are stored", func() bool {
		return rowStored(t, g, string(announce)) && rowStored(t, g, string(later))
	})
	first, second := storedRow(t, g, string(announce)), storedRow(t, g, string(later))
	if first.RowID >= second.RowID {
		t.Fatalf("the file announce is stored at rowid %d, after the later message at %d", first.RowID, second.RowID)
	}
	waitUntil(t, "the sends released their places", func() bool { return inflightSends(r, g.peer()) == 0 })
}

// A wipe that starts while a message waits for an earlier one to the same
// recipient keeps it out of the history it clears, as it does for a
// message waiting for the recipient's key.
func TestWipeDuringTheComposerTurnWaitKeepsTheMessageOut(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	releaseOnce := releaseOnFailure(t, release)
	bus := ebus.New()
	failed := make(chan ebus.MessageSendFailedResult, 2)
	bus.Subscribe(ebus.TopicMessageSendFailed, func(result ebus.MessageSendFailedResult) { failed <- result })
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: bus})

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "earlier"}); err != nil {
		t.Fatal(err)
	}
	waitEntered(t, entered)
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "later", WithoutLayer: true}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the later send waits for its turn", func() bool { return r.composerTurns.waiting(g.peer()) == 1 })
	waitUntil(t, "the later send left the wipe barrier", func() bool { return inflightSends(r, g.peer()) == 0 })
	r.convDeleteRetry.mu.Lock()
	r.convDeleteRetry.entries[g.peer()] = &pendingConversationDelete{}
	r.convDeleteRetry.mu.Unlock()
	releaseOnce()

	for range 2 {
		select {
		case result := <-failed:
			if !errors.Is(result.Err, ErrConversationDeleteInflight) {
				t.Fatalf("send failed with %v, want ErrConversationDeleteInflight", result.Err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a send neither failed nor finished")
		}
	}
	history, err := g.client.dm.FetchConversation(context.Background(), g.peer())
	if err != nil || len(history) != 0 {
		t.Fatalf("history = %v, %v; want both messages kept out", history, err)
	}
}

// A send still waiting for its turn when the router stops gives up with
// ErrRouterShuttingDown and holds no place under the wipe barrier.
func TestComposerTurnWaitEndsWithTheRouter(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	stopped, stop := context.WithCancel(context.Background())
	stop()
	r.opCtx = stopped
	earlier := r.composerTurns.take(g.peer())
	defer earlier.leave()
	later := r.composerTurns.take(g.peer())
	defer later.leave()
	if !r.convDeleteRetry.acquireSendIfNoPending(g.peer()) {
		t.Fatal("no place under the barrier")
	}
	slot := sendSlot{router: r, peer: g.peer(), held: true}
	defer slot.release()

	err := r.awaitComposerTurnOutsideBarrier(&slot, r.peerStampOf(g.peer()), later)
	if !errors.Is(err, ErrRouterShuttingDown) {
		t.Fatalf("turn wait after the router stopped = %v, want ErrRouterShuttingDown", err)
	}
	if slot.held || inflightSends(r, g.peer()) != 0 {
		t.Fatal("a send that gave up still holds its place under the barrier")
	}
}

// A caller that stops waiting for the recipient's turn gets its context's
// error, leaves the line, and nothing is stored for it.
func TestSendThatStopsWaitingForItsTurnStoresNothing(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.switchableRecipient(t)
	earlier := g.client.dm.sendTurns.take(g.peer())
	defer earlier.leave()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id := newTestMessageID(t)
	done := make(chan error, 1)
	go func() {
		_, err := g.client.SendDirectMessage(ctx, g.peer(), domain.OutgoingDM{Body: "gave up", PresetID: id})
		done <- err
	}()
	waitUntil(t, "the send waits for its turn", func() bool { return g.client.dm.sendTurns.waiting(g.peer()) == 1 })
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("send that stopped waiting = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the send kept waiting after its caller stopped")
	}
	if rowStored(t, g, string(id)) {
		t.Fatal("a send that never had its turn stored its message")
	}
	if got := g.client.dm.sendTurns.waiting(g.peer()); got != 0 {
		t.Fatalf("the send that gave up still waits in line: %d", got)
	}
}

// A message carries the moment the author sent it, not the moment its send
// got past the recipient's key lookup or the earlier message's turn: the
// later message here waits behind the earlier one, and both are stored at
// the times the composer read when each was sent.
func TestComposerMessageKeepsTheMomentItWasSent(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	releaseOnce := releaseOnFailure(t, release)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	sentEarlier := time.Now().UTC().Truncate(time.Second).Add(-2 * time.Minute)
	sentLater := sentEarlier.Add(30 * time.Second)
	var composerNow atomic.Pointer[time.Time]
	composerNow.Store(&sentEarlier)
	r.presenceClock = func() time.Time { return *composerNow.Load() }
	earlier, later := newTestMessageID(t), newTestMessageID(t)

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "earlier", PresetID: earlier}); err != nil {
		t.Fatal(err)
	}
	waitEntered(t, entered)
	composerNow.Store(&sentLater)
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "later", PresetID: later, WithoutLayer: true}); err != nil {
		t.Fatal(err)
	}

	releaseOnce()
	waitUntil(t, "both messages are stored", func() bool {
		return rowStored(t, g, string(earlier)) && rowStored(t, g, string(later))
	})
	for _, want := range []struct {
		id string
		at time.Time
	}{{string(earlier), sentEarlier}, {string(later), sentLater}} {
		if got := storedRow(t, g, want.id).CreatedAt; got != want.at.Format(time.RFC3339) {
			t.Fatalf("message %s is stored at %s, want the moment it was sent, %s", want.id, got, want.at.Format(time.RFC3339))
		}
	}
	waitUntil(t, "the sends released their places", func() bool { return inflightSends(r, g.peer()) == 0 })
}
