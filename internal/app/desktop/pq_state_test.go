package desktop

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/rpc"
	"github.com/piratecash/corsa/internal/core/service"
)

// fakePQBackend answers the window's protection reads from a fixed view and
// records the author's choices.
type fakePQBackend struct {
	mu       sync.Mutex
	view     service.ContactProtectionView
	reads    int
	sentFor  []domain.MessageID
	marked   []domain.PeerIdentity
	cleared  []domain.PeerIdentity
	released []domain.LayerReleaseToken
	token    domain.LayerReleaseToken
}

func (f *fakePQBackend) ContactProtection(context.Context, domain.PeerIdentity) (service.ContactProtectionView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	return f.view, nil
}

func (f *fakePQBackend) SendWaitingWithoutLayer(_ context.Context, _ domain.PeerIdentity, through domain.MessageID) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sentFor = append(f.sentFor, through)
	return 1, nil
}

func (f *fakePQBackend) MarkContactClassicUntilKeys(_ context.Context, peer domain.PeerIdentity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, peer)
	return nil
}

func (f *fakePQBackend) ClearContactClassicUntilKeys(_ context.Context, peer domain.PeerIdentity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleared = append(f.cleared, peer)
	return nil
}

func (f *fakePQBackend) PreviewContactLayerRelease(_ context.Context, peer domain.PeerIdentity) (domain.LayerReleasePreview, error) {
	return domain.LayerReleasePreview{Peer: peer, RequiredSince: 7, KeyVerified: true, KeyConflicts: 1, Token: f.token}, nil
}

func (f *fakePQBackend) ConfirmContactLayerRelease(_ context.Context, _ domain.PeerIdentity, token domain.LayerReleaseToken) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, token)
	return nil
}

func (f *fakePQBackend) snapshot() fakePQBackend {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakePQBackend{reads: f.reads, sentFor: append([]domain.MessageID(nil), f.sentFor...), marked: append([]domain.PeerIdentity(nil), f.marked...), released: append([]domain.LayerReleaseToken(nil), f.released...)}
}

// waitFor runs the frame's sync until done holds, as frames would.
func waitFor(t *testing.T, w *Window, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		w.syncContactProtection()
		time.Sleep(5 * time.Millisecond)
	}
}

func pqStateTestWindow(backend *fakePQBackend) *Window {
	w := newProtectionTestWindow()
	w.pqSource = backend
	me, peer := pqTestPeers()
	w.snap.MyAddress, w.snap.ActivePeer = me, peer
	w.snap.ActiveMessages = []service.DirectMessage{pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqOwnMessage("m2", domain.DeliveryStatusAwaitingKey)}
	return w
}

// TestOpenConversationReadsItsProtectionAndOffersTheChoice: the open
// conversation's waiting messages make the window read the contact's
// protection; once read, the second message's menu offers to send it and the
// one before it without the layer, and confirming hands exactly that choice
// to the node.
func TestOpenConversationReadsItsProtectionAndOffersTheChoice(t *testing.T) {
	backend := &fakePQBackend{view: service.ContactProtectionView{
		Policy: domain.DMProtectionPreferLayered,
		Queue:  []service.QueuedMessageView{waitingFor("m1", domain.LayerWaitAwaitingKey, true), waitingFor("m2", domain.LayerWaitBehindEarlierMessage, true)},
	}}
	w := pqStateTestWindow(backend)
	_, peer := pqTestPeers()

	waitFor(t, w, "the open conversation's read", func() bool { return w.contactProtectionView(peer) != nil })
	second := w.snap.ActiveMessages[1]
	action, offered := w.msgMenuPQAction(second).Get()
	if !offered || action != pqSendThroughWithoutLayer {
		t.Fatalf("second message offers %v, %v", action, offered)
	}
	if caption := w.headerPendingCaption(peer); caption == "" || !strings.Contains(caption, w.t("chat.queue_waiting_pq")) {
		t.Fatalf("header caption %q does not say the queue waits for the key", caption)
	}

	w.openSendWithoutLayerDialog(action, second)
	if w.pq.dialog.send.messages != 2 || w.pqDialogTitle(pqDialogSendWithoutLayer) != w.tCount("pq.send.title_batch", 2) {
		t.Fatalf("dialog: %+v, title %q", w.pq.dialog.send, w.pqDialogTitle(pqDialogSendWithoutLayer))
	}
	send := w.pq.dialog.send
	w.pq.dialog.shut()
	w.confirmSendWithoutLayer(send)
	waitFor(t, w, "the choice", func() bool { return len(backend.snapshot().sentFor) == 1 })
	if got := backend.snapshot().sentFor[0]; got != "m2" {
		t.Fatalf("sent through %q, want m2", got)
	}
	reads := backend.snapshot().reads
	waitFor(t, w, "the read after the choice", func() bool { return backend.snapshot().reads > reads })
}

// TestMarkEndedRereadsTheContact: the mark "no PQ until keys" ending by
// itself makes the window read its contacts again, so the menu stops
// offering to take back a mark that is gone.
func TestMarkEndedRereadsTheContact(t *testing.T) {
	backend := &fakePQBackend{view: service.ContactProtectionView{Policy: domain.DMProtectionPreferLayered, ClassicUntilKeys: true}}
	w := pqStateTestWindow(backend)
	_, peer := pqTestPeers()
	waitFor(t, w, "the first read", func() bool { return w.contactProtectionView(peer) != nil })
	if menu, _ := w.peerMenuPQ(peer).Get(); menu.mark != domain.Some(pqUnmarkClassic) {
		t.Fatalf("marked contact's item: %+v", menu)
	}

	backend.mu.Lock()
	backend.view.ClassicUntilKeys = false
	backend.mu.Unlock()
	w.handleContactClassicMarkEnded(peer)
	waitFor(t, w, "the read after the mark ended", func() bool {
		view := w.contactProtectionView(peer)
		return view != nil && !view.ClassicUntilKeys
	})
	if menu, _ := w.peerMenuPQ(peer).Get(); menu.mark != domain.Some(pqMarkClassic) {
		t.Fatalf("after the mark ended: %+v", menu)
	}
}

// TestMarkAsksOnlyToSet: setting the mark opens its confirmation and changes
// nothing until confirmed; taking it back goes at once.
func TestMarkAsksOnlyToSet(t *testing.T) {
	backend := &fakePQBackend{}
	w := pqStateTestWindow(backend)
	_, peer := pqTestPeers()

	w.setContactClassicMark(peer, pqMarkClassic)
	if !w.pq.dialog.is(pqDialogMarkClassic) || len(backend.snapshot().marked) != 0 {
		t.Fatal("setting the mark did not ask first")
	}
	w.pq.dialog.shut()
	w.confirmContactClassicMark(peer)
	waitFor(t, w, "the mark", func() bool { return len(backend.snapshot().marked) == 1 })

	w.setContactClassicMark(peer, pqUnmarkClassic)
	if w.pqDialogOpen() {
		t.Fatal("taking the mark back asked")
	}
	waitFor(t, w, "the unmark", func() bool {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		return len(backend.cleared) == 1
	})
}

// TestReleaseGoesThroughTheInProcessSurface: the release dialog previews
// and confirms through the window's in-process commands, confirms only
// after the acknowledgement, and hands back the previewed token.
func TestReleaseGoesThroughTheInProcessSurface(t *testing.T) {
	var digest [32]byte
	digest[0] = 7
	backend := &fakePQBackend{token: domain.NewLayerReleaseToken(digest)}
	w := pqStateTestWindow(backend)
	w.cmdTable = rpc.NewCommandTable()
	rpc.RegisterContactLayerReleaseCommands(w.cmdTable, backend)
	_, peer := pqTestPeers()

	w.openLayerReleaseDialog(peer)
	waitFor(t, w, "the preview", func() bool {
		w.pollLayerRelease()
		return w.pq.dialog.release.phase == layerReleaseReady
	})
	if paragraphs := w.pqDialogParagraphs(pqDialogRelease); len(paragraphs) != 2 || paragraphs[0] != w.t("pq.release.since", 7)+" · "+w.t("pq.release.key_verified")+" · "+w.t("pq.release.conflicts", 1) {
		t.Fatalf("release summary: %q", paragraphs)
	}
	w.confirmLayerRelease()
	if w.pq.dialog.release.phase != layerReleaseReady || len(backend.snapshot().released) != 0 {
		t.Fatal("the release went without the acknowledgement")
	}
	w.pq.dialog.release.acknowledged = true
	w.confirmLayerRelease()
	waitFor(t, w, "the release", func() bool {
		w.pollLayerRelease()
		return !w.pqDialogOpen()
	})
	if got := backend.snapshot().released; len(got) != 1 || got[0] != backend.token {
		t.Fatalf("released with %q, want the previewed token", got)
	}
}

// TestUpgradeNoticeShowsOnceWhenDue: the notice opens on its own when due,
// and closing it any way records it as shown.
func TestUpgradeNoticeShowsOnceWhenDue(t *testing.T) {
	w := newProtectionTestWindow()
	w.prefs = &Preferences{}
	w.openDueNotices()
	if w.pqDialogOpen() {
		t.Fatal("a notice opened with none due")
	}
	w.prefs.noteLayeredDeliveryUpgrade(true)
	w.openDueNotices()
	if !w.pq.dialog.is(pqDialogUpgrade) {
		t.Fatal("the due notice did not open")
	}
	w.dismissPQDialog()
	if w.prefs.layeredDeliveryNoticeDue() {
		t.Fatal("the closed notice is still due")
	}
	w.openDueNotices()
	if w.pqDialogOpen() {
		t.Fatal("the notice opened a second time")
	}
}
