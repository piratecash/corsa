package service

import (
	"fmt"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestSeenCompactionKeepsExactAnnouncementDecision(t *testing.T) {
	c := newStoredConversation(t)
	t.Cleanup(func() {
		if !c.r.ShutdownDrain(2 * time.Second) {
			t.Error("drain")
		}
	})
	c.store(t, "read", 0, chatlog.StatusSeen)
	c.store(t, "unread", 1, chatlog.StatusDelivered)
	c.store(t, "first", 2, chatlog.StatusSeen)
	event := protocol.LocalChangeEvent{Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: "read", Sender: c.peer.String(), Recipient: c.me.Address}
	read := localMessageRef(event)
	unread := read
	unread.ID = "unread"
	missing := read
	missing.ID = "unwritten"
	c.r.mu.Lock()
	for _, ref := range []domain.MessageRef{read, unread, missing} {
		c.r.markMessageRefHandledLocked(ref)
	}
	for i := 0; i < seenSweepBatch; i++ {
		c.r.markMessageRefHandledLocked(domain.MessageRef{Topic: "dm", ID: fmt.Sprint(i), Sender: c.me.Address, Recipient: c.peer.String()})
	}
	c.r.mu.Unlock()
	c.r.compactSeen()
	if len(c.r.seenMessageIDs) != 2 || !c.r.seenMessageIDs[unread.Key()].announced || !c.r.seenMessageIDs[missing.Key()].handled {
		t.Fatalf("incorrect remaining gates: %d", len(c.r.seenMessageIDs))
	}
	c.r.onNewMessage(event)
	if countBeeps(t, c.r, 50*time.Millisecond) != 0 || len(c.r.unreadIDs[c.peer]) != 0 {
		t.Fatal("read replay triggered sound or badge")
	}
	// A read receipt alone does not consume a first live event.
	event.MessageID = "first"
	if apply, beep := c.r.lockLiveMessage(event, c.peer); !apply || !beep {
		t.Fatal("read but unannounced message lost its first live event")
	}
	c.r.mu.Unlock()
}

func TestSeenContactRemovalPreservesOtherConversations(t *testing.T) {
	r := newTestRouter()
	a, b := domaintest.ID("a"), domaintest.ID("b")
	me := r.client.Address().String()
	for _, peer := range []domain.PeerIdentity{a, b} {
		r.peers[peer] = &RouterPeerState{}
		r.markMessageRefHandledLocked(domain.MessageRef{ID: "same", Topic: "dm", Sender: peer.String(), Recipient: me})
	}
	if _, err := r.RemovePeer(a); err != nil {
		t.Fatal(err)
	}
	if len(r.seenMessageIDs) != 1 {
		t.Fatalf("remaining gates %d", len(r.seenMessageIDs))
	}
	ref := domain.MessageRef{ID: "same", Topic: "dm", Sender: b.String(), Recipient: me}
	if !r.seenMessageIDs[ref.Key()].announced {
		t.Fatal("forgot the surviving conversation")
	}
}

func BenchmarkSeenHeaderSelection(b *testing.B) {
	for _, n := range []int{100, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := newTestRouter()
			from, to := domaintest.ID("sender"), domaintest.ID("recipient")
			for i := range n {
				r.markMessageRefHandledLocked(domain.MessageRef{Topic: "dm", ID: fmt.Sprint(i), Sender: from.String(), Recipient: to.String()})
			}
			headers := []DMHeader{{ID: "42", Sender: from, Recipient: to}, {ID: "new", Sender: from, Recipient: to}}
			b.ReportAllocs()
			for b.Loop() {
				seen := r.handledHeaders(headers)
				if !seen[0] || seen[1] {
					b.Fatal("bad selection")
				}
			}
		})
	}
}

func TestSeenCompactionDoesNotRetireReplacement(t *testing.T) {
	r := newTestRouter()
	ref := domain.MessageRef{Topic: "dm", ID: "same", Sender: domaintest.ID("peer").String(), Recipient: r.client.Address().String()}
	r.markMessageRefHandledLocked(ref)
	cutoff := r.seenSerial
	delete(r.seenMessageIDs, ref.Key())
	r.markMessageRefHandledLocked(ref)
	if r.retireSeen([]domain.MessageRef{ref}, cutoff) != 1 {
		t.Fatal("retired a new arrival")
	}
}

func TestSeenLookupFailureKeepsEventQuiet(t *testing.T) {
	r := newTestRouter()
	peer := domaintest.ID("peer")
	r.history = newClosedChatlogStore(t, r.client.Address())
	event := protocol.LocalChangeEvent{Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: "repeat", Sender: peer.String(), Recipient: r.client.Address().String()}
	apply, beep := r.lockLiveMessage(event, peer)
	if apply {
		r.mu.Unlock()
	}
	if !apply || beep {
		t.Fatal("storage failure lost the event or replayed a notification")
	}
}

func TestAnnouncementCompactionRollsBackStaleBatch(t *testing.T) {
	c := newStoredConversation(t)
	c.store(t, "reused", 0, chatlog.StatusSeen)
	ref := directMessageRef(c.message("reused", 0))
	store := c.r.chatHistory().(*chatlog.Store)
	saved, err := store.RememberAnnouncements(t.Context(), []domain.MessageRef{ref}, func() bool { return false })
	if err != nil || len(saved) > 0 {
		t.Fatalf("stale batch returned %v, %v", saved, err)
	}
	if settled, err := store.AnnouncementSettled(t.Context(), ref); err != nil || settled {
		t.Fatalf("stale marker %v, %v", settled, err)
	}
}

func TestSeenCompactionDuringOverlappingDeletes(t *testing.T) {
	c := newStoredConversation(t)
	c.store(t, "reused", 0, chatlog.StatusSeen)
	ref := directMessageRef(c.message("reused", 0))
	store := c.r.chatHistory().(*chatlog.Store)
	c.r.markMessageRefHandledLocked(ref)
	for i := 0; i < seenSweepBatch; i++ {
		c.r.markMessageRefHandledLocked(domain.MessageRef{Topic: "dm", ID: fmt.Sprint(i), Sender: c.me.Address, Recipient: c.peer.String()})
	}
	// Match the scheduler's state just before its worker starts. A cancelled
	// sweep must restore the threshold even if no more messages arrive.
	c.r.seenCompacting = true
	c.r.seenSinceSweep = 0
	finish := c.r.beginSeenDeletion()
	if removed, err := store.DeleteByRef(t.Context(), ref); err != nil || !removed {
		t.Fatalf("delete: %v, %v", removed, err)
	}
	c.store(t, "reused", 1, chatlog.StatusSeen)
	// Another removal finishes while the first still owes its UI eviction.
	other := c.r.beginSeenDeletion()
	other()
	c.r.compactSeen()
	if settled, err := store.AnnouncementSettled(t.Context(), ref); err != nil || settled {
		t.Fatalf("replacement received an old notification decision: %v, %v", settled, err)
	}
	c.r.mu.Lock()
	delete(c.r.seenMessageIDs, ref.Key())
	c.r.mu.Unlock()
	finish()
	if !c.r.ShutdownDrain(3*time.Second) || len(c.r.seenMessageIDs) != 0 {
		t.Fatal("last deletion did not resume the pending sweep")
	}
}
