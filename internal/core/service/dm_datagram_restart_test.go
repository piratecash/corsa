package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Lose the first session's verified receipt at its last step before SQLite.
// Both peers use their normal transports, validation and history conversion.
type restartReceiptStore struct {
	*MessageStoreAdapter
	receipts chan protocol.DeliveryReceipt
	lose     bool
}

func (s restartReceiptStore) UpdateDeliveryStatus(ctx context.Context, r protocol.DeliveryReceipt) bool {
	select {
	case s.receipts <- r:
	default:
	}
	return !s.lose && s.MessageStoreAdapter.UpdateDeliveryStatus(ctx, r)
}

func TestDMDatagramDesktopRestartAfterLostReceipt(t *testing.T) {
	a := newDMHistoryProfile(t, freeLoopbackAddress(t))
	b := newDMHistoryProfile(t, freeLoopbackAddress(t), a.cfg.ListenAddress)
	const text = "one message across two starts"
	ref := domain.MessageRef{Topic: "dm", Sender: a.id.Address, Recipient: b.id.Address}
	var fingerprint domain.EnvelopeFingerprint
	for _, phase := range []string{"lost", "retry"} {
		ctx := t.Context()
		first := phase == "lost"
		receipts := make(chan protocol.DeliveryReceipt, 1)
		alice, stopAlice := a.start(t, func(c *DesktopClient) {
			c.localNode.RegisterMessageStore(restartReceiptStore{c.store, receipts, first})
			// Deliberately opt in again before the retry loop starts. The old
			// row may have reached a writer and must still follow D4.
			if err := c.localNode.SetDatagramPeers(domain.DTypeDM, domain.PeerIdentityFromWire(ref.Recipient)); err != nil {
				t.Fatal(err)
			}
		})
		var events <-chan protocol.LocalChangeEvent
		bob, stopBob := b.start(t, func(c *DesktopClient) {
			ch, cancel := c.localNode.SubscribeLocalChanges()
			t.Cleanup(cancel)
			events = ch
			if first {
				if err := c.localNode.SetDatagramPeers(domain.DTypeDeliveryReceipt, alice.Address()); err != nil {
					t.Fatal(err)
				}
			}
		})
		if first {
			trustEachOther(t, alice, bob)
			waitForSession(t, alice, bob.Address())
			waitForSession(t, bob, alice.Address())
			// Make the message older than the in-flight queue window on restart.
			sent, err := alice.SendDirectMessage(ctx, bob.Address(), domain.OutgoingDM{
				Body: text, FromComposer: true, CreatedAt: domain.TimeOf(time.Now().Add(-time.Minute)),
			})
			if err != nil {
				t.Fatal(err)
			}
			ref.ID = sent.ID
		}
		select {
		case r := <-receipts:
			if r.Status != protocol.ReceiptStatusDelivered || r.EnvelopeFingerprint.IsZero() ||
				protocol.VerifyDeliveryReceipt(alice.localNode.LayerNetwork(), ref, r, identity.PublicKeyBase64(b.id.PublicKey), r.Signature) != nil {
				t.Fatal("missing verified envelope-bound receipt")
			}
			if first {
				fingerprint = r.EnvelopeFingerprint
			} else if fingerprint != r.EnvelopeFingerprint {
				t.Fatal("retry changed the signed envelope")
			}
		case <-time.After(20 * time.Second):
			t.Fatal("no signed receipt")
		}
		want := 1
		if first {
			waitUntilWithin(t, 5*time.Second, "one accepted DM datagram", func() bool {
				return dmDatagramStats(t, bob).accepted() == 1
			})
		} else {
			want = 0
			waitUntilWithin(t, 5*time.Second, "receipt settles retry with unknown prior path", func() bool { return alice.localNode.DHTStats().DeliveredUnknown == 1 })
			if got := dmDatagramStats(t, bob).accepted(); got != 0 {
				t.Fatalf("accepted %d DM datagrams on restart", got)
			}
		}
		pending, err := alice.store.UndeliveredOutgoing()
		if err != nil || len(pending) != want || (first && !pending[0].Emitted) {
			t.Fatalf("outbox after %s: %d pending, err %v", phase, len(pending), err)
		}
		if got := dmDatagramStats(t, alice).Senders.BySender[datagram.LocalSenderDM.String()].Attempts; got != uint64(want) {
			t.Fatalf("DM datagram attempts = %d, want %d", got, want)
		}
		row, ok, err := bob.chatLog.EntryByRef(ctx, ref)
		if err != nil || !ok || row.DeliveryStatus != chatlog.StatusDelivered || !directmsg.IsLocalHistory(row.Body) {
			t.Fatalf("missing archived DM: %v", err)
		}
		chats, err := bob.chatLog.ListConversations(ctx)
		if err != nil || len(chats) != 1 || chats[0].UnreadCount != 1 {
			t.Fatalf("expected one unread message: %v", err)
		}
		history, err := bob.FetchConversation(ctx, alice.Address())
		if err != nil || len(history) != 1 || history[0].ID != ref.ID || history[0].Body != text {
			t.Fatalf("expected one readable DM: %v", err)
		}
		n := 0
		for len(events) > 0 {
			if ev := <-events; ev.Type == protocol.LocalChangeNewMessage && ev.MessageID == ref.ID {
				n++
			}
		}
		if n != want {
			t.Fatalf("new-message events = %d, want %d", n, want)
		}
		stopBob()
		stopAlice()
	}
}
