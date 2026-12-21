package service

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func deleteEndpoint(t *testing.T, address, bootstrap string) (*runningClient, *DMRouter) {
	t.Helper()
	cfg := clientNodeConfig(t, address, []string{bootstrap})
	cfg.Type = domain.NodeTypeFull
	cfg.EnableDatagramV1 = true
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	c, _ := launchClientNode(t, cfg, id, filepath.Join(t.TempDir(), "state.db"), nodeKeepsDeleteStore)
	r, err := NewDMRouter(c.DesktopClient, DMRouterOpts{EventBus: c.bus})
	if err != nil {
		t.Fatal(err)
	}
	r.Start()
	t.Cleanup(func() {
		if !r.ShutdownDrain(5 * time.Second) {
			t.Error("router did not stop")
		}
	})
	select {
	case <-r.startupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("router startup timed out")
	}
	return c, r
}

func deleteQueued(t *testing.T, c *runningClient) int {
	t.Helper()
	summary, err := c.localNode.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Selection map[string]struct {
			Queued int `json:"queued"`
		} `json:"transport_selection"`
	}
	if err := json.Unmarshal(summary, &result); err != nil {
		t.Fatal(err)
	}
	return result.Selection["dm_control"].Queued
}

// Real loopback sessions and both SQLite stores. An ACK comes back to a
// requester whose last local message is already gone, for both commands.
func TestDeleteDatagramEndToEnd(t *testing.T) {
	ctx := t.Context()
	aa, bb := freeLoopbackAddress(t), freeLoopbackAddress(t)
	alice, ar := deleteEndpoint(t, aa, bb)
	bob, _ := deleteEndpoint(t, bb, aa)
	trustEachOther(t, alice, bob)
	a, b := alice.Address(), bob.Address()
	waitForSession(t, alice, b)
	waitForSession(t, bob, a)
	if err := alice.localNode.SetDatagramPeers(domain.DTypeDMControl, b); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		name              string
		conversation, ack bool
		target            string
	}{
		{"message_default_ack", false, false, "a1000000-2222-4444-8888-cccccccccccc"},
		{"message_selected_ack", false, true, "a2000000-2222-4444-8888-cccccccccccc"},
		{"conversation_selected_ack", true, true, "a3000000-2222-4444-8888-cccccccccccc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.ack {
				if err := bob.localNode.SetDatagramPeers(domain.DTypeDMControl, a); err != nil {
					t.Fatal(err)
				}
			}
			msg := chatlog.Entry{
				ID: tc.target, Sender: a.String(), Recipient: b.String(),
				Body: "ciphertext", CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
				Flag: string(protocol.MessageFlagSenderDelete), DeliveryStatus: protocol.ReceiptStatusDelivered,
			}
			insertChatlogEntry(t, alice.chatlog, b, msg)
			insertChatlogEntry(t, bob.chatlog, a, msg)
			stranger := domain.PeerIdentityFromWire("cccccccccccccccccccccccccccccccccccccccc")
			request, err := domain.MarshalMessageDeletePayload(domain.MessageDeletePayload{TargetID: domain.MessageID(tc.target)})
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := bob.reactionControl.ApplyDeleteCommand(ctx, stranger, domain.DMCommandMessageDelete, []byte(request)); ok || err != nil {
				t.Fatalf("stranger was not rejected: ok=%v err=%v", ok, err)
			}
			if _, found, err := bob.chatlog.Store().EntryByID(ctx, domain.MessageID(tc.target)); !found || err != nil {
				t.Fatalf("stranger's request affected a message: found=%t err=%v", found, err)
			}
			if tc.conversation {
				// Start already runs the retry loop. A second manual sweep can
				// race its first dispatch of the same scheduled request.
				if err := ar.SendConversationDelete(ctx, b); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := ar.SendMessageDelete(ctx, b, domain.MessageID(tc.target)); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.ack {
				awaitControlDM(t, alice)
			}
			for deadline := time.Now().Add(deleteRetryTickPeriod + 8*time.Second); ; time.Sleep(20 * time.Millisecond) {
				var pending bool
				if tc.conversation {
					_, found, err := alice.chatlog.Store().ConversationDeleteIntentForPeer(ctx, b)
					if err != nil {
						t.Fatal(err)
					}
					pending = found
				} else {
					_, pending = deleteIntentFor(t, alice.DesktopClient, tc.target)
				}
				if !pending && deleteQueued(t, bob) == i {
					break
				}
				if time.Now().After(deadline) {
					summary, _ := bob.localNode.FetchDatagramSummary()
					t.Fatalf("pending=%t; bob: %s", pending, summary)
				}
			}
			if n := deleteQueued(t, alice); n != i+1 {
				summary, _ := alice.localNode.FetchDatagramSummary()
				t.Fatalf("request count = %d, want %d: %s", n, i+1, summary)
			}
			if _, found, err := bob.chatlog.Store().EntryByID(ctx, domain.MessageID(tc.target)); err != nil || found {
				t.Fatalf("recipient retained message %v, %v", found, err)
			}
			if len(bob.control) > 0 || len(alice.control) > 0 {
				t.Fatal("unexpected simultaneous control DM")
			}
		})
	}
}
