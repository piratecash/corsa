package service

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
)

// Lose the ACK to a datagram, close SQLite, and deliver a retry to a
// fresh receiver. Only the identity and state file survive.
func TestConversationDeleteDatagramRetryAfterRestart(t *testing.T) {
	t.Parallel()
	t.Run("control_DM_with_new_message", func(t *testing.T) {
		testWipeRetryAfterRestart(t, false)
	})
	t.Run("datagram_with_empty_conversation", func(t *testing.T) {
		testWipeRetryAfterRestart(t, true)
	})
}

func testWipeRetryAfterRestart(t *testing.T, datagram bool) {
	ctx := t.Context()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	owner := domain.PeerIdentityFromWire(id.Address)
	peer := domain.PeerIdentityFromWire("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	path := filepath.Join(t.TempDir(), "state.db")
	const requestID = "cd000000-1111-4222-8333-444444444444"
	payload, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{RequestID: requestID})
	if err != nil {
		t.Fatal(err)
	}
	var answers int
	open := func() (*DMRouter, func() error) {
		t.Helper()
		db := newTestStateDBAt(t, owner, path)
		bus := ebus.New()
		t.Cleanup(bus.Shutdown)
		svc := node.NewService(clientNodeConfig(t, "127.0.0.1:0", nil), id, bus)
		t.Cleanup(svc.WaitBackground)
		client := &DesktopClient{id: id, localNode: svc, chatLog: testChatlogStore(db.Executor(), owner)}
		client.wireSubServices()
		client.RegisterConversationControl(bus)
		r, err := NewDMRouter(client, DMRouterOpts{EventBus: bus})
		if err != nil {
			t.Fatal(err)
		}
		client.reactionControl.deleteRouter.Store(r)
		r.dispatchControlConversationDeleteAckFn = func(_ context.Context, to domain.PeerIdentity, ack domain.ConversationDeleteAckPayload) error {
			if to != peer || ack.RequestID != requestID || ack.Status != domain.ConversationDeleteStatusApplied {
				t.Fatalf("unexpected ACK to %s: %+v", to, ack)
			}
			answers++
			return nil
		}
		return r, db.Close
	}
	before, closeDB := open()
	seedConversation(t, before.client, owner, peer, "ce000000-2222-4444-8888-cccccccccccc")
	if ok, err := before.client.reactionControl.ApplyDeleteCommand(ctx, peer, domain.DMCommandConversationDelete, []byte(payload)); !ok || err != nil {
		t.Fatalf("datagram accepted=%t err=%v", ok, err)
	}
	if rows, err := before.client.chatlog.Store().Read(ctx, "dm", peer); err != nil || len(rows) != 0 || answers != 1 {
		t.Fatalf("initial wipe left %d rows, ACKs=%d err=%v", len(rows), answers, err)
	}
	if err := closeDB(); err != nil {
		t.Fatal(err)
	}

	after, _ := open()
	if datagram {
		// With no remaining history the original datagram can still be
		// acknowledged. An unrelated request must not inherit that admission.
		another, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{
			RequestID: "cd000001-1111-4222-8333-444444444444",
		})
		if err != nil {
			t.Fatal(err)
		}
		control := after.client.reactionControl
		if ok, err := control.ApplyDeleteCommand(ctx, peer, domain.DMCommandConversationDelete, []byte(another)); ok || err != nil {
			t.Fatalf("unrelated datagram accepted=%t err=%v", ok, err)
		}
		if ok, err := control.ApplyDeleteCommand(ctx, peer, domain.DMCommandConversationDelete, []byte(payload)); !ok || err != nil || answers != 2 {
			t.Fatalf("empty conversation retry accepted=%t ACKs=%d err=%v", ok, answers, err)
		}
		return
	}

	const newID = "cf000000-2222-4444-8888-cccccccccccc"
	seedConversation(t, after.client, owner, peer, newID)
	after.handleInboundConversationDelete(peer, payload)
	rows, err := after.client.chatlog.Store().Read(ctx, "dm", peer)
	if err != nil || len(rows) != 1 || rows[0].ID != newID || answers != 2 {
		t.Fatalf("retry must acknowledge the original wipe and keep the new message: rows=%+v ACKs=%d err=%v", rows, answers, err)
	}
}
