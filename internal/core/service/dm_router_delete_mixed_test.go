package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestConversationDeleteDatagramThenControlRetry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	sender, alice, a, sent := newTestDMRouterForConversationDelete(t)
	receiver, bob, b, _ := newTestDMRouterForConversationDelete(t)
	control := NewReactionControlAdapter(bob.chatlog, bob.wipeTombstones, bob.removals, nil, nil)
	control.deleteRouter.Store(receiver)
	old := chatlog.Entry{
		ID: "da000000-2222-4444-8888-cccccccccccc", Sender: a.String(), Recipient: b.String(),
		Body: "ciphertext", CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Flag: string(protocol.MessageFlagAnyDelete),
	}
	insertChatlogEntry(t, alice.chatlog, b, old)
	insertChatlogEntry(t, bob.chatlog, a, old)
	const newID = "db000000-2222-4444-8888-cccccccccccc"

	var answers []domain.ConversationDeleteAckPayload
	receiver.dispatchControlConversationDeleteAckFn = func(_ context.Context, to domain.PeerIdentity, ack domain.ConversationDeleteAckPayload) error {
		if to != a {
			t.Errorf("ACK addressed to %s, want %s", to, a)
		}
		answers = append(answers, ack)
		return nil
	}
	if err := sender.SendConversationDelete(ctx, b); err != nil {
		t.Fatal(err)
	}
	sender.processDeleteRetryDue(ctx, time.Now().UTC())
	intent, found := conversationIntentFor(t, alice, b)
	if !found || intent.Attempts != 1 {
		t.Fatalf("missing first attempt: %+v", intent)
	}
	payload, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{RequestID: intent.RequestID})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := control.ApplyDeleteCommand(ctx, a, domain.DMCommandConversationDelete, []byte(payload)); !ok || err != nil {
		t.Fatalf("datagram accepted=%t err=%v", ok, err)
	}
	if rows, err := bob.chatlog.Store().Read(ctx, "dm", a); err != nil || len(rows) != 0 {
		t.Fatalf("first wipe left %d rows: %v", len(rows), err)
	}
	want := domain.ConversationDeleteAckPayload{RequestID: intent.RequestID, Status: domain.ConversationDeleteStatusApplied}
	if len(answers) != 1 || answers[0] != want {
		t.Fatalf("first ACK: %+v, want %+v", answers, want)
	}

	// Lose the first ACK. A new message arrives before the scheduled
	// control DM retry. Both transports must share the same wipe record.
	seedConversation(t, bob, b, a, newID)
	sender.processDeleteRetryDue(ctx, intent.NextAttemptAt.Add(time.Second))
	sent.mu.Lock()
	calls := append([]domain.ConversationDeleteRequestID(nil), sent.calls...)
	sent.mu.Unlock()
	if len(calls) != 2 || calls[0] != intent.RequestID || calls[1] != intent.RequestID {
		t.Fatalf("dispatches %v, want the same request %s twice", calls, intent.RequestID)
	}
	receiver.handleInboundConversationDelete(a, payload)
	if rows, err := bob.chatlog.Store().Read(ctx, "dm", a); err != nil || len(rows) != 1 || rows[0].ID != newID {
		t.Fatalf("retry should preserve only the new message: rows=%+v err=%v", rows, err)
	}
	if len(answers) != 2 || answers[1] != want {
		t.Fatalf("retry ACK: %+v, want %+v", answers, want)
	}
	ack, err := domain.MarshalConversationDeleteAckPayload(answers[1])
	if err != nil {
		t.Fatal(err)
	}
	sender.handleInboundConversationDeleteAck(b, ack)
	if _, pending := conversationIntentFor(t, alice, b); pending {
		t.Fatal("retry ACK did not settle the original request")
	}
}
