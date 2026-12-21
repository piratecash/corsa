package node

import (
	"context"
	"testing"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/dmcontrol"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

type deleteCommandRecorder struct {
	recordingControlStore
	author domain.PeerIdentity
	calls  int
}

func (rec *deleteCommandRecorder) ApplyDeleteCommand(_ context.Context, author domain.PeerIdentity, _ domain.DMCommand, _ []byte) (bool, error) {
	rec.author = author
	rec.calls++
	return true, nil
}

func TestDeleteDatagramChecksAuthorAndLocalPolicy(t *testing.T) {
	svc := newDatagramLayerServiceOfType(t, domain.NodeTypeFull)
	recorder := &deleteCommandRecorder{}
	svc.RegisterConversationControlStore(recorder)
	handler := dmControlHandler{svc: svc}
	peer, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	other, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	body, err := domain.MarshalConversationDeletePayload(domain.ConversationDeletePayload{RequestID: "66c47f1a-6c8c-4959-b88e-be47bece1b1c"})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := dmcontrol.Encode(dmcontrol.Payload{Version: domain.DMControlSchemaVersion, Command: domain.DMControlCommand(domain.DMCommandConversationDelete), Conversation: domain.ConversationDirect, Data: []byte(body)})
	if err != nil {
		t.Fatal(err)
	}
	delivery, ciphertext := sealedControlDelivery(t, svc, peer, plain)
	swapped, _ := sealedControlDelivery(t, svc, other, plain)
	if result := handler.Handle(t.Context(), swapped, ciphertext); result.Outcome() != datagram.HandlerRejected {
		t.Fatalf("ciphertext accepted under a different signer: %v", result)
	}
	svc.cfg.DisableDirectMessages = true
	if result := handler.Handle(t.Context(), delivery, ciphertext); result.Outcome() != datagram.HandlerRejected {
		t.Fatalf("deletion accepted on a relay-only node: %v", result)
	}
	svc.cfg.DisableDirectMessages = false
	if result := handler.Handle(t.Context(), delivery, ciphertext); result.Outcome() != datagram.HandlerAccepted {
		t.Fatalf("valid command rejected: %v", result.Err())
	}
	if recorder.calls != 1 || recorder.author != domain.PeerIdentityFromWire(peer.Address) {
		t.Fatalf("calls=%d, author=%s", recorder.calls, recorder.author)
	}
}
