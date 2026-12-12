package sdk

import (
	"context"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// TestRuntimeSendsThroughTheProtectionGate: the runtime's client is built
// over the runtime's own node and state database, so its sends pass the
// protection gate. A note to oneself is sealed under both layers, under the
// runtime's own published key — a client without the gate would refuse
// the send instead.
func TestRuntimeSendsThroughTheProtectionGate(t *testing.T) {
	t.Parallel()
	runtime, err := New(testRuntimeConfig(t))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		if err := runtime.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	self := runtime.client.Address()
	sent, err := runtime.SendDirectMessage(context.Background(), self.String(), "note to self")
	if err != nil {
		t.Fatalf("SendDirectMessage: %v", err)
	}
	history, err := runtime.client.FetchConversation(context.Background(), self)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 1 || history[0].ID != sent.ID {
		t.Fatalf("history = %+v; want the sent note", history)
	}
	if profile, layered := history[0].Protection.LayerProfile(); !layered || profile != domain.LayerProfile1 {
		t.Fatalf("protection = %s, want both layers of profile 1", history[0].Protection)
	}
}
