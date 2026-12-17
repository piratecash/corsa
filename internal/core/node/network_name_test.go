package node

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestLocalNetworkNameByClientVersion(t *testing.T) {
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	svc := &Service{identity: id}
	for _, tc := range []struct {
		command, reply string
		version        int
		network        string
	}{
		{"ping", "pong", 0, config.DefaultNetwork},
		{"hello", "error", 31, ""},
		{"ping", "pong", 32, config.DefaultNetwork},
		{"hello", "welcome", 32, config.DefaultNetwork},
	} {
		got := svc.HandleLocalFrame(protocol.Frame{Type: tc.command, Version: tc.version})
		if tc.reply == "error" && (got.Code != protocol.ErrCodeIncompatibleProtocol || got.MinimumProtocolVersion != 32) {
			t.Fatalf("protocol 31 was not refused at floor 32: %+v", got)
		}
		if got.Type != tc.reply || got.Network != tc.network {
			t.Fatalf("%s v%d returned %s for %q", tc.command, tc.version, got.Type, got.Network)
		}
	}
}

// TestNodeEnvelopeReaderReadsLayers: newNodeEnvelopeReader fails only on a
// network constant the layer context cannot carry. This proves the
// constant this build ships is not one, so the failure branch is
// unreachable for it.
func TestNodeEnvelopeReaderReadsLayers(t *testing.T) {
	t.Parallel()
	if !newNodeEnvelopeReader().ReadsLayers() {
		t.Fatal("the node's envelope reader does not read layered envelopes")
	}
}
