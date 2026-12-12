package node

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
)

// TestNodeSpeaksTheConfiguredNetwork: the node binds every signature, layer
// context and identity record to networkName, while the desktop reads the
// network from its configuration (the dm-v2 reader among them). They must
// agree, or a change to one of them makes this node refuse its own
// client's messages. The SDK's default is checked in package sdk, which
// imports this one.
func TestNodeSpeaksTheConfiguredNetwork(t *testing.T) {
	t.Parallel()
	if got := config.Default().App.Network; got != networkName {
		t.Fatalf("config App.Network %q, node network %q", got, networkName)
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
