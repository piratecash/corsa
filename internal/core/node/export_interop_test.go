//go:build interop

package node

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// export_interop_test.go hands the release harness of this package to the
// interop tests of package node_test, which run this build's service layer
// over a node: the service imports the node, so those tests cannot live in
// package node.

// Keep real sessions and key-resolution datagrams. Only the message
// router is unavailable, so a successful send must use the fallback.
func DisableMessageMeshForInterop(s *Service) {
	s.router = d4NoMesh{}
	if s.cfg.ConnectOnly == "" {
		s.connManager.config.MaxSlotsFn = func() int { return 0 }
	}
}

func WaitForDHTLinkForInterop(t *testing.T, from, to *Service) {
	t.Helper()
	id := domain.PeerIdentityFromWire(to.Address())
	waitForConditionMsg(t, 10*time.Second, "missing DHT hop", func() bool {
		return from.d2Select(domain.PeerIdentity{}, id, domain.PeerIdentity{}, true).id == id
	})
}

// Require an actual single-use challenge at the destination, even if a
// future transport starts delivering messages outside the message router.
func RequireDHTDeliveryForInterop(t *testing.T, target *Service, want int) {
	t.Helper()
	d := &target.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.issued) != want {
		t.Fatalf("DHT challenges = %d, want %d", len(d.issued), want)
	}
}

// ReleaseForInterop is one binary of the last release before the layer,
// with the network fuse it runs under.
type ReleaseForInterop struct {
	fuse    networkFuse
	release releaseUnderTest
}

// LayeredDMReleasesForInterop is every binary of CORSA_INTEROP_BIN_V31; it
// skips without one.
func LayeredDMReleasesForInterop(t *testing.T) []ReleaseForInterop {
	t.Helper()
	fuse, releases := layeredDMReleases(t)
	out := make([]ReleaseForInterop, 0, len(releases))
	for _, release := range releases {
		out = append(out, ReleaseForInterop{fuse: fuse, release: release})
	}
	return out
}

// LayerStepThreeBuildsForInterop is every binary of
// CORSA_INTEROP_BIN_LAYER_STEP3, the build that publishes layer_keys and
// sends classic; it skips without one.
func LayerStepThreeBuildsForInterop(t *testing.T) []ReleaseForInterop {
	t.Helper()
	fuse, builds := layerStepThreeBuilds(t)
	out := make([]ReleaseForInterop, 0, len(builds))
	for _, build := range builds {
		out = append(out, ReleaseForInterop{fuse: fuse, release: build})
	}
	return out
}

// Version is the release version of the binary.
func (r ReleaseForInterop) Version() string { return r.release.release }

// Start runs the release with peer as its bootstrap peer.
func (r ReleaseForInterop) Start(t *testing.T, peer string) *ReleasedNodeForInterop {
	t.Helper()
	return &ReleasedNodeForInterop{node: startReleasedNode(t, r.fuse, r.release, peer)}
}

// Prepare gives a node its identity, data directory and ports without
// starting it, so a peer can be configured towards it before it runs.
func (r ReleaseForInterop) Prepare(t *testing.T) *ReleasedNodeForInterop {
	t.Helper()
	return &ReleasedNodeForInterop{node: prepareReleasedNode(t)}
}

// ReleasedNodeForInterop is a node run by a released binary.
type ReleasedNodeForInterop struct {
	node *releasedNode
}

// Run starts the node as binary r with peer as its bootstrap peer. A node
// already running is stopped first, and the logs of that run are scanned
// and kept before the next run writes over them: the same identity, data
// directory and ports then run under r — an upgrade or a rollback of one
// installation.
func (n *ReleasedNodeForInterop) Run(t *testing.T, r ReleaseForInterop, peer string) {
	t.Helper()
	n.Stop(t)
	n.node.start(t, r.fuse, r.release, peer)
}

// Stop ends the node's current run, when it has one, and scans and keeps
// the logs of that run before a later run writes over them. The identity,
// data directory and ports stay for the next Run.
func (n *ReleasedNodeForInterop) Stop(t *testing.T) {
	t.Helper()
	if n.node.process == nil {
		return
	}
	if !n.node.process.stop(t) {
		t.Fatal("the run of the node did not stop")
	}
	n.node.requireOnlyLoopbackInLogs(t)
	n.node.keepLogs(t, n.node.runs)
	n.node.process = nil
}

// SubmitOwnMessage hands the node a send_message frame of its own over
// its RPC — what an application on top of it does after sealing — and
// fails unless the node accepts it.
func (n *ReleasedNodeForInterop) SubmitOwnMessage(t *testing.T, frame protocol.Frame) {
	t.Helper()
	raw, err := n.node.rpc("sendMessage", map[string]any{
		"topic": frame.Topic, "id": frame.ID, "address": frame.Address, "recipient": frame.Recipient,
		"flag": frame.Flag, "created_at": frame.CreatedAt, "body": frame.Body,
	})
	var reply protocol.Frame
	if err != nil || json.Unmarshal(raw, &reply) != nil || reply.Type != "message_stored" {
		t.Fatalf("the node did not take its own message: %s (%v)", raw, err)
	}
}

// Logged reports whether a line of the node's output carries event.
func (n *ReleasedNodeForInterop) Logged(t *testing.T, event string) bool {
	t.Helper()
	return releasedNodeLogged(t, n.node, event, "")
}

// Listen is the address the release listens on.
func (n *ReleasedNodeForInterop) Listen() string { return string(n.node.listen) }

// Identity is the test identity the release runs with.
func (n *ReleasedNodeForInterop) Identity() *identity.Identity { return n.node.keys }

// StoredBody is the envelope the release stores for ref, read over its RPC;
// false while it stores none.
func (n *ReleasedNodeForInterop) StoredBody(t *testing.T, ref domain.MessageRef) (string, bool) {
	t.Helper()
	raw, err := n.node.rpc("fetchMessages", map[string]any{"topic": ref.Topic})
	var reply protocol.Frame
	if err != nil || json.Unmarshal(raw, &reply) != nil {
		return "", false
	}
	for _, message := range reply.Messages {
		if message.ID == ref.ID && message.Sender == ref.Sender && message.Recipient == ref.Recipient {
			return message.Body, true
		}
	}
	return "", false
}

// FreeAddressForInterop reserves a loopback address.
func FreeAddressForInterop(t *testing.T) string {
	t.Helper()
	return freeAddress(t)
}

// RestartableNodeConfigForInterop is a full node's config on listen whose
// files all live in dir.
func RestartableNodeConfigForInterop(dir, listen string) config.Node {
	return restartableNodeConfigOn(dir, listen)
}

// WaitForSignedReceiptForInterop waits for to's signed receipt of status for
// ref at from, and checks its signature.
func WaitForSignedReceiptForInterop(t *testing.T, from, to *Service, ref domain.MessageRef, status string) {
	t.Helper()
	waitForSignedReceipt(t, from, to, ref, status)
}

// DatagramReachableForInterop reports whether from can send dtype to dst now.
func DatagramReachableForInterop(t *testing.T, from *Service, dst domain.PeerIdentity, dtype domain.DType) bool {
	t.Helper()
	return datagramReachableNow(t, from, dst, dtype)
}

// WaitForConditionForInterop polls done until it holds or budget ends.
func WaitForConditionForInterop(t *testing.T, budget time.Duration, what string, done func() bool) {
	t.Helper()
	waitForConditionMsg(t, budget, what, done)
}
