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

// Version is the release version of the binary.
func (r ReleaseForInterop) Version() string { return r.release.release }

// Start runs the release with peer as its bootstrap peer.
func (r ReleaseForInterop) Start(t *testing.T, peer string) *ReleasedNodeForInterop {
	t.Helper()
	return &ReleasedNodeForInterop{node: startReleasedNode(t, r.fuse, r.release, peer)}
}

// ReleasedNodeForInterop is a running release.
type ReleasedNodeForInterop struct {
	node *releasedNode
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
