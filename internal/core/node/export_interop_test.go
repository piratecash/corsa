//go:build interop

package node

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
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
