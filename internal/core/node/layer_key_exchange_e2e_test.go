package node

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// layer_key_exchange_e2e_test.go runs key_material between real nodes over
// TCP: the request leaves through SendLocal, crosses the wire, is answered
// by the destination's handler through the pipeline's answer path, and the
// response comes back through the reverse state to the asking node's
// authorizer and handler — the self-paired type end to end.

// newDatagramLayerServiceWithConfig builds a plane-enabled node through
// NewService after letting the test adjust its configuration.
func newDatagramLayerServiceWithConfig(t *testing.T, adjust func(*config.Node)) *Service {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	dir := t.TempDir()
	cfg := config.Node{
		ListenAddress:     "127.0.0.1:64650",
		TrustStorePath:    filepath.Join(dir, "trust.json"),
		PeersStatePath:    filepath.Join(dir, "peers.json"),
		ChatLogDir:        dir,
		Type:              config.NodeTypeFull,
		AllowPrivatePeers: true,
		EnableDatagramV1:  true,
	}
	adjust(&cfg)
	svc := NewService(cfg, id, nil)
	t.Cleanup(svc.WaitBackground)
	requireDatagramPlane(t, svc)
	return svc
}

// keyMaterialPlaneConstructor builds the production plane with the given
// layer-key timers, so a test sets them before the plane is published
// instead of writing into a component other goroutines already reach.
type keyMaterialPlaneConstructor struct {
	timers layerKeyTimers
}

func (c keyMaterialPlaneConstructor) Build(s *Service, metrics *datagram.Metrics) (*datagramLayer, error) {
	return newDatagramLayerWith(s, metrics, datagramPlaneOpts{layerKeyTimers: c.timers})
}

// startKeyMaterialNode starts a full node with the production registry.
// The plane flag is the caller's, so a node without the plane is the same
// fixture with one bit changed; timers are where its fetches wait.
func startKeyMaterialNode(t *testing.T, listen string, datagrams bool, timers layerKeyTimers, bootstrap ...string) (*Service, func()) {
	t.Helper()
	cfg := deriveTestAdvertisePort(configtest.WithTempDataDirs(t, config.Node{
		ListenAddress:     listen,
		BootstrapPeers:    bootstrap,
		Type:              config.NodeTypeFull,
		EnableDatagramV1:  datagrams,
		AllowPrivatePeers: true,
	}))
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate test identity: %v", err)
	}
	svc := newServiceWithDatagramConstructor(cfg, id, nil, nil, keyMaterialPlaneConstructor{timers: timers})
	svc.disableRateLimiting = true
	svc.markPeerStateIntervalTest = -1
	ctx, cancel := context.WithCancel(context.Background())
	return startTestService(t, ctx, cancel, svc)
}

// TestLayerKeyExchangeBetweenTwoNodes: A asks B for the key B's record
// would announce, and gets exactly B's derived key.
func TestLayerKeyExchangeBetweenTwoNodes(t *testing.T) {
	t.Parallel()
	addrA, addrB := freeAddress(t), freeAddress(t)
	nodeB, stopB := startKeyMaterialNode(t, addrB, true, runtimeLayerKeyTimers{})
	defer stopB()
	nodeA, stopA := startKeyMaterialNode(t, addrA, true, fastLayerKeyTimers{}, normalizeAddress(addrB))
	defer stopA()

	target := domain.PeerIdentityFromWire(nodeB.Address())
	waitForConditionMsg(t, 15*time.Second, "B never became reachable for key_material", func() bool {
		return datagramReachableNow(t, nodeA, target, domain.DTypeKeyMaterial)
	})

	want := layerKeyOf(t, nodeB.identity)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	got, err := nodeA.RequestLayerKey(ctx, target, announcementOf(want))
	if err != nil {
		t.Fatalf("RequestLayerKey: %v", err)
	}
	if got.KID != want.KID || !bytes.Equal(got.EK, want.EK) || got.Kind != want.Kind || got.Gen != want.Gen {
		t.Fatal("A received a key other than B's own")
	}
	if queued := nodeA.datagramMetrics.LocalSendersSnapshot().BySender["key_material"].Queued; queued == 0 {
		t.Fatal("the request was not attributed to the key_material sender")
	}
	requireNoLayerKeyCalls(t, nodeA.datagramLayer().layerKeys)

	// A second contact asking with a kid B does not hold gets no key: B's
	// answer is its own key, and A refuses it before the claim.
	wrong := announcementOf(layerKeyOf(t, mustGenerateIdentity(t)))
	if _, err := nodeA.RequestLayerKey(ctx, target, wrong); !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("RequestLayerKey with a foreign kid = %v, want ErrLayerKeyNotReceived", err)
	}
}

// fastLayerKeyTimers shortens every wait so a budget that runs out does not
// cost the test its real nine seconds; the answers still travel over TCP,
// and a valid one lands well inside the shortened wait.
type fastLayerKeyTimers struct{}

func (fastLayerKeyTimers) After(time.Duration) <-chan time.Time {
	return time.After(500 * time.Millisecond)
}

// TestLayerKeyNotRequestedFromANodeWithoutThePlane: B runs with the datagram
// plane off, so it declares no dtype and A has no route that would carry
// key_material to it — nothing is sent, and the budget ends with the
// sentinel instead of a key.
func TestLayerKeyNotRequestedFromANodeWithoutThePlane(t *testing.T) {
	t.Parallel()
	addrA, addrB := freeAddress(t), freeAddress(t)
	nodeB, stopB := startKeyMaterialNode(t, addrB, false, runtimeLayerKeyTimers{})
	defer stopB()
	nodeA, stopA := startKeyMaterialNode(t, addrA, true, fastLayerKeyTimers{}, normalizeAddress(addrB))
	defer stopA()
	target := domain.PeerIdentityFromWire(nodeB.Address())
	waitForConditionMsg(t, 15*time.Second, "A never connected to B", func() bool {
		return nodeA.SessionKindStats().OutboundV2 > 0
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := nodeA.RequestLayerKey(ctx, target, announcementOf(layerKeyOf(t, nodeB.identity)))
	if !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("RequestLayerKey = %v, want ErrLayerKeyNotReceived", err)
	}
	if queued := nodeA.datagramMetrics.LocalSendersSnapshot().BySender["key_material"].Queued; queued != 0 {
		t.Fatalf("%d key_material requests were queued towards a node without the plane", queued)
	}
}
