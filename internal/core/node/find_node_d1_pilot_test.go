package node

import (
	"context"
	"crypto/rand"
	"flag"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// These flags belong to the test binary only. A pilot supplies the approved
// relay endpoint and identities independently of the peer's handshake.
var (
	d1PilotRelay    = flag.String("d1.relay", "", "pilot relay IP:port")
	d1PilotRelayID  = flag.String("d1.relay-id", "", "expected pilot relay identity")
	d1PilotTargetID = flag.String("d1.target-id", "", "expected pilot target identity")
)

func TestD1PilotSignedLookup(t *testing.T) {
	// A shell can pass three empty flag values when its variables are unset.
	// Only the absence of all pilot flags selects the built-in loopback peers.
	var explicitPilot bool
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "d1.relay", "d1.relay-id", "d1.target-id":
			explicitPilot = true
		}
	})
	if !explicitPilot {
		t.Log("using built-in loopback relay and target")
		address, relay, target := startD1PilotPeers(t)
		binary, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestD1PilotSignedLookup$", "-test.v",
			"-d1.relay="+address, "-d1.relay-id="+relay.String(), "-d1.target-id="+target.String())
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("pilot client: %v\n%s", err, output)
		}
		t.Logf("%s", output)
		return
	}
	endpoint, err := netip.ParseAddrPort(*d1PilotRelay)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().IsUnspecified() || endpoint.Addr().IsMulticast() {
		t.Fatal("pilot requires -d1.relay with a unicast IP and port")
	}
	relay, err := domain.ParsePeerIdentity(*d1PilotRelayID)
	if err != nil || relay.IsZero() {
		t.Fatal("pilot requires -d1.relay-id")
	}
	target, err := domain.ParsePeerIdentity(*d1PilotTargetID)
	if err != nil || target.IsZero() || relay == target {
		t.Fatal("pilot requires -d1.target-id distinct from the relay")
	}

	id, wire := dialPinnedD1PilotWire(t, net.Dialer{}, endpoint.String(), relay, true, true)
	client := startOwnedBareV2PilotClient(t, id, wire)
	request := protocol.FindNodeRequest{Mainnet: true, ID: 1, Target: target}
	rand.Read(request.Challenge[:])
	raw, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	select {
	case answer := <-client.answers:
		if err := protocol.VerifyFindNodeAnswer(answer, request, domain.NetworkID(networkName)); err != nil {
			t.Fatal("target signature verification failed", err)
		}
		t.Logf("verified FIND_NODE answer from %s via authenticated relay %s", target, relay)
	case err := <-client.errors:
		t.Fatal(err)
	case <-time.After(12 * time.Second):
		t.Fatal("timed out waiting for the target's signed answer")
	}
}

func startD1PilotPeers(t *testing.T) (string, domain.PeerIdentity, domain.PeerIdentity) {
	t.Helper()
	start := func(upstream string) (*Service, string) {
		cfg, id := readyTestInputs(t)
		cfg.ListenAddress = freeAddress(t)
		cfg = deriveTestAdvertisePort(cfg)
		cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
		if upstream != "" {
			cfg.ConnectOnly = upstream
			cfg.BootstrapPeers = []string{upstream}
		}
		s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, nil)
		if err != nil {
			t.Fatal(err)
		}
		if upstream == "" {
			s.connManager.config.MaxSlotsFn = func() int { return 0 }
		}
		ctx, cancel := context.WithCancel(t.Context())
		_, stop := startTestService(t, ctx, cancel, s)
		t.Cleanup(stop)
		return s, cfg.ListenAddress
	}
	target, upstream := start("")
	relay, address := start(upstream)
	waitFor(t, 10*time.Second, "D1 relay and target to authenticate", func() bool {
		return len(f1Members(t, relay).sessions) == 1 && len(f1Members(t, target).sessions) == 1
	})
	return address, domain.PeerIdentityFromWire(relay.identity.Address), domain.PeerIdentityFromWire(target.identity.Address)
}
