package service

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

func TestRecoveryDatagramDecryptFailedEndToEnd(t *testing.T) {
	ctx := t.Context()
	aa, bb := freeLoopbackAddress(t), freeLoopbackAddress(t)
	cfg := clientNodeConfig(t, aa, []string{bb})
	cfg.Type = domain.NodeTypeFull
	cfg.EnableDatagramV1 = true
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	alice, _ := launchClientNode(t, cfg, id, filepath.Join(t.TempDir(), "state.db"), nodeKeepsDeleteStore)
	ar, err := NewDMRouter(alice.DesktopClient, DMRouterOpts{EventBus: alice.bus})
	if err != nil {
		t.Fatal(err)
	}
	// Attach the real receiving adapter without starting the scheduler:
	// the durable resend intent must remain observable across both transports.
	alice.reactionControl.deleteRouter.Store(ar)
	bob, _ := deleteEndpoint(t, bb, aa)
	trustEachOther(t, alice, bob)
	a, b := alice.Address(), bob.Address()
	waitForSession(t, alice, b)
	waitForSession(t, bob, a)

	original := testUUID(0xd7)
	sealed := sealLayeredForServiceTest(t, alice.id, bob.id, throwawayBoxKey(t), original, "stale inner key")
	appendRowForTest(t, alice.chatLog, a, original, a.String(), b.String(), sealed)
	payload, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{
		MessageID: domain.MessageID(original), LayerOutcome: domain.LayerOpenOuterOpened,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, selection := range []domain.DType{"", domain.DTypeDMControl} {
		if selection != "" {
			if err := bob.localNode.SetDatagramPeers(selection, a); err != nil {
				t.Fatal(err)
			}
		}
		queued, err := bob.localNode.TryDecryptFailedDatagram(ctx, a, payload, identity.BoxPublicKeyBase64(alice.id.BoxPublicKey))
		if queued || err != nil {
			t.Fatalf("selection %q enabled recovery: queued=%t, err=%v", selection, queued, err)
		}
	}
	if err := bob.localNode.SetDatagramPeers(domain.DTypeDMRecovery, a); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.dm.sendControlMessage(ctx, a, domain.DMCommandDecryptFailed, payload, true); err != nil {
		t.Fatal(err)
	}
	replacement := func() string {
		intent, found, err := alice.chatLog.ResendIntentByPeer(ctx, b.String(), original)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			return ""
		}
		if intent.OriginalID != original {
			t.Fatalf("unexpected original %q", intent.OriginalID)
		}
		return intent.ReplacementID
	}
	waitUntil(t, "resend intent from encrypted dm_control", func() bool { return replacement() != "" })
	first := replacement()
	if len(alice.control) != 0 {
		t.Fatal("first attempt also sent a control DM")
	}

	// A later attempt goes over the ordinary control DM and must reuse
	// the same durable intent, even with recovery datagrams selected.
	if _, err := bob.dm.sendControlMessage(ctx, a, domain.DMCommandDecryptFailed, payload, false); err != nil {
		t.Fatal(err)
	}
	retry := awaitControlDM(t, alice)
	cmd, data, sender, ok := alice.DecryptIncomingControlMessage(retry)
	if !ok || cmd != domain.DMCommandDecryptFailed || sender != b || data != payload {
		t.Fatal("ordinary retry did not carry the same authenticated notice")
	}
	ar.onControlMessage(retry)
	if replacement() != first || historyRows(t, alice.DesktopClient, b) != 1 || historyRows(t, bob.DesktopClient, a) != 0 {
		t.Fatal("duplicate notice changed the replacement or conversation history")
	}
	summary, err := bob.localNode.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var stats struct {
		Selection map[string]struct {
			Queued int `json:"queued"`
		} `json:"transport_selection"`
	}
	if err := json.Unmarshal(summary, &stats); err != nil {
		t.Fatal(err)
	}
	if stats.Selection["dm_recovery"].Queued != 1 || stats.Selection["dm_control"].Queued != 0 {
		t.Fatalf("expected just one recovery datagram: %s", summary)
	}
}
