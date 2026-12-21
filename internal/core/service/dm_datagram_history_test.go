package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
)

// Use the desktop constructor so the real adapter converts incoming messages
// and settled outbox rows to the owner's encrypted local history.
func startDMHistoryClient(t *testing.T, address string, peers ...string) *runningClient {
	t.Helper()
	client, _ := newDMHistoryProfile(t, address, peers...).start(t, nil)
	return client
}

type dmHistoryProfile struct {
	cfg  config.Node
	id   *identity.Identity
	path string
}

func newDMHistoryProfile(t *testing.T, address string, peers ...string) dmHistoryProfile {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	cfg := clientNodeConfig(t, address, peers)
	cfg.Type, cfg.EnableDatagramV1 = domain.NodeTypeFull, true
	cfg.ListenerSet, cfg.ListenerEnabled = true, true
	port := domain.PeerPort(netip.MustParseAddrPort(address).Port())
	cfg.AdvertisePort = &port
	return dmHistoryProfile{cfg, id, filepath.Join(t.TempDir(), "state.db")}
}

func (p dmHistoryProfile) start(t *testing.T, beforeRun func(*DesktopClient)) (*runningClient, func()) {
	t.Helper()
	cfg, id := p.cfg, p.id
	db := newTestStateDBAt(t, domain.PeerIdentityFromWire(id.Address), p.path)
	bus := ebus.New()
	svc, err := node.NewDHTService(cfg, id, bus)
	if err != nil {
		t.Fatal(err)
	}
	client := NewDesktopClient(config.App{Network: config.DefaultNetwork}, cfg, id, svc, db)
	if beforeRun != nil {
		beforeRun(client)
	}
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- svc.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		bus.Shutdown()
		svc.WaitBackground()
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return &runningClient{DesktopClient: client, address: cfg.ListenAddress, bus: bus}, stop
}

func TestDMDatagramDesktopHistory(t *testing.T) {
	ctx := t.Context()
	alice := startDMHistoryClient(t, freeLoopbackAddress(t))
	bob := startDMHistoryClient(t, freeLoopbackAddress(t), alice.address)
	trustEachOther(t, alice, bob)
	a, b := alice.Address(), bob.Address()
	waitForSession(t, alice, b)
	waitForSession(t, bob, a)
	if err := alice.localNode.SetDatagramPeers(domain.DTypeDM, b); err != nil {
		t.Fatal(err)
	}
	const text = "delivered through a DM datagram"
	sent, err := alice.SendDirectMessage(ctx, b, domain.OutgoingDM{Body: text, FromComposer: true})
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: a.String(), Recipient: b.String()}
	for _, pair := range [][2]*runningClient{{alice, bob}, {bob, alice}} {
		client, peer := pair[0], pair[1].Address()
		waitUntilWithin(t, 20*time.Second, "delivered DM in local history", func() bool {
			row, ok, err := client.chatLog.EntryByRef(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			return ok && row.DeliveryStatus == chatlog.StatusDelivered && directmsg.IsLocalHistory(row.Body)
		})
		history, err := client.FetchConversation(ctx, peer)
		if err != nil || len(history) != 1 || history[0].ID != sent.ID || history[0].Body != text {
			t.Fatalf("expected one readable DM for %s: %v", peer, err)
		}
		requireLayered(t, history[0].Protection)
	}

	// A conventional fallback could also have produced two readable copies.
	waitUntilWithin(t, 5*time.Second, "one accepted DM datagram", func() bool {
		return dmDatagramStats(t, bob).accepted() == 1
	})
}

type dmHistoryStats struct {
	Handlers datagram.HandlerStatsSnapshot `json:"handlers"`
	Senders  datagram.LocalSendersSnapshot `json:"local_senders"`
}

func (s dmHistoryStats) accepted() uint64 {
	return s.Handlers.ByDType[domain.DTypeDM.String()][domain.DatagramModeRouted.String()].Accepted
}

func dmDatagramStats(t *testing.T, client *runningClient) dmHistoryStats {
	t.Helper()
	raw, err := client.localNode.FetchDatagramSummary()
	if err != nil {
		t.Fatal(err)
	}
	var summary dmHistoryStats
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatal(err)
	}
	return summary
}
