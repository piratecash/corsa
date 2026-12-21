package service

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Refuse to persist the first authenticated receipt. This leaves the same
// sender and its SQLite outbox live through the loss of the old connection.
type mobileReceiptStore struct {
	*MessageStoreAdapter
	dropped atomic.Bool
}

func (s *mobileReceiptStore) UpdateDeliveryStatus(ctx context.Context, r protocol.DeliveryReceipt) bool {
	if r.Status == protocol.ReceiptStatusDelivered && !s.dropped.Swap(true) {
		return false
	}
	return s.MessageStoreAdapter.UpdateDeliveryStatus(ctx, r)
}

// Android runs the Desktop client in light mode. Simulate the app's reader
// focus events and a complete change of upstream on real loopback sockets.
// This exercises the live retry timer without restarting either client.
func TestDMDatagramMobileHandover(t *testing.T) {
	if testing.Short() {
		t.Skip("uses the normal DM retry timer")
	}
	t.Parallel()
	ctx := t.Context()
	old, stopOld := newDMHistoryProfile(t, freeLoopbackAddress(t)).start(t, nil)
	startLight := func(before func(*DesktopClient)) *runningClient {
		p := newDMHistoryProfile(t, freeLoopbackAddress(t), old.address)
		p.cfg.Type = domain.NodeTypeClient
		p.cfg.ListenerSet, p.cfg.ListenerEnabled, p.cfg.AdvertisePort = false, false, nil
		p.cfg.HoldDMUntilReachable = true
		p.cfg.ConnectOnly = old.address
		c, _ := p.start(t, before)
		return c
	}
	store := new(mobileReceiptStore)
	alice := startLight(func(c *DesktopClient) {
		store.MessageStoreAdapter = c.store
		c.localNode.RegisterMessageStore(store)
	})
	bob := startLight(nil)
	for _, c := range []*runningClient{alice, bob} {
		waitForSession(t, old, c.Address())
		waitForSession(t, c, old.Address())
	}
	trustEachOther(t, alice, bob)
	for _, tc := range []struct {
		from, to *runningClient
		kind     domain.DType
	}{
		{alice, bob, domain.DTypeDM}, {bob, alice, domain.DTypeDeliveryReceipt},
	} {
		s := tc.from.localNode
		waitUntilWithin(t, 22*time.Second, "live route for "+tc.kind.String(), func() bool {
			raw, err := s.DatagramReachable(ctx, tc.to.Address(), tc.kind)
			var result struct{ Reachable bool }
			return err == nil && json.Unmarshal(raw, &result) == nil && result.Reachable
		})
		if _, err := s.EnsureLayerKey(ctx, domain.LayerKeyRequest{Network: s.LayerNetwork(), Peer: tc.to.Address(), Kind: domain.LayerKindMLKEM768}); err != nil {
			t.Fatal(err)
		}
		if err := s.SetDatagramPeers(tc.kind, tc.to.Address()); err != nil {
			t.Fatal(err)
		}
	}

	reader := newRouterForTest(t, bob.DesktopClient, DMRouterOpts{EventBus: bob.bus})
	reader.SetStartupAutoSelect(false)
	reader.Start()
	t.Cleanup(func() {
		if !reader.ShutdownDrain(5 * time.Second) {
			t.Error("reader failed to stop")
		}
	})
	select {
	case <-reader.startupDone:
	case <-time.After(5 * time.Second):
		t.Fatal("reader startup")
	}
	reader.SelectPeer(alice.Address())
	waitUntilWithin(t, 5*time.Second, "open conversation", func() bool { return reader.Snapshot().CacheReady })
	reader.SetReaderBackground(true)

	sent, err := alice.SendDirectMessage(ctx, bob.Address(), domain.OutgoingDM{Body: "one unread across networks", FromComposer: true})
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: alice.id.Address, Recipient: bob.id.Address}
	waitUntilWithin(t, 15*time.Second, "lost receipt and unread in background", func() bool {
		stats := dmDatagramStats(t, bob)
		return store.dropped.Load() && reader.Snapshot().TotalUnread == 1 && stats.accepted() == 1 &&
			stats.Senders.BySender[datagram.LocalSenderDeliveryReceipt.String()].Queued == 1
	})
	stopOld()
	waitUntilWithin(t, 5*time.Second, "loss of both outbound sessions", func() bool {
		return alice.localNode.DHTStats().XORNeighbors == 0 && bob.localNode.DHTStats().XORNeighbors == 0
	})
	// Remain offline through the initial, jittered presence probes before
	// bringing up the new relay. They share its two starts with DM retries.
	time.Sleep(16 * time.Second)
	if pending, err := alice.store.UndeliveredOutgoing(); err != nil || len(pending) != 1 || string(pending[0].Envelope.ID) != sent.ID || !pending[0].Emitted {
		t.Fatalf("pending DM lost during disconnection: %d %v", len(pending), err)
	}
	next := startDMHistoryClient(t, freeLoopbackAddress(t))
	for _, c := range []*runningClient{alice, bob} {
		if reply := c.localNode.ConnectOnly(ctx, next.address); reply.Type == "error" {
			t.Fatal(reply.Error)
		}
		waitForSession(t, c, next.Address())
		waitForSession(t, next, c.Address())
	}
	waitUntilWithin(t, 55*time.Second, "D4 retry settles the original DM", func() bool {
		return alice.localNode.DHTStats().DeliveredUnknown == 1
	})
	if pending, err := alice.store.UndeliveredOutgoing(); err != nil || len(pending) != 0 {
		t.Fatalf("pending DM after D4: %d %v", len(pending), err)
	}
	if got := dmDatagramStats(t, alice).Senders.BySender[datagram.LocalSenderDM.String()].Attempts; got != 1 {
		t.Fatalf("DM datagram attempts = %d", got)
	}
	position := ReaderPosition{NewestSeen: domain.MessageID(sent.ID), AtEnd: true}
	reader.ReportReaderPosition(alice.Address(), position)
	if snap := reader.Snapshot(); snap.TotalUnread != 1 || len(snap.ActiveMessages) != 1 || snap.ActiveMessages[0].ID != sent.ID {
		t.Fatalf("messages = %d unread = %d", len(snap.ActiveMessages), snap.TotalUnread)
	}
	row, ok, err := alice.chatLog.EntryByRef(ctx, ref)
	if err != nil || !ok || row.DeliveryStatus != chatlog.StatusDelivered {
		t.Fatalf("background status %s: %v", row.DeliveryStatus, err)
	}
	reader.SetReaderBackground(false)
	reader.ReportReaderPosition(alice.Address(), position)
	waitUntilWithin(t, 15*time.Second, "seen after foreground display", func() bool {
		row, ok, err := alice.chatLog.EntryByRef(ctx, ref)
		pending, pendingErr := bob.store.UnconfirmedSeen()
		return err == nil && ok && row.DeliveryStatus == chatlog.StatusSeen && reader.Snapshot().TotalUnread == 0 &&
			pendingErr == nil && len(pending) == 0
	})
}
