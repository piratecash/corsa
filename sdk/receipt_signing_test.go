package sdk

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service"
)

func TestSDKDirectMessageRequiresSignedReceiptsBeforeAndAfterConnecting(t *testing.T) {
	t.Setenv("CORSA_CONNECT_ONLY", "")
	ctx := t.Context()
	readerCfg := ownDMRuntimeConfig(t, []string{})
	authorCfg := ownDMRuntimeConfig(t, []string{readerCfg.Node.ListenAddress})
	ownDMRuntimeAssertLoopbackConfig(t, readerCfg, nil)
	ownDMRuntimeAssertLoopbackConfig(t, authorCfg, []string{readerCfg.Node.ListenAddress})
	readerCfg.Node.EnableDatagramV1 = false
	authorCfg.Node.EnableDatagramV1 = false
	reader, author := newReceiptSigningRuntime(t, readerCfg), newReceiptSigningRuntime(t, authorCfg)
	ownDMRuntimeContact(t, author, reader)
	// Neither runtime has the datagram plane, so the reader's layer can
	// never be resolved: the author says so for this contact explicitly.
	if err := author.MarkContactClassicUntilKeys(ctx, domain.PeerIdentityFromWire(reader.Address())); err != nil {
		t.Fatal(err)
	}
	refFor := func(id string) domain.MessageRef {
		return domain.MessageRef{Topic: "dm", ID: id, Sender: author.Address(), Recipient: reader.Address()}
	}
	send := func(body string) domain.MessageRef {
		t.Helper()
		msg, err := author.SendDirectMessage(ctx, reader.Address(), body)
		if err != nil || msg == nil {
			t.Fatalf("send direct message: %v", err)
		}
		return refFor(msg.ID)
	}
	authorStore := author.client.ChatlogGateway().Store()
	readerStore := reader.client.ChatlogGateway().Store()
	const before, after = "sealed before either endpoint starts", "sealed after both endpoints connect"
	queued := send(before)
	row, found, err := authorStore.EntryByRef(ctx, queued)
	if err != nil || !found {
		t.Fatalf("queued message must be stored, found=%v err=%v", found, err)
	}
	if policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(row.Metadata); err != nil || policy != domain.ReceiptSignatureNegotiated {
		t.Fatalf("queued message must require signed receipts, found=%v err=%v", found, err)
	}
	for _, runtime := range []*Runtime{reader, author} {
		if err := runtime.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	ownDMRuntimeWait(t, "SDK peers did not establish their TLS session", func() bool {
		return author.nodeService.SessionKindStats().OutboundV2 > 0 && reader.nodeService.SessionKindStats().InboundV2 > 0
	})
	connected := send(after)
	_, readerRecord := reader.nodeService.SelfIdentityRecord()
	for _, ref := range []domain.MessageRef{queued, connected} {
		waitForSDKSignedReceipt(t, author, ref, string(readerRecord.PubKey), protocol.ReceiptStatusDelivered)
		for _, store := range []*chatlog.Store{authorStore, readerStore} {
			ownDMRuntimeWait(t, "SDK did not persist the protected delivery", func() bool {
				row, found, err := store.EntryByRef(ctx, ref)
				if err != nil {
					t.Fatal(err)
				}
				delivered := row.DeliveryStatus == chatlog.StatusDelivered || row.DeliveryStatus == chatlog.StatusSeen
				policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(row.Metadata)
				return found && delivered && err == nil && policy == domain.ReceiptSignatureNegotiated && directmsg.IsLocalHistory(row.Body)
			})
		}
	}

	// Reopen both profiles offline, with no pending events or wire history.
	for _, runtime := range []*Runtime{author, reader} {
		if err := runtime.Close(); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]string{queued.ID: before, connected.ID: after}
	for _, cfg := range []Config{authorCfg, readerCfg} {
		reopened := newReceiptSigningRuntime(t, cfg)
		peer := queued.Sender
		if reopened.Address() == peer {
			peer = queued.Recipient
		}
		messages, err := reopened.client.FetchConversation(ctx, domain.PeerIdentityFromWire(peer))
		if err != nil || len(messages) != 2 || messages[0].ID == messages[1].ID {
			t.Fatalf("reopened history: %d messages, %v", len(messages), err)
		}
		for _, msg := range messages {
			if text, ok := want[msg.ID]; !ok || msg.Body != text || !msg.Protection.IsClassic() {
				t.Fatal("local history lost a message or its original protection")
			}
		}
	}
}

func TestSDKFirstDirectMessageUsesSignedReceiptsThroughRelayWithoutDatagrams(t *testing.T) {
	t.Setenv("CORSA_CONNECT_ONLY", "")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	relayCfg := ownDMRuntimeConfig(t, []string{})
	relayAddress := relayCfg.Node.ListenAddress
	seeds := []string{relayAddress}
	authorCfg, readerCfg := ownDMRuntimeConfig(t, seeds), ownDMRuntimeConfig(t, seeds)
	if authorCfg.Node.ListenAddress == readerCfg.Node.ListenAddress ||
		authorCfg.Node.ListenAddress == relayAddress || readerCfg.Node.ListenAddress == relayAddress {
		t.Fatal("the fixture needs three distinct loopback addresses")
	}
	listen := false
	for _, cfg := range []*Config{&authorCfg, &readerCfg} {
		cfg.Node.Type = NodeTypeClient
		cfg.Node.ListenerEnabled = &listen
	}
	ownDMRuntimeAssertLoopbackConfig(t, relayCfg, nil)
	ownDMRuntimeAssertLoopbackConfig(t, authorCfg, seeds)
	ownDMRuntimeAssertLoopbackConfig(t, readerCfg, seeds)
	for _, cfg := range []*Config{&relayCfg, &authorCfg, &readerCfg} {
		cfg.Node.EnableDatagramV1 = false
	}
	relay := newReceiptSigningRuntime(t, relayCfg)
	author := newReceiptSigningRuntime(t, authorCfg)
	reader := newReceiptSigningRuntime(t, readerCfg)
	// The saved contact supplies ordinary encryption keys, and the clients
	// have never connected.
	ownDMRuntimeContact(t, author, reader)
	// Without the datagram plane the reader's layer cannot be resolved; the
	// author marks the contact classic until it has keys.
	if err := author.MarkContactClassicUntilKeys(ctx, domain.PeerIdentityFromWire(reader.Address())); err != nil {
		t.Fatal(err)
	}
	received := reader.SubscribeDirectMessages(ctx)
	for _, runtime := range []*Runtime{relay, reader, author} {
		if err := runtime.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if runtime != relay {
			result := runtime.nodeService.ConnectOnly(ctx, relayAddress)
			if result.Type != "ok" || len(result.Peers) != 1 || result.Peers[0] != relayAddress {
				t.Fatalf("pin SDK client to relay: %s %s", result.Type, result.Status)
			}
		}
	}
	authorID := domain.PeerIdentityFromWire(author.Address())
	readerID := domain.PeerIdentityFromWire(reader.Address())
	relayID := domain.PeerIdentityFromWire(relay.Address())
	relayRoute := func(source *Runtime, target domain.PeerIdentity) bool {
		route := source.nodeService.RoutingSnapshot().BestRoute(target)
		return route != nil && route.NextHop == relayID && route.Hops == 2
	}
	ownDMRuntimeWait(t, "both clients need a route through the relay", func() bool {
		return relayRoute(author, readerID) && relayRoute(reader, authorID)
	})

	const body = "first SDK message through a relay"
	sent, err := author.SendDirectMessage(ctx, reader.Address(), body)
	if err != nil || sent == nil {
		t.Fatalf("first ordinary SDK send: %v", err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: author.Address(), Recipient: reader.Address()}
	select {
	case msg, ok := <-received:
		if !ok || msg.ID != ref.ID || msg.Sender != ref.Sender || msg.Recipient != ref.Recipient || msg.Body != body {
			t.Fatal("the reader did not receive the exact SDK message through the relay")
		}
	case <-ctx.Done():
		t.Fatalf("wait for the first relay message: %v", ctx.Err())
	}
	for _, runtime := range []*Runtime{author, reader} {
		row, found, err := runtime.client.ChatlogGateway().Store().EntryByRef(ctx, ref)
		if err != nil || !found {
			t.Fatalf("queued message must be stored, found=%v err=%v", found, err)
		}
		if policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(row.Metadata); err != nil || policy != domain.ReceiptSignatureNegotiated {
			t.Fatalf("first relay message is missing its protected receipt policy on %s, found=%v err=%v", runtime.Address(), found, err)
		}
	}

	_, readerRecord := reader.nodeService.SelfIdentityRecord()
	waitForSDKSignedReceipt(t, author, ref, string(readerRecord.PubKey), protocol.ReceiptStatusDelivered)
	if err := reader.client.MarkConversationSeen(ctx, authorID, []service.DirectMessage{{
		ID: ref.ID, Sender: authorID, Recipient: readerID, ReceiptStatus: protocol.ReceiptStatusDelivered,
	}}); err != nil {
		t.Fatalf("mark first relay message seen: %v", err)
	}
	waitForSDKSignedReceipt(t, author, ref, string(readerRecord.PubKey), protocol.ReceiptStatusSeen)
	ownDMRuntimeWait(t, "signed seen_ack did not commit for the first relay message", func() bool {
		var confirmed int
		err := reader.database.Executor().QueryRowContext(ctx,
			"SELECT 1 FROM seen_ack WHERE topic=? AND id=? AND sender=? AND recipient=?",
			ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&confirmed)
		if errors.Is(err, sql.ErrNoRows) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return confirmed == 1
	})
	if !relayRoute(author, readerID) || !relayRoute(reader, authorID) {
		t.Fatal("the endpoints did not retain their relay-only routes")
	}
}

func newReceiptSigningRuntime(t *testing.T, cfg Config) *Runtime {
	t.Helper()
	runtime, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	})
	return runtime
}

func waitForSDKSignedReceipt(t *testing.T, author *Runtime, ref domain.MessageRef, key, status string) {
	t.Helper()
	ownDMRuntimeWait(t, "missing signed "+status+" receipt", func() bool {
		reply := author.nodeService.HandleLocalFrame(protocol.Frame{Type: "fetch_delivery_receipts", Recipient: ref.Sender})
		for _, frame := range reply.Receipts {
			if frame.MessageID != ref.ID || frame.Status != status {
				continue
			}
			if frame.Sender != ref.Recipient || frame.Recipient != ref.Sender || frame.Signature == "" {
				t.Fatalf("unexpected %s receipt identity or signature", status)
			}
			stamp, err := time.Parse(time.RFC3339, frame.DeliveredAt)
			if err != nil {
				t.Fatal(err)
			}
			receipt := protocol.DeliveryReceipt{
				MessageID: protocol.MessageID(frame.MessageID), Sender: frame.Sender, Recipient: frame.Recipient,
				Status: frame.Status, DeliveredAt: stamp,
			}
			// Both SDK endpoints run protocol 33, even for classic messages.
			if err := protocol.VerifyDeliveryReceipt(domain.MainnetID, ref, receipt, key, frame.Signature); err != nil {
				t.Fatalf("%s receipt signature: %v", status, err)
			}
			if protocol.VerifyDeliveryReceipt("other-network", ref, receipt, key, frame.Signature) == nil {
				t.Fatalf("%s receipt also verified in a different network domain", status)
			}
			return true
		}
		return false
	})
}
