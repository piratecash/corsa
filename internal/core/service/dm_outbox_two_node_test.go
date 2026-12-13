package service

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// dm_outbox_two_node_test.go is the queue end to end: two nodes of this
// build, the recipient offline when the message is written.

// startOutboxRouter runs a router's queue over the client's node bus, the
// way Start runs it, until the test or the returned stop ends it.
func startOutboxRouter(t *testing.T, c *runningClient) (*DMRouter, func()) {
	t.Helper()
	router := newRouterForTest(t, c.DesktopClient, DMRouterOpts{EventBus: c.bus})
	router.subscribeOutboxEvents()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.outbox.run(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return router, stop
}

// §14 e2e: the recipient is offline, the message waits as awaiting_key; the
// recipient comes online, the message leaves under both layers by itself
// and its bubble moves on to delivered — also when the author's process was
// restarted while the message waited.
func TestHeldMessageLeavesOnceTheRecipientIsOnline(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		name := "without a restart"
		if restart {
			name = "across a restart of the author"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runHeldUntilOnline(t, restart)
		})
	}
}

func runHeldUntilOnline(t *testing.T, restart bool) {
	ctx := context.Background()
	recipientID, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	authorID, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	recipientAddress := freeLoopbackAddress(t)
	authorCfg := clientNodeConfig(t, freeLoopbackAddress(t), []string{recipientAddress})
	authorCfg.Type = domain.NodeTypeFull
	authorCfg.EnableDatagramV1 = true
	authorDB := filepath.Join(t.TempDir(), "author.db")

	author, stopAuthor := startClientNodeAs(t, authorCfg, authorID, authorDB)
	author.localNode.RegisterMessageStore(author.DesktopClient)
	importContact(t, author.DesktopClient, recipientID)
	router, stopRouter := startOutboxRouter(t, author)
	const text = "written while you were away"
	if err := router.SendMessageAsync(domain.PeerIdentityFromWire(recipientID.Address), domain.OutgoingDM{Body: text, FromComposer: true}); err != nil {
		t.Fatal(err)
	}
	recipient := domain.PeerIdentityFromWire(recipientID.Address)
	var held DirectMessage
	waitUntilWithin(t, 30*time.Second, "the message held for the recipient's key", func() bool {
		history, err := author.dm.FetchConversation(ctx, recipient)
		if err != nil || len(history) != 1 {
			return false
		}
		held = history[0]
		return held.ReceiptStatus == string(domain.DeliveryStatusAwaitingKey)
	})

	if restart {
		stopRouter()
		stopAuthor()
		author, _ = startClientNodeAs(t, authorCfg, authorID, authorDB)
		author.localNode.RegisterMessageStore(author.DesktopClient)
		router, _ = startOutboxRouter(t, author)
	}

	recipientCfg := clientNodeConfig(t, recipientAddress, []string{author.address})
	recipientCfg.Type = domain.NodeTypeFull
	recipientCfg.EnableDatagramV1 = true
	reader, _ := startClientNodeAs(t, recipientCfg, recipientID, filepath.Join(t.TempDir(), "recipient.db"))
	importContact(t, reader.DesktopClient, authorID)
	reader.localNode.RegisterMessageStore(reader.DesktopClient)

	received := waitForConversationWithin(t, reader.DesktopClient, domain.PeerIdentityFromWire(authorID.Address), 3*time.Minute)
	if received.Body != text || received.ID != held.ID {
		t.Fatalf("the recipient reads %+v, want the held message %s", received, held.ID)
	}
	requireLayered(t, received.Protection)
	waitUntilWithin(t, time.Minute, "the author's copy confirmed", func() bool {
		history, err := author.dm.FetchConversation(ctx, recipient)
		if err != nil || len(history) != 1 {
			return false
		}
		return history[0].ID == held.ID && history[0].ReceiptStatus == "delivered"
	})
	_ = router
}

func waitForConversationWithin(t *testing.T, c *DesktopClient, peer domain.PeerIdentity, budget time.Duration) DirectMessage {
	t.Helper()
	var history []DirectMessage
	waitUntilWithin(t, budget, "the message in the conversation", func() bool {
		var err error
		history, err = c.dm.FetchConversation(context.Background(), peer)
		return err == nil && len(history) == 1
	})
	return history[0]
}
