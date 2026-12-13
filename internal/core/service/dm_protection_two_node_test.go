package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// TestLayeredDMBetweenTwoNodesOfThisBuild: two nodes of this build, each
// knowing the other only as a contact — nothing of its layer. The first
// message from A through the router resolves B over the network (B's own
// node answers live, its key comes over key_material), writes B's
// requirement and goes out under both layers; B reads it, and so does A
// from its own copy: both mark the message post-quantum.
func TestLayeredDMBetweenTwoNodesOfThisBuild(t *testing.T) {
	t.Parallel()
	addressB := freeLoopbackAddress(t)
	b := startLayerClientNode(t, addressB)
	a := startLayerClientNode(t, freeLoopbackAddress(t), addressB)
	importContact(t, a.DesktopClient, b.id)
	importContact(t, b.DesktopClient, a.id)
	a.localNode.RegisterMessageStore(a.DesktopClient)
	b.localNode.RegisterMessageStore(b.DesktopClient)
	waitForSession(t, a, b.Address())
	waitForLayerKeyChannel(t, a, b)

	router := newRouterForTest(t, a.DesktopClient, DMRouterOpts{EventBus: ebus.New()})
	if err := router.SendMessageAsync(b.Address(), domain.OutgoingDM{Body: "post-quantum hello"}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	authorCopy := waitForConversation(t, a.DesktopClient, b.Address())
	received := waitForConversation(t, b.DesktopClient, a.Address())
	if authorCopy.Body != "post-quantum hello" || received.Body != "post-quantum hello" || authorCopy.ID != received.ID {
		t.Fatalf("author reads %+v, recipient reads %+v", authorCopy, received)
	}
	requireLayered(t, authorCopy.Protection)
	requireLayered(t, received.Protection)

	stored, err := a.layerRequirements.Load(context.Background(), clientLayerKey(t, a.DesktopClient, b.Address()))
	if err != nil {
		t.Fatal(err)
	}
	if _, required := stored.Standing.Required(); !required || !stored.CachedKey.Present() {
		t.Fatalf("A's requirement for B = %+v; want required with the key cached", stored)
	}
}

// waitForLayerKeyChannel waits until the routes key_material travels on
// exist between the two nodes: what the test is about is the send, not the
// mesh converging.
func waitForLayerKeyChannel(t *testing.T, from, to *runningClient) {
	t.Helper()
	request, err := domain.NewLayerKeyRequest(from.localNode.LayerNetwork(), to.Address(), domain.LayerKindMLKEM768, domain.None[domain.LayerKeyAnnouncement]())
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		result, _ := from.localNode.EnsureLayerKey(ctx, request)
		cancel()
		if result.Key.Present() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("the layer key channel between the nodes never came up")
}

func waitForConversation(t *testing.T, c *DesktopClient, peer domain.PeerIdentity) DirectMessage {
	t.Helper()
	var history []DirectMessage
	waitUntilWithin(t, 15*time.Second, "the message in the conversation", func() bool {
		var err error
		history, err = c.dm.FetchConversation(context.Background(), peer)
		return err == nil && len(history) == 1
	})
	return history[0]
}

func waitUntilWithin(t *testing.T, budget time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
