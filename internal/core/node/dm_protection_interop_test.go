//go:build interop

package node_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

// dm_protection_interop_test.go sends direct messages through the
// protection gate of this build's service layer — the production send path,
// not a test seal — against the last release before the layer: to it, and
// across it as a relay between two nodes of this build. The release runs
// under the isolation of release_interop_test.go.

const gatedInteropBody = "sent through the protection gate"

// gatedNode is a node of this build with the application on top: the state
// database, the desktop client with its protection gate, and the router
// whose queue sends what the gate holds. Its files outlive a
// restart, the way an application keeps its history across one.
type gatedNode struct {
	t      *testing.T
	id     *identity.Identity
	cfg    config.Node
	svc    *node.Service
	client *service.DesktopClient
	xor    bool
	// router sends what the gate holds: the first message to a contact
	// nothing is known about waits in the recipient's queue while the
	// contact is resolved, and leaves from there.
	router *service.DMRouter
	stop   func()
}

func startGatedNode(t *testing.T, cfg config.Node) *gatedNode {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	n := &gatedNode{t: t, id: id, cfg: cfg}
	n.start()
	return n
}

func (n *gatedNode) start() {
	n.t.Helper()
	database, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: filepath.Join(n.cfg.ChatLogDir, "state.db"),
		Owner:        domain.PeerIdentityFromWire(n.id.Address),
		Catalog:      migrations.Catalog(),
	})
	if err != nil {
		n.t.Fatalf("open the state database: %v", err)
	}
	bus := ebus.New()
	if n.xor {
		n.svc, err = node.NewXORLookupService(n.cfg, n.id, bus)
		if err != nil {
			n.t.Fatal(err)
		}
		if !n.cfg.EnableDatagramV1 {
			node.DisableMessageMeshForInterop(n.svc)
		}
	} else {
		n.svc = node.NewService(n.cfg, n.id, bus)
	}
	n.client = service.NewDesktopClient(config.App{Version: "interop"}, n.cfg, n.id, n.svc, database)
	n.router, err = service.NewDMRouter(n.client, service.DMRouterOpts{EventBus: bus})
	if err != nil {
		n.t.Fatalf("create the router: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = n.svc.Run(ctx)
	}()
	var once sync.Once
	n.router.Start()
	n.stop = func() {
		once.Do(func() {
			n.router.StopLoops(10 * time.Second)
			n.router.ShutdownDrain(10 * time.Second)
			cancel()
			<-done
			n.svc.WaitBackground()
			bus.Shutdown()
			_ = database.Close()
		})
	}
	n.t.Cleanup(n.stop)
}

func (n *gatedNode) restart() {
	n.t.Helper()
	n.stop()
	n.start()
}

func (n *gatedNode) address() domain.PeerIdentity {
	return domain.PeerIdentityFromWire(n.id.Address)
}

// importContact gives n the keys of id, and nothing about its layer.
func (n *gatedNode) importContact(id *identity.Identity) {
	n.t.Helper()
	reply := n.svc.HandleLocalFrame(protocol.Frame{Type: "import_contacts", Contacts: []protocol.ContactFrame{{
		Address: id.Address,
		PubKey:  identity.PublicKeyBase64(id.PublicKey),
		BoxKey:  identity.BoxPublicKeyBase64(id.BoxPublicKey),
		BoxSig:  identity.SignBoxKeyBinding(id),
	}}})
	if reply.Type != "contacts_imported" {
		n.t.Fatalf("import contact: %s/%s", reply.Type, reply.Code)
	}
}

// send sends through the client's protection gate and returns the message
// as it left: the first message to a contact nothing is known about is held
// while the contact is resolved, and the router's queue sends it.
func (n *gatedNode) send(to domain.PeerIdentity) service.DirectMessage {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(n.t.Context(), 30*time.Second)
	defer cancel()
	sent, err := n.client.SendDirectMessage(ctx, to, domain.OutgoingDM{Body: gatedInteropBody})
	if err != nil {
		n.t.Fatalf("send through the gate: %v", err)
	}
	var left service.DirectMessage
	node.WaitForConditionForInterop(n.t, 40*time.Second, "the message never left the queue", func() bool {
		history, err := n.client.FetchConversation(context.Background(), to)
		if err != nil || len(history) != 1 || history[0].ID != sent.ID {
			return false
		}
		left = history[0]
		return left.ReceiptStatus != string(domain.DeliveryStatusAwaitingKey)
	})
	return left
}

// conversationWith waits for the one message of the conversation with peer.
func (n *gatedNode) conversationWith(peer domain.PeerIdentity, who string) service.DirectMessage {
	n.t.Helper()
	var history []service.DirectMessage
	node.WaitForConditionForInterop(n.t, 20*time.Second, who+" has no message", func() bool {
		var err error
		history, err = n.client.FetchConversation(context.Background(), peer)
		return err == nil && len(history) == 1
	})
	return history[0]
}

func gatedNodeConfig(t *testing.T, listen, relay string) config.Node {
	t.Helper()
	cfg := node.RestartableNodeConfigForInterop(t.TempDir(), listen)
	cfg.BootstrapPeers = []string{relay}
	cfg.ConnectOnly = relay
	cfg.EnableDatagramV1 = true
	return cfg
}

func requireProtection(t *testing.T, who string, got domain.MessageProtection, layered bool) {
	t.Helper()
	profile, isLayered := got.LayerProfile()
	if isLayered != layered || (layered && profile != domain.LayerProfile1) || (!layered && !got.IsClassic()) {
		t.Fatalf("%s: protection %s, want layered=%v", who, got, layered)
	}
}

func TestDesktopDHTPrimary(t *testing.T) {
	t.Run("mesh_and_datagrams_available", func(t *testing.T) { testDesktopDHTPrimary(t, true) })
	t.Run("new_contact_without_datagrams", func(t *testing.T) { testDesktopDHTPrimary(t, false) })
}

func testDesktopDHTPrimary(t *testing.T, datagrams bool) {
	start := func(relay string) *gatedNode {
		t.Helper()
		cfg := node.RestartableNodeConfigForInterop(t.TempDir(), node.FreeAddressForInterop(t))
		cfg.EnableDatagramV1, cfg.HoldDMUntilReachable, cfg.AllowPrivatePeers = datagrams, true, true
		if relay != "" {
			cfg.ConnectOnly, cfg.BootstrapPeers = relay, []string{relay}
		}
		id, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		n := &gatedNode{t: t, id: id, cfg: cfg, xor: true}
		n.start()
		return n
	}
	relay := start("")
	author, recipient := start(relay.cfg.ListenAddress), start(relay.cfg.ListenAddress)
	// D4 checks the incoming hop at each receiver as well. The two
	// ends publish their authenticated connections independently.
	node.WaitForDHTLinkForInterop(t, author.svc, relay.svc)
	node.WaitForDHTLinkForInterop(t, relay.svc, author.svc)
	node.WaitForDHTLinkForInterop(t, relay.svc, recipient.svc)
	node.WaitForDHTLinkForInterop(t, recipient.svc, relay.svc)
	var sent service.DirectMessage
	if datagrams {
		author.importContact(recipient.id)
		recipient.importContact(author.id)
		node.WaitForConditionForInterop(t, 30*time.Second, "no route for key resolution", func() bool {
			return node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeGetIdentity) &&
				node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeKeyMaterial)
		})
		sent = author.send(recipient.address())
	} else {
		if _, ok := author.svc.VerifiedRecord(author.svc.LayerNetwork(), recipient.address()); ok {
			t.Fatal("recipient record already available before first send")
		}
		for _, kind := range []string{"fetch_contacts", "fetch_trusted_contacts"} {
			for _, contact := range author.svc.HandleLocalFrame(protocol.Frame{Type: kind}).Contacts {
				if contact.Address == recipient.id.Address && contact.BoxKey != "" {
					t.Fatal("recipient box key already known")
				}
			}
		}
		if err := author.router.SendMessageAsync(recipient.address(), domain.OutgoingDM{Body: gatedInteropBody}); err != nil {
			t.Fatal(err)
		}
		sent = author.conversationWith(recipient.address(), "author")
	}
	requireProtection(t, "outgoing DM", sent.Protection, true)
	received := recipient.conversationWith(author.address(), "recipient")
	if received.ID != sent.ID || received.Body != gatedInteropBody {
		t.Fatal("DHT delivery changed the message ID or plaintext")
	}
	requireProtection(t, "incoming DM", received.Protection, true)
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: author.id.Address, Recipient: recipient.id.Address}
	requireMainnetEnvelope(t, author, ref)
	node.WaitForSignedReceiptForInterop(t, author.svc, recipient.svc, ref, protocol.ReceiptStatusDelivered)
	node.WaitForConditionForInterop(t, 10*time.Second, "Desktop did not persist delivered", func() bool {
		rows, err := author.client.FetchConversation(t.Context(), recipient.address())
		return err == nil && len(rows) == 1 && rows[0].ID == sent.ID && rows[0].ReceiptStatus == service.MessageStatusDelivered
	})
	// DHT is first even when datagrams work. Key and message must use
	// separate signed tickets within the existing shared lookup budget.
	node.RequireDHTDeliveryForInterop(t, recipient.svc, 2)
	author.restart()
	own := author.conversationWith(recipient.address(), "author after restart")
	if own.ID != sent.ID || own.Body != gatedInteropBody || own.ReceiptStatus != service.MessageStatusDelivered {
		t.Fatal("Desktop lost the delivered message after restart")
	}
	requireProtection(t, "stored DM", own.Protection, true)
}

// TestGatedSendToReleasedRecipientIsClassic: the release answers the live
// question with a record listing no layer key, so the gate sends classic —
// and the release stores an envelope a classic-only reader opens.
func TestGatedSendToReleasedRecipientIsClassic(t *testing.T) {
	for _, release := range node.LayeredDMReleasesForInterop(t) {
		t.Run(release.Version(), func(t *testing.T) {
			address := node.FreeAddressForInterop(t)
			old := release.Start(t, address)
			author := startGatedNode(t, gatedNodeConfig(t, address, old.Listen()))
			author.importContact(old.Identity())
			oldID := domain.PeerIdentityFromWire(old.Identity().Address)
			node.WaitForConditionForInterop(t, 40*time.Second, "the release never became reachable for get_identity", func() bool {
				return node.DatagramReachableForInterop(t, author.svc, oldID, domain.DTypeGetIdentity)
			})

			sent := author.send(oldID)
			classicNote(t, sent, domain.ClassicRecipientHasNoLayer)
			ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: author.id.Address, Recipient: old.Identity().Address}
			var body string
			node.WaitForConditionForInterop(t, 20*time.Second, "the release did not store the message", func() bool {
				var held bool
				body, held = old.StoredBody(t, ref)
				return held
			})
			plain, err := directmsg.ClassicEnvelopeReader().DecryptForMessage(old.Identity(), ref, identity.PublicKeyBase64(author.id.PublicKey), body)
			if err != nil || plain.Body != gatedInteropBody {
				t.Fatalf("a classic-only reader cannot read what the release stored: %v", err)
			}
		})
	}
}

// TestGatedLayeredDMAcrossReleasedRelay: two nodes of this build that reach
// each other only through the release, each knowing the other only as a
// contact. The first message resolves the recipient through the release —
// the live answer and the key over key_material — and goes out under both
// layers; the recipient reads it under both and signs its delivered, and
// the author reads its own copy after a restart.
func TestGatedLayeredDMAcrossReleasedRelay(t *testing.T) {
	for _, release := range node.LayeredDMReleasesForInterop(t) {
		t.Run(release.Version(), func(t *testing.T) {
			authorAddress, recipientAddress := node.FreeAddressForInterop(t), node.FreeAddressForInterop(t)
			relay := release.Start(t, authorAddress)
			author := startGatedNode(t, gatedNodeConfig(t, authorAddress, relay.Listen()))
			recipient := startGatedNode(t, gatedNodeConfig(t, recipientAddress, relay.Listen()))
			author.importContact(recipient.id)
			recipient.importContact(author.id)
			relayID := domain.PeerIdentityFromWire(relay.Identity().Address)
			node.WaitForConditionForInterop(t, 40*time.Second, "the nodes never routed to each other through the release", func() bool {
				for _, pair := range [][2]*gatedNode{{author, recipient}, {recipient, author}} {
					route := pair[0].svc.RoutingSnapshot().BestRoute(pair[1].address())
					if route == nil || route.NextHop != relayID || route.Hops != 2 {
						return false
					}
				}
				return true
			})
			node.WaitForConditionForInterop(t, 40*time.Second, "the recipient never became reachable for the layer resolution", func() bool {
				return node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeGetIdentity) &&
					node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeKeyMaterial)
			})

			sent := author.send(recipient.address())
			requireProtection(t, "the message as it left", sent.Protection, true)
			received := recipient.conversationWith(author.address(), "the recipient")
			if received.ID != sent.ID || received.Body != gatedInteropBody {
				t.Fatalf("the recipient read %+v", received)
			}
			requireProtection(t, "the recipient", received.Protection, true)
			ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: author.id.Address, Recipient: recipient.id.Address}
			requireMainnetEnvelope(t, author, ref)
			node.WaitForSignedReceiptForInterop(t, author.svc, recipient.svc, ref, protocol.ReceiptStatusDelivered)

			author.restart()
			own := author.conversationWith(recipient.address(), "the author after a restart")
			if own.ID != sent.ID || own.Body != gatedInteropBody {
				t.Fatalf("the author read %+v after a restart", own)
			}
			requireProtection(t, "the author after a restart", own.Protection, true)
		})
	}
}

func requireMainnetEnvelope(t *testing.T, author *gatedNode, ref domain.MessageRef) {
	t.Helper()
	body, err := author.client.LayeredReceiptBody(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := directmsg.InspectEnvelope(ref.Sender, identity.PublicKeyBase64(author.id.PublicKey), ref.Recipient, body)
	if err != nil || !inspection.Mainnet {
		t.Fatalf("want signed mainnet message, got mainnet=%t err=%v", inspection.Mainnet, err)
	}
}
