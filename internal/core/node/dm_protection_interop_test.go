//go:build interop

package node_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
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
	// router sends what the gate holds: the first message to a contact
	// nothing is known about waits in the recipient's queue while the
	// contact is resolved, and leaves from there.
	router *service.DMRouter
	stop   func()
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
	if n.cfg.Type == config.NodeTypeClient {
		n.svc, err = node.NewLightDHTService(n.cfg, n.id, bus)
	} else {
		n.svc, err = node.NewXORLookupService(n.cfg, n.id, bus)
	}
	if err != nil {
		n.t.Fatal(err)
	}
	if !n.cfg.EnableDatagramV1 {
		node.DisableMessageMeshForInterop(n.svc)
	}
	n.client = service.NewDesktopClient(config.App{Version: "interop"}, n.cfg, n.id, n.svc, database)
	n.router, err = service.NewDMRouter(n.client, service.DMRouterOpts{
		EventBus: bus, FileBridge: service.NewFileTransferBridge(n.client),
	})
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

func requireProtection(t *testing.T, who string, got domain.MessageProtection, layered bool) {
	t.Helper()
	profile, isLayered := got.LayerProfile()
	if isLayered != layered || (layered && profile != domain.LayerProfile1) || (!layered && !got.IsClassic()) {
		t.Fatalf("%s: protection %s, want layered=%v", who, got, layered)
	}
}

func TestDesktopDHTPrimary(t *testing.T) {
	t.Run("mesh_and_datagrams_available", func(t *testing.T) { testDesktopDHTPrimary(t, true, config.NodeTypeFull) })
	t.Run("new_contact_without_datagrams", func(t *testing.T) { testDesktopDHTPrimary(t, false, config.NodeTypeFull) })
	t.Run("light_new_contact_without_datagrams", func(t *testing.T) { testDesktopDHTPrimary(t, false, config.NodeTypeClient) })
}

func testDesktopDHTPrimary(t *testing.T, datagrams bool, endpoint config.NodeType) {
	start := func(relay string) *gatedNode {
		t.Helper()
		cfg := node.RestartableNodeConfigForInterop(t.TempDir(), node.FreeAddressForInterop(t))
		cfg.EnableDatagramV1, cfg.HoldDMUntilReachable, cfg.AllowPrivatePeers = datagrams, true, true
		// Use the same short mesh announcement interval as the D5 fixture.
		cfg.AnnounceInterval = 250 * time.Millisecond
		if relay != "" {
			cfg.Type = endpoint
			cfg.ListenerEnabled = endpoint == config.NodeTypeFull
			cfg.ConnectOnly, cfg.BootstrapPeers = relay, []string{relay}
		}
		id, err := identity.Generate()
		if err != nil {
			t.Fatal(err)
		}
		n := &gatedNode{t: t, id: id, cfg: cfg}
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
	defer func() {
		if t.Failed() {
			t.Logf("DHT author %+v relay %+v recipient %+v", author.svc.DHTStats(), relay.svc.DHTStats(), recipient.svc.DHTStats())
		}
	}()
	var sent service.DirectMessage
	if datagrams {
		// Establish the competing mesh path before importing contacts.
		// While waiting, presence probes could otherwise consume one
		// of the two relay starts needed for lookup and delivery.
		node.WaitForConditionForInterop(t, 30*time.Second, "no route for key resolution", func() bool {
			return node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeGetIdentity) &&
				node.DatagramReachableForInterop(t, author.svc, recipient.address(), domain.DTypeKeyMaterial)
		})
		author.importContact(recipient.id)
		recipient.importContact(author.id)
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
	node.WaitForSignedReceiptForInterop(t, author.svc, recipient.svc, ref, protocol.ReceiptStatusDelivered)
	node.WaitForConditionForInterop(t, 10*time.Second, "Desktop did not persist delivered", func() bool {
		rows, err := author.client.FetchConversation(t.Context(), recipient.address())
		return err == nil && len(rows) == 1 && rows[0].ID == sent.ID && rows[0].ReceiptStatus == service.MessageStatusDelivered
	})
	// DHT is first even when datagrams work. Key and message must use
	// separate signed tickets within the existing shared lookup budget.
	node.RequireDHTDeliveryForInterop(t, recipient.svc, 2)
	if stats := author.svc.DHTStats(); stats.DeliveredDHT != 1 || stats.DeliveredMesh != 0 {
		t.Fatalf("Desktop delivery took the wrong path: %+v", stats)
	}
	author.restart()
	own := author.conversationWith(recipient.address(), "author after restart")
	if own.ID != sent.ID || own.Body != gatedInteropBody || own.ReceiptStatus != service.MessageStatusDelivered {
		t.Fatal("Desktop lost the delivered message after restart")
	}
	requireProtection(t, "stored DM", own.Protection, true)
	requireArchivedDelivery(t, author, recipient, ref)
}

func requireArchivedDelivery(t *testing.T, author, recipient *gatedNode, ref domain.MessageRef) {
	t.Helper()
	var sent domain.EnvelopeFingerprint
	for _, peer := range []*gatedNode{author, recipient} {
		body, err := peer.client.LayeredReceiptBody(t.Context(), ref)
		if err != nil {
			t.Fatal(err)
		}
		history, err := directmsg.OpenLocalHistory(peer.id, ref, body)
		if err != nil || history.ReceiptPolicy != domain.ReceiptSignatureLayeredStrict || history.Fingerprint.IsZero() {
			t.Fatalf("missing archived PQ receipt evidence: %v", err)
		}
		if peer == author {
			sent = history.Fingerprint
		} else if sent != history.Fingerprint {
			t.Fatal("sender and recipient archived different envelopes")
		}
	}
}

// Exercise the actual Desktop gate and file manager across two independent
// released Full nodes. No pre-sealed DM, shared uplink or datagram opt-in.
func TestDesktopD4TimeoutViaReleasedRelays(t *testing.T) {
	binary := os.Getenv("CORSA_INTEROP_V3278")
	if binary == "" {
		t.Skip("set CORSA_INTEROP_V3278")
	}
	left, right, ka, kb := node.ReleasedRelayPairForInterop(t, binary)
	start := func(upstream string, id *identity.Identity) *gatedNode {
		cfg := node.RestartableNodeConfigForInterop(t.TempDir(), node.FreeAddressForInterop(t))
		cfg.Type, cfg.ListenerEnabled = config.NodeTypeClient, false
		cfg.AnnounceInterval = 250 * time.Millisecond
		cfg.EnableDatagramV1, cfg.HoldDMUntilReachable, cfg.AllowPrivatePeers = true, true, true
		cfg.ConnectOnly, cfg.BootstrapPeers = upstream, []string{upstream}
		n := &gatedNode{t: t, id: id, cfg: cfg}
		n.start()
		return n
	}
	a, b := start(left, ka), start(right, kb)
	node.WaitForConditionForInterop(t, 90*time.Second, "missing mesh routes through both relays", func() bool {
		// Both relays and the opposite client must be in each routing table.
		return a.svc.DHTStats().ActiveRouteEntries == 3 && b.svc.DHTStats().ActiveRouteEntries == 3
	})
	defer func() {
		if t.Failed() {
			t.Logf("sender %+v, recipient %+v", a.svc.DHTStats(), b.svc.DHTStats())
		}
	}()
	if err := a.router.SendMessageAsync(b.address(), domain.OutgoingDM{Body: gatedInteropBody}); err != nil {
		t.Fatal(err)
	}
	// All three lookups (keys, body and return receipt) hit an XOR
	// minimum. The previous serial timeouts took at least 30 seconds.
	node.WaitForConditionForInterop(t, 10*time.Second, "missing mesh confirmation", func() bool {
		return a.svc.DHTStats().DeliveredMesh == 1
	})
	sent := a.conversationWith(b.address(), "author")
	requireProtection(t, "outgoing DM", sent.Protection, true)
	contacts, err := a.client.FetchContacts(t.Context())
	if err != nil || contacts[kb.Address].BoxKey != identity.BoxPublicKeyBase64(kb.BoxPublicKey) {
		t.Fatalf("recipient box key not resolved: %v", err)
	}
	got := b.conversationWith(a.address(), "recipient")
	if got.ID != sent.ID || got.Body != gatedInteropBody {
		t.Fatal("fallback changed the message")
	}
	requireProtection(t, "incoming DM", got.Protection, true)
	if stats := a.svc.DHTStats(); stats.MeshFallbacks != 1 || stats.DeliveredDatagram != 0 || stats.DeliveredDHT != 0 {
		t.Fatalf("unexpected transport: %+v", stats)
	}
	ref := domain.MessageRef{Topic: "dm", ID: sent.ID, Sender: ka.Address, Recipient: kb.Address}
	node.WaitForSignedReceiptForInterop(t, a.svc, b.svc, ref, protocol.ReceiptStatusDelivered)
	a.importContact(kb)
	b.importContact(ka)
	checkInteropFile(t, a, b)
}

func checkInteropFile(t *testing.T, a, b *gatedNode) {
	t.Helper()
	data := bytes.Repeat([]byte("mixed versions"), 2500)
	path := filepath.Join(t.TempDir(), "mixed.bin")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	hash, err := a.client.StoreFileForTransmit(path)
	if err != nil {
		t.Fatal(err)
	}
	meta := domain.FileAnnouncePayload{FileHash: hash, FileSize: uint64(len(data)), FileName: "mixed.bin", ContentType: "application/octet-stream"}
	command, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	msg := domain.OutgoingDM{Body: domain.FileDMBodySentinel, Command: domain.DMCommandFileAnnounce, CommandData: string(command)}
	if err := a.router.SendFileAnnounce(t.Context(), b.address(), msg, meta, nil); err != nil {
		t.Fatal(err)
	}
	var id domain.FileID
	node.WaitForConditionForInterop(t, 70*time.Second, "missing file announcement", func() bool {
		rows, err := b.client.FetchConversation(t.Context(), a.address())
		if err != nil || len(rows) != 2 || rows[1].Command != domain.DMCommandFileAnnounce {
			return false
		}
		id = domain.FileID(rows[1].ID)
		_, _, state, ok := b.client.FileTransferProgress(id, false)
		return ok && state == "available"
	})
	if err := b.client.StartFileDownload(id); err != nil {
		t.Fatal(err)
	}
	// A lost first reply would silently wait for the 30s chunk retry.
	node.WaitForConditionForInterop(t, 10*time.Second, "missing file or acknowledgement", func() bool {
		_, _, state, _ := b.client.FileTransferProgress(id, false)
		return state == "completed"
	})
	got, err := os.ReadFile(b.client.FileTransferFilePath(id, false))
	if err != nil || !bytes.Equal(data, got) {
		t.Fatalf("downloaded %d bytes: %v", len(got), err)
	}
}
