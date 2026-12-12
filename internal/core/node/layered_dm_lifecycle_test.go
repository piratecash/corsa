package node

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layered_dm_lifecycle_test.go runs one profile-1 direct message through its
// whole life between two nodes of this build: the author fetches the
// recipient's layer key over key_material by the kid the recipient's record
// announces, seals the message under both layers to that key, the recipient
// reads it and signs delivered and seen, and the author reads its own copy
// back after a restart. The seal is the tests' own: the production one is
// the service's protection gate, which package node cannot import (its
// end-to-end runs are TestLayeredDMBetweenTwoNodesOfThisBuild and the
// interop tests of dm_protection_interop_test.go); everything after the
// seal is the production path. The interop variant runs the same steps
// through a released relay.

const layeredDMBody = "read under two layers"

// layeredDMNode is one end of a layered conversation: a node with a chatlog
// store whose files outlive a restart, the way an application keeps its
// history across one.
type layeredDMNode struct {
	t      *testing.T
	id     *identity.Identity
	cfg    config.Node
	dbPath string
	setup  func(*Service)
	svc    *Service
	store  *chatlogBackedStore
	stop   func()
}

// startLayeredDMNode starts a node on cfg, whose files must all live in
// cfg.ChatLogDir (restartableNodeConfigOn), with its chatlog store beside
// them.
func startLayeredDMNode(t *testing.T, cfg config.Node, setup func(*Service)) *layeredDMNode {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	n := &layeredDMNode{t: t, id: id, cfg: cfg, dbPath: filepath.Join(cfg.ChatLogDir, "state.db"), setup: setup}
	n.start()
	return n
}

func (n *layeredDMNode) start() {
	n.t.Helper()
	n.store = openChatlogBackedStore(n.t, n.dbPath, domain.PeerIdentityFromWire(n.id.Address))
	svc, stop := startTestNodeAs(n.t, n.cfg, n.id, func(svc *Service) {
		svc.RegisterMessageStore(n.store)
		if n.setup != nil {
			n.setup(svc)
		}
	})
	// Registered after the store's own cleanup, so it runs first: the node
	// stops before the database it writes to is closed.
	var once sync.Once
	n.svc, n.stop = svc, func() { once.Do(stop) }
	n.t.Cleanup(n.stop)
}

// restart stops the node and closes its store, then runs both again on the
// same files under the same identity.
func (n *layeredDMNode) restart() {
	n.t.Helper()
	n.stop()
	n.store.close()
	n.start()
}

// fetchLayerKey asks from's node for to's layer key over key_material, by the
// kid to's record announces, and checks it is exactly to's key.
func fetchLayerKey(t *testing.T, from, to *Service) domain.LayerPublicKey {
	t.Helper()
	_, record := to.SelfIdentityRecord()
	announced, ok := record.LayerKeys.ForKind(domain.LayerKindMLKEM768).BestSupported()
	if !ok {
		t.Fatalf("the recipient's record announces no layer key (layer_keys %s)", record.LayerKeys.Presence())
	}
	return fetchAnnouncedLayerKey(t, from, to, announced)
}

// fetchAnnouncedLayerKey asks from's node for to's layer key over
// key_material by announced, the {kind, gen, kid} a record of to states, and
// checks it is exactly to's key.
func fetchAnnouncedLayerKey(t *testing.T, from, to *Service, announced domain.LayerKeyAnnouncement) domain.LayerPublicKey {
	t.Helper()
	target := domain.PeerIdentityFromWire(to.Address())
	waitForConditionMsg(t, 20*time.Second, "the recipient never became reachable for key_material", func() bool {
		return datagramReachableNow(t, from, target, domain.DTypeKeyMaterial)
	})
	want := layerKeyForTest(t, to.identity)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	got, err := from.RequestLayerKey(ctx, target, announced)
	if err != nil {
		t.Fatalf("RequestLayerKey: %v", err)
	}
	if got.KID != want.KID || !bytes.Equal(got.EK, want.EK) || got.Kind != want.Kind || got.Gen != want.Gen {
		t.Fatal("the author received a key other than the recipient's own")
	}
	return got
}

// sendLayeredDM seals a profile-1 message from author to recipient under
// recipientKey and hands it to author's node as a local send.
func sendLayeredDM(t *testing.T, author *Service, recipient *identity.Identity, recipientKey domain.LayerPublicKey) domain.MessageRef {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: recipient.Address}
	createdAt := time.Now().UTC().Truncate(time.Second)
	body := sealLayeredDMToKeyForTest(t, author.identity, recipient, recipientKey, ref, layeredDMBody, createdAt)
	stored := author.HandleLocalFrame(sendMessageFrame(ref.Topic, ref.ID, ref.Sender, ref.Recipient,
		string(protocol.MessageFlagSenderDelete), createdAt.Format(time.RFC3339), 0, body))
	if stored.Type != "message_stored" {
		t.Fatalf("send the layered DM: %s/%s", stored.Type, stored.Code)
	}
	return ref
}

// requireLayeredRow waits for ref in reader's store and opens it with the
// reader node's own envelope reader, the one the application is handed: the
// text must come back under profile 1, and the row must keep the
// layered_strict receipt policy.
func requireLayeredRow(t *testing.T, reader *layeredDMNode, author *identity.Identity, ref domain.MessageRef, who string) {
	t.Helper()
	var row chatlog.Entry
	waitForConditionMsg(t, 15*time.Second, who+" has no row of the layered DM", func() bool {
		entry, found, err := reader.store.store.EntryByRef(t.Context(), ref)
		if err != nil {
			t.Fatalf("%s: read the row: %v", who, err)
		}
		row = entry
		return found
	})
	opened, err := reader.svc.envelopeReader.OpenForMessage(reader.id, ref, identity.PublicKeyBase64(author.PublicKey), row.Body)
	if err != nil {
		t.Fatalf("%s cannot open the layered DM: %v", who, err)
	}
	profile1, err := domain.LayeredEnvelopeProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	if opened.Message.Body != layeredDMBody || opened.Protection != profile1 {
		t.Fatalf("%s read %q under %s, want %q under %s", who, opened.Message.Body, opened.Protection, layeredDMBody, profile1)
	}
	if policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(row.Metadata); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("%s stored the layered DM under receipt policy %v (%v), want layered_strict", who, policy, err)
	}
}

// deliverLayeredDM is the exchange up to the end of the receipt lifecycle:
// key, seal, send, the recipient's read, signed delivered, signed seen and
// the signed seen_ack that ends the recipient's retry.
func deliverLayeredDM(t *testing.T, author, recipient *layeredDMNode) domain.MessageRef {
	t.Helper()
	importRecipientContact(t, author.svc, recipient.svc)
	return deliverLayeredDMUnder(t, author, recipient, fetchLayerKey(t, author.svc, recipient.svc))
}

// deliverLayeredDMUnder is deliverLayeredDM under a recipient key the author
// already holds.
func deliverLayeredDMUnder(t *testing.T, author, recipient *layeredDMNode, key domain.LayerPublicKey) domain.MessageRef {
	t.Helper()
	ref := sendLayeredDM(t, author.svc, recipient.id, key)
	requireLayeredRow(t, recipient, author.id, ref, "the recipient")
	waitForSignedReceipt(t, author.svc, recipient.svc, ref, protocol.ReceiptStatusDelivered)
	storeSeenReceipt(t, author.svc, recipient.svc, ref)
	waitForSignedReceipt(t, author.svc, recipient.svc, ref, protocol.ReceiptStatusSeen)
	waitForSeenAck(t, author.svc, recipient.svc, ref, true)
	return ref
}

// requireLayeredHistoryAfterRestart restarts the author and reads its own
// copy of ref back from the history its previous run stored.
func requireLayeredHistoryAfterRestart(t *testing.T, author *layeredDMNode, ref domain.MessageRef) {
	t.Helper()
	author.restart()
	requireLayeredRow(t, author, author.id, ref, "the author after a restart")
}

// TestLayeredDMLifecycleOverDirectSession: two nodes of this build on one
// direct session exchange a profile-1 message end to end — key_material,
// the read, signed delivered and seen, and the author's history after a
// restart.
func TestLayeredDMLifecycleOverDirectSession(t *testing.T) {
	t.Parallel()
	recipientCfg := restartableNodeConfigOn(t.TempDir(), freeAddress(t))
	recipientCfg.EnableDatagramV1 = true
	recipient := startLayeredDMNode(t, recipientCfg, withoutOwnDials(nil))
	authorCfg := restartableNodeConfigOn(t.TempDir(), freeAddress(t))
	authorCfg.EnableDatagramV1 = true
	authorCfg.BootstrapPeers = []string{normalizeAddress(recipientCfg.ListenAddress)}
	author := startLayeredDMNode(t, authorCfg, nil)

	authorID, recipientID := domain.PeerIdentityFromWire(author.svc.Address()), domain.PeerIdentityFromWire(recipient.svc.Address())
	waitForConditionMsg(t, 15*time.Second, "no direct session with signed receipts negotiated", func() bool {
		return author.svc.SupportsSignedReceipts(recipientID) && recipient.svc.SupportsSignedReceipts(authorID)
	})
	ref := deliverLayeredDM(t, author, recipient)
	requireLayeredHistoryAfterRestart(t, author, ref)
}
