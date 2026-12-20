package service

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

// TestLayeredMessageReadsBackAfterRestart: both ends store a profile-1
// envelope, restart, and read it back through the node's reader — the
// author its own copy, the recipient the one addressed to it — on the
// history path and on the sidebar path alike.
func TestLayeredMessageReadsBackAfterRestart(t *testing.T) {
	ctx := t.Context()
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	network := domain.NetworkID(domain.MainnetID)
	reader, err := directmsg.NewEnvelopeReader(network)
	if err != nil {
		t.Fatal(err)
	}
	layerKey := func(id *identity.Identity) domain.LayerPublicKey {
		key, err := id.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	const body = "read back after a restart"
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: "9b2e7c4a-1d3f-4e5a-8b6c-0d1e2f3a4b5c", Sender: author.Address, Recipient: recipient.Address}
	payload, err := directmsg.EncryptLayeredForMessage(author, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(recipient.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(createdAt), Body: body}, directmsg.LayeredMessageOpts{
		Network: network, MessageID: domain.MessageID(ref.ID),
		RecipientLayerKey: layerKey(recipient), AuthorLayerKey: layerKey(author),
	})
	if err != nil {
		t.Fatal(err)
	}
	envelope := protocol.Envelope{ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender,
		Recipient: ref.Recipient, Flag: protocol.MessageFlagAnyDelete, CreatedAt: createdAt,
		Payload: []byte(payload), ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
	authorKey := identity.PublicKeyBase64(author.PublicKey)
	for _, tc := range []struct {
		name string
		self *identity.Identity
		mode node.StoreMode
	}{
		{"author", author, node.StoreModeOwnOutgoing},
		{"recipient", recipient, node.StoreModeIncoming},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := domain.PeerIdentityFromWire(tc.self.Address)
			cfg := storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner, Catalog: migrations.Catalog()}
			db, err := storage.Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			gateway := NewChatlogGateway(testChatlogStore(db.Executor(), owner), owner)
			if got := NewMessageStoreAdapter(gateway, tc.self, nil, nil).StoreMessage(t.Context(), envelope, tc.mode); got != node.StoreInserted {
				t.Fatalf("StoreMessage = %v", got)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = storage.Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			store := testChatlogStore(db.Executor(), owner)
			entry, found, err := store.EntryByRef(ctx, ref)
			if err != nil || !found {
				t.Fatalf("stored row after restart: found=%v err=%v", found, err)
			}
			crypto := NewDMCrypto(nil, NewChatlogGateway(store, owner), tc.self, DMCryptoOpts{Envelopes: reader})
			preview, err := crypto.openPreviewDM(&entry, authorKey)
			if err != nil || preview.plain.Body != body || preview.protection != layeredProfile1ForTest(t) {
				t.Fatalf("sidebar read after restart = %+v, %v", preview, err)
			}
			history := decryptDirectMessagesWithOpener(tc.self, crypto.applicationOpener(),
				map[string]Contact{author.Address: {PubKey: authorKey}},
				[]MessageRecord{{ID: entry.ID, Timestamp: createdAt, Sender: entry.Sender, Recipient: entry.Recipient, Body: entry.Body, PersistedStatus: string(entry.DeliveryStatus)}},
				nil, nil, nil, nil)
			if len(history) != 1 || history[0].Body != body || history[0].Protection != layeredProfile1ForTest(t) {
				t.Fatalf("history read after restart = %+v", history)
			}
		})
	}
}
