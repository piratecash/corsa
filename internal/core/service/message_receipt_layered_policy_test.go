package service

import (
	"path/filepath"
	"strings"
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

// TestLayeredReceiptPolicyPersistsWithoutDecryption: the layered_strict
// policy decided at admission is stored in its own metadata key on both
// sides and read back after a restart from that key alone — a damaged body
// does not weaken it. Classic rows of the same store keep their meaning.
func TestLayeredReceiptPolicyPersistsWithoutDecryption(t *testing.T) {
	ctx := t.Context()
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	reader, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	network := domain.NetworkID(domain.MainnetID)
	layerKey := func(id *identity.Identity) domain.LayerPublicKey {
		key, err := id.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	now := time.Now().UTC().Truncate(time.Second)
	layeredRef := domain.MessageRef{Topic: "dm", ID: "3f1d5c1e-8a8b-4b0c-9a51-2b7c0e4d6f10", Sender: author.Address, Recipient: reader.Address}
	payload, err := directmsg.EncryptLayeredForMessage(author, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(reader.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(reader.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(now), Body: "layered receipt policy"}, directmsg.LayeredMessageOpts{
		Network: network, MessageID: domain.MessageID(layeredRef.ID),
		RecipientLayerKey: layerKey(reader), AuthorLayerKey: layerKey(author),
	})
	if err != nil {
		t.Fatal(err)
	}
	envelopeOf := func(ref domain.MessageRef, body string, policy domain.ReceiptSignaturePolicy) protocol.Envelope {
		return protocol.Envelope{ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender,
			Recipient: ref.Recipient, Flag: protocol.MessageFlagAnyDelete, CreatedAt: now,
			Payload: []byte(body), ReceiptSignature: policy}
	}
	negotiatedRef, unsignedRef := layeredRef, layeredRef
	negotiatedRef.ID = "5d0f4a3c-2b1e-4f6a-8c7d-9e0a1b2c3d4e"
	unsignedRef.ID = "7a6b5c4d-3e2f-4a1b-9c8d-7e6f5a4b3c2d"
	rows := []struct {
		ref    domain.MessageRef
		stored protocol.Envelope
		want   domain.ReceiptSignaturePolicy
	}{
		{layeredRef, envelopeOf(layeredRef, payload, domain.ReceiptSignatureLayeredStrict), domain.ReceiptSignatureLayeredStrict},
		{negotiatedRef, envelopeOf(negotiatedRef, "classic payload", domain.ReceiptSignatureNegotiated), domain.ReceiptSignatureNegotiated},
		{unsignedRef, envelopeOf(unsignedRef, "legacy payload", domain.ReceiptSignatureUnsigned), domain.ReceiptSignatureUnsigned},
	}
	for _, tc := range []struct {
		name string
		self *identity.Identity
		mode node.StoreMode
	}{
		{"author", author, node.StoreModeOwnOutgoing},
		{"recipient", reader, node.StoreModeIncoming},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := domain.PeerIdentityFromWire(tc.self.Address)
			cfg := storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner, Catalog: migrations.Catalog()}
			open := func() (*storage.Database, *MessageStoreAdapter) {
				t.Helper()
				db, err := storage.Open(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				store := testChatlogStore(db.Executor(), owner)
				return db, NewMessageStoreAdapter(NewChatlogGateway(store, owner), tc.self, nil, nil)
			}
			db, adapter := open()
			for _, row := range rows {
				if got := adapter.StoreMessage(t.Context(), row.stored, tc.mode); got != node.StoreInserted {
					t.Fatalf("StoreMessage(%s) = %v", row.ref.ID, got)
				}
			}
			var metadata string
			if err := db.Executor().QueryRowContext(ctx, "SELECT metadata FROM messages WHERE id=?", layeredRef.ID).Scan(&metadata); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(metadata, `"receipt_signature_policy":"layered_strict"`) {
				t.Fatalf("layered row metadata %q lacks its own policy key", metadata)
			}
			if _, err := db.Executor().ExecContext(ctx, "UPDATE messages SET body='damaged' WHERE id=?", layeredRef.ID); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			_, adapter = open()
			for _, row := range rows {
				if policy, err := adapter.ReceiptSignaturePolicy(t.Context(), row.ref); err != nil || policy != row.want {
					t.Fatalf("policy of %s after reopening = %v, %v; want %v", row.ref.ID, policy, err, row.want)
				}
			}
			if tc.mode != node.StoreModeOwnOutgoing {
				return
			}
			outbox, err := adapter.UndeliveredOutgoing()
			if err != nil || len(outbox) != len(rows) {
				t.Fatalf("reseeded outbox rows = %d, %v", len(outbox), err)
			}
			for _, entry := range outbox {
				for _, row := range rows {
					if entry.Envelope.ID == row.stored.ID && entry.Envelope.ReceiptSignature != row.want {
						t.Fatalf("reseeded policy of %s = %v, want %v", entry.Envelope.ID, entry.Envelope.ReceiptSignature, row.want)
					}
				}
			}
		})
	}
}
