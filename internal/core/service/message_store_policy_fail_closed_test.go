package service

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

func policyAdapterForTest(t *testing.T) (*MessageStoreAdapter, *chatlog.Store, *identity.Identity) {
	t.Helper()
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	owner := domain.PeerIdentityFromWire(author.Address)
	db, err := storage.Open(context.Background(), storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner, Catalog: migrations.Catalog()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := testChatlogStore(db.Executor(), owner)
	return NewMessageStoreAdapter(NewChatlogGateway(store, owner), author, nil, nil), store, author
}

// TestStoreRefusesADMWithoutAPolicy: a dm-v1 row is stored with exactly the
// policy its envelope states. An envelope that states none, or a value that
// is not a policy, is not written down as unsigned — that would be a weaker
// policy than the message may have been sent under — and stays with the
// sender instead.
func TestStoreRefusesADMWithoutAPolicy(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		policy domain.ReceiptSignaturePolicy
		want   node.StoreResult
	}{
		"no policy":       {0, node.StoreDeferred},
		"not a policy":    {domain.ReceiptSignaturePolicy(9), node.StoreDeferred},
		"explicit legacy": {domain.ReceiptSignatureUnsigned, node.StoreInserted},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, store, author := policyAdapterForTest(t)
			recipient, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			body, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{
				Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
			}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "policy"})
			if err != nil {
				t.Fatal(err)
			}
			envelope := protocol.Envelope{ID: id, Topic: "dm", Sender: author.Address, Recipient: recipient.Address,
				Flag: protocol.MessageFlagSenderDelete, CreatedAt: time.Now().UTC(), Payload: []byte(body), ReceiptSignature: tc.policy}
			if got := adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != tc.want {
				t.Fatalf("StoreMessage = %v, want %v", got, tc.want)
			}
			_, found, err := store.EntryByRef(context.Background(), domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address, Recipient: recipient.Address})
			if err != nil || found != (tc.want == node.StoreInserted) {
				t.Fatalf("row found=%v err=%v", found, err)
			}
		})
	}
}

// TestUnreadablePolicyMetadataReseedsAsLost: an outbox row whose policy
// metadata does not parse comes back with no policy, not as unsigned, so
// the node takes the envelope's own answer — and, when the envelope says
// nothing, keeps refusing unsigned receipts.
func TestUnreadablePolicyMetadataReseedsAsLost(t *testing.T) {
	t.Parallel()
	if got := reseededReceiptSignature(chatlog.Entry{ID: "row", Metadata: `{"receipt_signature_policy":"sideways"}`}); got.Valid() {
		t.Fatalf("unreadable policy metadata reseeded as %s; want no policy", got)
	}
}
