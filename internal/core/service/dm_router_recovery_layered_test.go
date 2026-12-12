package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// TestResendRetiresWhatItMustNotSendClassic: the classic re-send path
// retires an original it cannot or must not re-send — a layered one (never
// re-sent classic, whichever reader this node has) and a damaged one — with
// its task and its durable intent, so no pass re-activates it and spends a
// proof lookup on it.
func TestResendRetiresWhatItMustNotSendClassic(t *testing.T) {
	t.Parallel()
	network := domain.NetworkID("gazeta-devnet")
	for _, tc := range []struct {
		name string
		body func(t *testing.T, author, recipient *identity.Identity, id string) string
	}{
		{"layered original", func(t *testing.T, author, recipient *identity.Identity, id string) string {
			layerKey := func(owner *identity.Identity) domain.LayerPublicKey {
				key, err := owner.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, 1)
				if err != nil {
					t.Fatal(err)
				}
				return key
			}
			payload, err := directmsg.EncryptLayeredForMessage(author, domain.DMRecipient{
				Address:      domain.PeerIdentityFromWire(recipient.Address),
				BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
			}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "resend me"}, directmsg.LayeredMessageOpts{
				Network: network, MessageID: domain.MessageID(id),
				RecipientLayerKey: layerKey(recipient), AuthorLayerKey: layerKey(author),
			})
			if err != nil {
				t.Fatal(err)
			}
			return payload
		}},
		{"damaged own copy", func(*testing.T, *identity.Identity, *identity.Identity, string) string {
			return "not an envelope"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, client, id := newRecoveryRouter(t)
			recipient, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			peer := recipient.Address
			root := testUUID(0xD0)
			if err := client.chatLog.Append(context.Background(), "dm", domain.PeerIdentityFromWire(peer), chatlog.Entry{
				ID: root, Sender: id.Address, Recipient: peer,
				Body: tc.body(t, id, recipient, root), CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
			}); err != nil {
				t.Fatalf("append: %v", err)
			}
			admitTestResendIntent(t, client.chatLog, chatlog.ResendIntent{
				Root: root, OriginalID: root, Peer: peer,
				ReplacementID: testUUID(0xD1), CreatedAt: time.Now().UTC(),
			})
			ref := router.recovery.resendRef(peer, root)
			router.recovery.mu.Lock()
			router.recovery.pendingResends[ref] = recoveryResend{originalID: root, peer: peer, replacementID: testUUID(0xD1)}
			router.recovery.proofs[recoveryProofKey{peer: peer, scope: root}] = recoveryProofRequest{resolutionID: "r-local", granted: true}
			router.recovery.mu.Unlock()

			router.recovery.tryResend(ref)

			router.recovery.mu.Lock()
			_, queued := router.recovery.pendingResends[ref]
			router.recovery.mu.Unlock()
			_, intact, err := client.chatLog.ResendIntentByRoot(context.Background(), root)
			if err != nil {
				t.Fatal(err)
			}
			if queued || intact {
				t.Fatalf("after the attempt: queued=%v intent=%v, want both retired", queued, intact)
			}
		})
	}
}
