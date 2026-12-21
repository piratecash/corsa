package node

import (
	"slices"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Exercise the ordinary outbox, real TCP sessions and SQLite on both sides.
// A delivered row alone cannot distinguish a datagram from a D4 retry.
func TestDMDatagramOutboxEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name         string
		optIn, relay bool
	}{
		{name: "default_d4"},
		{name: "classic_return_via_d4", optIn: true},
		{name: "layered_via_older_relay", optIn: true, relay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var upstream string
			var relay *Service
			if tc.relay {
				relay = startNodeWithoutFileDatagrams(t)
				upstream = relay.cfg.ListenAddress
				if slices.Contains(declaredFrameDTypes(t, relay.welcomeFrame("challenge", "")), domain.DTypeDM) {
					t.Fatal("expected a transit node without a DM handler")
				}
			}
			a, outbox := startReceiptDatagramEndpoint(t, upstream)
			if relay == nil {
				upstream = a.cfg.ListenAddress
			}
			b, inbox := startReceiptDatagramEndpoint(t, upstream)
			if relay != nil {
				// Datagram reachability only covers the first hop. Both
				// D4 links must be live before the first key lookup.
				middle := domain.PeerIdentityFromWire(relay.Address())
				waitFor(t, 12*time.Second, "bidirectional D4 links", func() bool {
					for _, end := range []*Service{a, b} {
						id := domain.PeerIdentityFromWire(end.Address())
						if end.d2Select(domain.PeerIdentity{}, middle, domain.PeerIdentity{}, true).id != middle ||
							relay.d2Select(domain.PeerIdentity{}, id, domain.PeerIdentity{}, true).id != id {
							return false
						}
					}
					return true
				})
			}
			for _, pair := range [][2]*Service{{a, b}, {b, a}} {
				src, dst := pair[0], pair[1]
				addLocalContact(t, src, dst.identity)
				peer := domain.PeerIdentityFromWire(dst.Address())
				kind := domain.DTypeDM
				if src == b {
					kind = domain.DTypeDeliveryReceipt
				}
				waitFor(t, 12*time.Second, "route for "+kind.String(), func() bool { return datagramReachableNow(t, src, peer, kind) })
				if tc.relay {
					// Acquire the destination declaration from the live owner.
					if _, ok := src.d4ResolveKeys(t.Context(), domain.LayerKeyRequest{Network: src.LayerNetwork(), Peer: peer, Kind: domain.LayerKindMLKEM768}); !ok {
						t.Fatal("D4 key lookup")
					}
				}
				if tc.optIn && (src == a || tc.relay) {
					if err := src.SetDatagramPeers(kind, peer); err != nil {
						t.Fatal(err)
					}
				}
			}
			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC().Truncate(time.Second)
			ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: a.Address(), Recipient: b.Address()}
			const text = "one sealed message"
			var wire string
			if tc.relay {
				wire = sealLayeredDMForTest(t, a.identity, b.identity, ref, text, at)
			} else {
				wire, err = directmsg.EncryptForMessageWithSignedReceipts(a.identity, domain.DMRecipient{
					Address: domain.PeerIdentityFromWire(b.Address()), BoxKeyBase64: identity.BoxPublicKeyBase64(b.identity.BoxPublicKey),
				}, domain.OutgoingDM{Body: text, CreatedAt: domain.TimeOf(at)}, ref.Topic, ref.ID, true)
				if err != nil {
					t.Fatal(err)
				}
			}
			msg := incomingMessage{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient, Flag: protocol.MessageFlagImmutable, CreatedAt: at, Body: wire}
			if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
				t.Fatalf("send: %v %s", ok, code)
			}
			waitFor(t, 15*time.Second, "signed receipt settles original retry", func() bool {
				row, ok, err := outbox.store.EntryByRef(t.Context(), ref)
				if err != nil {
					t.Fatal(err)
				}
				a.deliveryMu.RLock()
				defer a.deliveryMu.RUnlock()
				return ok && row.DeliveryStatus == chatlog.StatusDelivered && a.awaitingDelivered[messageIdentity{MessageID: id, Sender: a.Address(), Recipient: b.Address()}] == nil
			})
			row, ok, err := inbox.store.EntryByRef(t.Context(), ref)
			if !ok || err != nil {
				t.Fatalf("inbox: %v %v", ok, err)
			}
			// This node fixture saves the wire body before Desktop's history conversion.
			if row.Body != wire {
				t.Fatal("delivery changed the original signed envelope")
			}
			h, _, err := b.envelopeReader.OpenHistorySource(b.identity, ref, identity.PublicKeyBase64(a.identity.PublicKey), row.Body)
			if err != nil || h.Message == nil || h.Message.Body != text {
				t.Fatalf("recipient history: %v", err)
			}
			var want uint64
			if tc.optIn {
				want = 1
			}
			attempts := a.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderDM.String()]
			accepted := b.datagramLayer().types.HandlerStats()[domain.DTypeDM.String()][domain.DatagramModeRouted.String()].Accepted
			if attempts.Attempts != want || accepted != want || a.datagramSelectionStats()[domain.DTypeDM].Queued != want {
				t.Fatalf("DM attempts %+v, accepted %d, want %d", attempts, accepted, want)
			}
			if tc.relay {
				if receiptDatagramAttempts(b) != 1 || relay.datagramMetrics.Snapshot().Forwarded < 2 {
					t.Fatal("expected transit of DM and signed receipt")
				}
			} else if receiptDatagramAttempts(b) != 0 {
				t.Fatal("DM selection enabled receipt datagrams")
			}
		})
	}
}
