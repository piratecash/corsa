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
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Exercise the ordinary outbox, real TCP sessions and SQLite on both sides.
// A delivered row alone cannot distinguish a datagram from a D4 retry.
func TestDMDatagramOutboxEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		optIn, legacyRelay, light, noRoute bool
	}{
		{name: "default_d4"},
		{name: "classic_return_via_d4", optIn: true},
		{name: "layered_via_older_relay", optIn: true, legacyRelay: true},
		{name: "light_default_d4", light: true},
		{name: "light_datagram_round_trip", optIn: true, light: true},
		{name: "light_no_datagram_route", optIn: true, light: true, noRoute: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var upstream string
			var relay *Service
			role := domain.NodeTypeFull
			if tc.light {
				role = domain.NodeTypeClient
				relay, _ = startD6Node(t, freeAddress(t), !tc.noRoute, nil, nil)
			} else if tc.legacyRelay {
				relay = startNodeWithoutFileDatagrams(t)
				if slices.Contains(declaredFrameDTypes(t, relay.welcomeFrame("challenge", "")), domain.DTypeDM) {
					t.Fatal("expected a transit node without a DM handler")
				}
			}
			if relay != nil {
				upstream = relay.cfg.ListenAddress
			}
			a, outbox := startDatagramEndpointOfType(t, upstream, role)
			if relay == nil {
				upstream = a.cfg.ListenAddress
			}
			b, inbox := startDatagramEndpointOfType(t, upstream, role)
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
				if !tc.noRoute {
					waitFor(t, 12*time.Second, "route for "+kind.String(), func() bool { return datagramReachableNow(t, src, peer, kind) })
				}
				// With datagrams disabled on the relay, reserve its second
				// lookup slot for the D4 fallback and in-stream receipt.
				if !tc.optIn || src == b && (relay == nil || tc.noRoute) {
					continue
				}
				if relay != nil {
					// Acquire the destination declaration from the live owner.
					if _, ok := src.d4ResolveKeys(t.Context(), domain.LayerKeyRequest{Network: src.LayerNetwork(), Peer: peer, Kind: domain.LayerKindMLKEM768}); !ok {
						t.Fatal("D4 key lookup")
					}
				}
				if err := src.SetDatagramPeers(kind, peer); err != nil {
					t.Fatal(err)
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
			if relay != nil {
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
			var wantAttempts, wantAccepted uint64
			if tc.optIn {
				wantAttempts = 1
				if !tc.noRoute {
					wantAccepted = 1
				}
			}
			attempts := a.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderDM.String()]
			if attempts.Attempts != wantAttempts {
				t.Fatalf("DM attempts %+v, want %d", attempts, wantAttempts)
			}
			if tc.noRoute && a.datagramSelectionStats()[domain.DTypeDM].NoRoute != 1 {
				t.Fatalf("expected fallback_no_route: %+v", attempts)
			}
			waitFor(t, 5*time.Second, "DM datagram counters", func() bool {
				accepted := b.datagramLayer().types.HandlerStats()[domain.DTypeDM.String()][domain.DatagramModeRouted.String()].Accepted
				return accepted == wantAccepted && a.datagramSelectionStats()[domain.DTypeDM].Queued == wantAccepted
			})
			if relay != nil && wantAccepted == 1 {
				waitFor(t, 5*time.Second, "transit of DM and signed receipt", func() bool {
					return receiptDatagramAttempts(b) == 1 && receiptDatagramCounts(a).Accepted == 1 && relay.datagramMetrics.Snapshot().Forwarded >= 2
				})
			} else if receiptDatagramAttempts(b) != 0 {
				t.Fatal("DM selection enabled receipt datagrams")
			}
			if tc.light {
				for _, client := range []*Service{a, b} {
					if !client.lightDHT() || client.cfg.EffectiveListenerEnabled() || client.CanForward() || client.localDatagramAdvertise().Transit {
						t.Fatal("expected an outbound-only Light endpoint")
					}
				}
				if stats := a.DHTStats(); stats.DeliveredDHT != 1-wantAccepted || stats.DeliveredDatagram != wantAccepted {
					t.Fatalf("unexpected Light delivery transport: %+v", stats)
				}
			}
		})
	}
}

// Send an authenticated frame to a client on the wrong last hop. The
// client's inbound gate must reject transit even when the relay ignores
// its capabilities. The sender's normal scheduler would never choose it.
func TestLightDatagramTransitRefusal(t *testing.T) {
	relay, dst := startD6RelayPair(t, true)
	client, _ := startD6Node(t, freeAddress(t), true, nil, nil, relay.cfg.ListenAddress, dst.cfg.ListenAddress)
	var writer *netcore.NetCore
	waitFor(t, 12*time.Second, "two connected full nodes", func() bool {
		relay.peerMu.RLock()
		writer = relay.provenPeerWriterLocked(domain.PeerIdentityFromWire(client.Address()), domain.CapMeshDatagramV1)
		relay.peerMu.RUnlock()
		return writer != nil && client.DHTStats().XORNeighbors == 2 && datagramReachableNow(t, client, domain.PeerIdentityFromWire(dst.Address()), domain.DTypeDM)
	})
	layer := relay.datagramLayer()
	builder, err := datagram.NewRoutedFrameBuilder(datagram.RoutedFrameBuilderConfig{
		Network: layer.network, LocalID: layer.localID, PrivateKey: relay.identity.PrivateKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := builder.Build(datagram.RoutedFrameOpts{
		Dst: domain.PeerIdentityFromWire(dst.Address()), DType: domain.DTypeDM, Class: domain.DatagramClassBulk,
		RoutePolicy: domain.RoutePolicyBest, Payload: []byte("opaque transit payload"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if writer.SendRaw([]byte(mustDatagramLine(t, frame))) != netcore.SendOK {
		t.Fatal("could not send transit frame to light client")
	}
	waitFor(t, 5*time.Second, "Light client rejects transit", func() bool {
		return client.datagramMetrics.Snapshot().DropsByReason[datagram.DropTransitGate.String()] == 1
	})
	if client.datagramMetrics.Snapshot().Forwarded != 0 {
		t.Fatal("Light client forwarded a datagram")
	}
}
