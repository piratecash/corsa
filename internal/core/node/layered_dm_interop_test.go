//go:build interop

package node

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layered_dm_interop_test.go runs a profile-1 direct message across the last
// release that predates the layer: as a relay between two nodes of this
// build, and as the recipient itself. The release runs under the isolation
// of release_interop_test.go.

const (
	// layeredDMReleaseProtocol and layeredDMRelease name the release these
	// checks were written against: the last one before lp1. was read.
	layeredDMReleaseProtocol = 31
	layeredDMRelease         = "2.6.72"
)

// layeredDMReleases is every binary of CORSA_INTEROP_BIN_V31, each of which
// must be the release these checks were written against.
func layeredDMReleases(t *testing.T) (networkFuse, []releaseUnderTest) {
	t.Helper()
	if os.Getenv(interopBinaryEnv(layeredDMReleaseProtocol)) == "" {
		t.Skip("set CORSA_INTEROP_BIN_V31 to the v" + layeredDMRelease + " node binary")
	}
	fuse := requireNetworkFuse(t)
	requireHeavyRunLock(t)
	var releases []releaseUnderTest
	for _, binary := range interopBinaries(t, layeredDMReleaseProtocol) {
		release := describeRelease(t, fuse, binary, layeredDMReleaseProtocol)
		if release.release != layeredDMRelease {
			t.Fatalf("release binary reports %s, want %s", release.release, layeredDMRelease)
		}
		releases = append(releases, release)
	}
	return fuse, releases
}

// TestLayeredDMAcrossReleasedRelay: two nodes of this build that reach each
// other only through the release exchange a layer key over key_material and a
// profile-1 message with its signed receipts; the author reads the message in
// its history after a restart.
func TestLayeredDMAcrossReleasedRelay(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			author, recipient := startLayeredDMNodesBehindRelease(t, fuse, release)
			authorID := domain.PeerIdentityFromWire(author.svc.Address())
			recipientID := domain.PeerIdentityFromWire(recipient.svc.Address())
			assertNoDirectContact(t, author.svc, recipientID, "before the layered DM")
			ref := deliverLayeredDM(t, author, recipient)
			if queued := author.svc.datagramMetrics.LocalSendersSnapshot().BySender["key_material"].Queued; queued == 0 {
				t.Fatal("the layer key did not come over key_material")
			}
			assertNoDirectContact(t, author.svc, recipientID, "after the layered DM and its receipts")
			assertNoDirectContact(t, recipient.svc, authorID, "after the layered DM and its receipts")
			requireLayeredHistoryAfterRestart(t, author, ref)
		})
	}
}

// startLayeredDMNodesBehindRelease starts the release as the only peer of two
// nodes of this build, and waits until each routes to the other through it.
func startLayeredDMNodesBehindRelease(t *testing.T, fuse networkFuse, release releaseUnderTest) (*layeredDMNode, *layeredDMNode) {
	t.Helper()
	authorAddress, recipientAddress := freeAddress(t), freeAddress(t)
	relay := startReleasedNode(t, fuse, release, authorAddress)
	start := func(listen string) *layeredDMNode {
		cfg := restartableNodeConfigOn(t.TempDir(), listen)
		cfg.BootstrapPeers = []string{string(relay.listen)}
		cfg.ConnectOnly = string(relay.listen)
		cfg.EnableDatagramV1 = true
		return startLayeredDMNode(t, cfg, nil)
	}
	author, recipient := start(authorAddress), start(recipientAddress)
	relayID := relay.peerIdentity()
	waitForConditionMsg(t, 40*time.Second, "the nodes never routed to each other through the release", func() bool {
		for _, pair := range [][2]*Service{{author.svc, recipient.svc}, {recipient.svc, author.svc}} {
			route := pair[0].RoutingSnapshot().BestRoute(domain.PeerIdentityFromWire(pair[1].Address()))
			if route == nil || route.NextHop != relayID || route.Hops != 2 {
				return false
			}
		}
		return true
	})
	return author, recipient
}

// TestLayeredDMToReleasedRecipient pins what the release does with a
// profile-1 message addressed to it. It declares no key_material, so no key
// can be fetched from it; sealed anyway, to a key derived from its test
// identity, the message is stored as one it cannot read and answered with an
// unsigned delivered, which this build refuses for a layered_strict message:
// the delivery stays pending and keeps its retry.
//
// The only connection between the two is the release's own outbound session
// when the message is sent. Over a connection the author dialled the release
// would also sign its delivered
// (TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered).
//
// No decrypt_failed is awaited: the notice is sent by the application's
// decrypt recovery, which a released corsa-node does not run, so only a
// released application tells the author — without the outcome field, which
// this build decodes as Absent (TestDecryptFailedPayloadCarriesTheLayerOutcome,
// TestDecryptFailedNeverResendsALayeredOriginalAsClassic).
func TestLayeredDMToReleasedRecipient(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			logPath := captureNodeLog(t)
			address := freeAddress(t)
			old := startReleasedNode(t, fuse, release, address)
			author, stop := startTestNodeWithSetup(t, config.Node{
				ListenAddress: address, BootstrapPeers: []string{string(old.listen)},
				ConnectOnly: string(old.listen), Type: config.NodeTypeFull, EnableDatagramV1: true,
			}, nil)
			t.Cleanup(stop)
			waitForConditionMsg(t, 40*time.Second, "no proved session with the release", func() bool {
				return author.SessionKindStats().OutboundV2 > 0
			})

			awaitReleasedSessionsWith(t, old, author, releasedSessionOutboundOnly)

			recipientKey := layerKeyForTest(t, old.keys)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			if _, err := author.RequestLayerKey(ctx, old.peerIdentity(), announcementOf(recipientKey)); !errors.Is(err, ErrLayerKeyNotReceived) {
				t.Fatalf("RequestLayerKey from the release = %v, want ErrLayerKeyNotReceived", err)
			}

			ref := sendLayeredDM(t, author, old.keys, recipientKey)
			waitForConditionMsg(t, 15*time.Second, "the release did not store the layered DM", func() bool {
				return releasedNodeHolds(t, old, ref)
			})
			waitForConditionMsg(t, 15*time.Second, "the release did not answer the layered DM with delivered", func() bool {
				return receiptInLog(logPath, func(record receiptLogRecord) bool {
					return receiptArrivalLogged(record.Message) && record.MessageID == ref.ID &&
						record.Recipient == ref.Sender && record.Status == protocol.ReceiptStatusDelivered
				})
			})
			for _, receipt := range author.fetchDeliveryReceiptsFrame(author.Address()).Receipts {
				if receipt.MessageID == ref.ID {
					t.Fatalf("the release's unsigned %s was accepted for a layered_strict message", receipt.Status)
				}
			}
			author.deliveryMu.RLock()
			pending := author.awaitingDelivered[author.ownMessageIdentity(protocol.MessageID(ref.ID), ref.Recipient)] != nil
			author.deliveryMu.RUnlock()
			if !pending {
				t.Fatal("the release's unsigned delivered ended the delivery retry of a layered_strict message")
			}
		})
	}
}

// TestLayeredDMToReleasedRecipientSettlesNoSignedReceipt: the release
// answers a profile-1 message, and every re-sent copy of it, with unsigned
// delivered receipts over its proved sessions (TestLayeredDMToReleasedRecipient),
// and the author counts them on its delivery clock. Counted across a day,
// they settle the message undeliverable(no_signed_receipt) in the author's
// real chatlog, stop its delivery and announce it. The clock is the author's
// alone — copies the release sends within one reading of it count once — and
// the re-sends are the author's own retries, pulled forward.
//
// The only connection between the two is the release's own outbound session
// when the message is sent. That is the condition under which the release
// does not sign: over a connection the author dialled it signs every
// delivered it sends, readable or not, and the limit is never reached
// (TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered).
func TestLayeredDMToReleasedRecipientSettlesNoSignedReceipt(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			address := freeAddress(t)
			old := startReleasedNode(t, fuse, release, address)
			clock := &fakeDeliveryClock{now: time.Now().UTC()}
			bus := ebus.New()
			undeliverable := make(chan ebus.MessageUndeliverable, 1)
			bus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) { undeliverable <- event })
			authorID := mustGenerateIdentity(t)
			store := newChatlogBackedStore(t, domain.PeerIdentityFromWire(authorID.Address))
			author, stop := startTestNodeAs(t, config.Node{
				ListenAddress: address, BootstrapPeers: []string{string(old.listen)},
				ConnectOnly: string(old.listen), Type: config.NodeTypeFull, EnableDatagramV1: true,
			}, authorID, func(svc *Service) {
				svc.eventBus = bus
				svc.deliveryClock = clock.Now
				svc.RegisterMessageStore(store)
			})
			t.Cleanup(stop)
			waitForConditionMsg(t, 40*time.Second, "no proved session with the release", func() bool {
				return author.SessionKindStats().OutboundV2 > 0
			})

			awaitReleasedSessionsWith(t, old, author, releasedSessionOutboundOnly)

			// The release has no key to give (TestLayeredDMToReleasedRecipient),
			// so the message is sealed to one derived from its test identity.
			recipientKey := layerKeyForTest(t, old.keys)
			ref := sendLayeredDM(t, author, old.keys, recipientKey)
			first := clock.Now()
			counted := func() int64 {
				var count int64
				err := store.database.Executor().QueryRowContext(t.Context(),
					`SELECT COALESCE(json_extract(metadata, '$.unsigned_delivered_count'), 0) FROM messages WHERE id = ?`, ref.ID).Scan(&count)
				if err != nil {
					t.Fatalf("read the tally: %v", err)
				}
				return count
			}
			waitForConditionMsg(t, 15*time.Second, "the release did not answer the layered DM", func() bool {
				return counted() == 1
			})
			for i, at := range []time.Time{first.Add(12 * time.Hour), first.Add(24 * time.Hour)} {
				clock.set(at)
				// Each pass is an hour of wall time later than the last, so
				// the retry the previous pass re-armed is due again: the
				// same re-send the schedule makes, pulled forward.
				author.retryDueDeliveries(time.Now().Add(time.Duration(i+1) * time.Hour))
				waitForConditionMsg(t, 15*time.Second, "the release's answer to the re-sent copy was not counted", func() bool {
					return counted() >= int64(i+2)
				})
			}

			select {
			case event := <-undeliverable:
				if event.Ref != ref || event.Reason != domain.UndeliverableNoSignedReceipt {
					t.Fatalf("announced %+v", event)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("the message was never settled no_signed_receipt")
			}
			entry, found, err := store.store.EntryByRef(t.Context(), ref)
			if err != nil || !found {
				t.Fatalf("read the settled row: found=%v %v", found, err)
			}
			reason, stored, err := chatlog.UndeliverableReasonFromMetadata(entry.Metadata)
			if entry.DeliveryStatus != domain.DeliveryStatusUndeliverable || !stored || err != nil || reason != domain.UndeliverableNoSignedReceipt {
				t.Fatalf("row %s, reason %v (stored %v, %v)", entry.DeliveryStatus, reason, stored, err)
			}
			author.deliveryMu.RLock()
			_, retrying := author.awaitingDelivered[author.ownMessageIdentity(protocol.MessageID(ref.ID), ref.Recipient)]
			author.deliveryMu.RUnlock()
			if retrying {
				t.Fatal("the settled message is still being delivered")
			}
		})
	}
}

// TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered pins
// the release's other answer to a profile-1 message it cannot read. For every
// direct message addressed to it that it stores — a re-sent copy included —
// the release signs a delivered receipt without opening the message and
// sends it straight to the author over the author's proved session that
// offers signed_direct_delivery_v1 and mesh_relay_v1, when that session is
// the only one. Measured here over a connection the author dialled; the
// release cannot dial the author at all. The signature says the node stored
// the message, not that anybody read it, and this build accepts it for a
// layered_strict message: the delivery ends as delivered although the
// recipient cannot read the message, and the limit on unsigned receipts
// never applies.
func TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			old := startReleasedNode(t, fuse, release, freeAddress(t))
			undeliverable := make(chan ebus.MessageUndeliverable, 1)
			bus := ebus.New()
			bus.Subscribe(ebus.TopicMessageUndeliverable, func(event ebus.MessageUndeliverable) { undeliverable <- event })
			authorID := mustGenerateIdentity(t)
			store := newChatlogBackedStore(t, domain.PeerIdentityFromWire(authorID.Address))
			author, stop := startTestNodeAs(t, config.Node{
				ListenAddress: freeAddress(t), BootstrapPeers: []string{string(old.listen)},
				ConnectOnly: string(old.listen), Type: config.NodeTypeFull, EnableDatagramV1: true,
			}, authorID, func(svc *Service) {
				svc.eventBus = bus
				svc.RegisterMessageStore(store)
			})
			t.Cleanup(stop)
			waitForConditionMsg(t, 40*time.Second, "no proved session with the release", func() bool {
				return author.SessionKindStats().OutboundV2 > 0
			})
			awaitReleasedSessionsWith(t, old, author, releasedSessionInboundOnly)

			ref := sendLayeredDM(t, author, old.keys, layerKeyForTest(t, old.keys))
			var signed protocol.ReceiptFrame
			waitForConditionMsg(t, 15*time.Second, "the release's signed delivered was not accepted", func() bool {
				for _, receipt := range author.fetchDeliveryReceiptsFrame(author.Address()).Receipts {
					if receipt.MessageID == ref.ID {
						signed = receipt
						return true
					}
				}
				return false
			})
			if signed.Status != protocol.ReceiptStatusDelivered || signed.Signature == "" || signed.Sender != ref.Recipient {
				t.Fatalf("accepted receipt %+v, want delivered signed by the release", signed)
			}
			if !releasedNodeHolds(t, old, ref) {
				t.Fatal("the release signed delivered for a message it does not hold")
			}
			author.deliveryMu.RLock()
			_, retrying := author.awaitingDelivered[author.ownMessageIdentity(protocol.MessageID(ref.ID), ref.Recipient)]
			author.deliveryMu.RUnlock()
			if retrying {
				t.Fatal("the signed delivered did not end the delivery retry")
			}
			select {
			case event := <-undeliverable:
				t.Fatalf("a message confirmed by a signed receipt was settled %+v", event)
			default:
			}
		})
	}
}

// releasedSessions is which sessions the release holds with one peer.
type releasedSessions struct {
	inbound, outbound bool
}

// releasedSessionOutboundOnly: the release dialled the peer, and the peer's
// own connection to it, if it made one, is gone.
func releasedSessionOutboundOnly(s releasedSessions) bool { return s.outbound && !s.inbound }

// releasedSessionInboundOnly: the peer dialled the release, and the release
// holds no session of its own with it.
func releasedSessionInboundOnly(s releasedSessions) bool { return s.inbound && !s.outbound }

// awaitReleasedSessionsWith waits until the release's own view of its
// sessions with peer, read over its RPC, satisfies want. Which sessions the
// release holds decides whether it signs a delivered receipt
// (TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered), so
// the release is asked rather than the author.
func awaitReleasedSessionsWith(t *testing.T, old *releasedNode, peer *Service, want func(releasedSessions) bool) {
	t.Helper()
	id := peer.Address()
	waitForConditionMsg(t, 40*time.Second, "the release never held the sessions with the author the check needs", func() bool {
		raw, err := old.rpc("fetchPeerHealth", nil)
		var reply protocol.Frame
		if err != nil || json.Unmarshal(raw, &reply) != nil {
			return false
		}
		var held releasedSessions
		for _, health := range reply.PeerHealth {
			if !health.Connected || health.PeerID != id {
				continue
			}
			switch domain.PeerDirection(health.Direction) {
			case domain.PeerDirectionInbound:
				held.inbound = true
			case domain.PeerDirectionOutbound:
				held.outbound = true
			}
		}
		return want(held)
	})
}

// receiptArrivalLogged reports whether message is the line this build logs
// for a receipt arriving over a session — pushed or relayed, on a session it
// dialled or accepted: the release has both kinds of session with the author.
func receiptArrivalLogged(message string) bool {
	return strings.HasPrefix(message, "received pushed delivery receipt") || strings.HasPrefix(message, "received relay_delivery_receipt")
}

// releasedNodeHolds reports whether the release stores ref, read over its
// RPC; a failed read is "not yet", so a caller waiting on it waits.
func releasedNodeHolds(t *testing.T, old *releasedNode, ref domain.MessageRef) bool {
	t.Helper()
	raw, err := old.rpc("fetchMessages", map[string]any{"topic": ref.Topic})
	var reply protocol.Frame
	if err != nil || json.Unmarshal(raw, &reply) != nil {
		return false
	}
	for _, message := range reply.Messages {
		if message.ID == ref.ID && message.Sender == ref.Sender && message.Recipient == ref.Recipient {
			return true
		}
	}
	return false
}
