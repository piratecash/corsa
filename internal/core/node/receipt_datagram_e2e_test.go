package node

import (
	"context"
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

// Use the same SQLite transitions as the desktop adapter. The ordinary
// chatlogBackedStore only persists messages and stubs the status update.
type receiptDatagramStore struct {
	*chatlogBackedStore
}

func (s *receiptDatagramStore) UpdateDeliveryStatus(ctx context.Context, r protocol.DeliveryReceipt) bool {
	ref := domain.MessageRef{Topic: "dm", ID: string(r.MessageID), Sender: r.Recipient, Recipient: r.Sender}
	updated, err := s.store.UpdateStatusRef(ctx, ref, domain.DeliveryStatus(r.Status))
	return err == nil && updated
}

func (s *receiptDatagramStore) MarkSeenConfirmedRef(ref domain.MessageRef) error {
	return s.store.MarkSeenConfirmedRef(s.t.Context(), ref)
}

func (s *receiptDatagramStore) UnconfirmedSeen() ([]protocol.DeliveryReceipt, error) {
	rows, err := s.store.UnconfirmedSeen(s.t.Context(), s.self, time.Time{})
	var out []protocol.DeliveryReceipt
	for _, row := range rows {
		out = append(out, protocol.DeliveryReceipt{MessageID: protocol.MessageID(row.ID), Sender: row.Recipient, Recipient: row.Sender, Status: protocol.ReceiptStatusSeen})
	}
	return out, err
}

func startReceiptDatagramEndpoint(t *testing.T, upstream string) (*Service, *receiptDatagramStore) {
	t.Helper()
	return startDatagramEndpointOfType(t, upstream, domain.NodeTypeFull)
}

func startDatagramEndpointOfType(t *testing.T, upstream string, role domain.NodeType) (*Service, *receiptDatagramStore) {
	t.Helper()
	cfg, keys := readyTestInputs(t)
	cfg.Type = role
	cfg.ListenAddress = freeAddress(t)
	cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, !role.IsClient(), true
	if upstream != "" {
		cfg.ConnectOnly = upstream
		cfg.BootstrapPeers = []string{upstream}
	}
	s, err := NewDHTService(deriveTestAdvertisePort(cfg), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	if upstream == "" {
		s.connManager.config.MaxSlotsFn = func() int { return 0 }
	}
	db := &receiptDatagramStore{newChatlogBackedStore(t, domain.PeerIdentityFromWire(s.Address()))}
	s.RegisterMessageStore(db)
	s.seenAckJournal = db
	ctx, cancel := context.WithCancel(t.Context())
	_, stop := startTestService(t, ctx, cancel, s)
	t.Cleanup(stop)
	return s, db
}

func receiptDatagramCounts(s *Service) datagram.HandlerCounts {
	return s.datagramLayer().types.HandlerStats()[domain.DTypeDeliveryReceipt.String()][domain.DatagramModeRouted.String()]
}

func receiptDatagramAttempts(s *Service) uint64 {
	return s.datagramMetrics.LocalSendersSnapshot().BySender[datagram.LocalSenderDeliveryReceipt.String()].Attempts
}

func TestReceiptDatagramEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		relayed, sendSeen, sendAck bool
	}{
		{name: "direct_default"},
		{name: "direct_new_seen", sendSeen: true},
		{name: "direct_both_selected", sendSeen: true, sendAck: true},
		{name: "relay_without_handler", relayed: true, sendSeen: true, sendAck: true},
		{name: "relay_default_ack", relayed: true, sendSeen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var relay *Service
			if tc.relayed {
				relay = startNodeWithoutFileDatagrams(t)
				if slices.Contains(declaredFrameDTypes(t, relay.welcomeFrame("challenge", "")), domain.DTypeDeliveryReceipt) {
					t.Fatal("relay must not advertise receipt support")
				}
			}
			checkReceiptDatagramExchange(t, relay, tc.sendSeen, tc.sendAck)
		})
	}
}

func checkReceiptDatagramExchange(t *testing.T, relay *Service, sendSeen, sendAck bool) {
	t.Helper()
	ctx := t.Context()
	var upstream string
	if relay != nil {
		upstream = relay.cfg.ListenAddress
	}
	author, outbox := startReceiptDatagramEndpoint(t, upstream)
	if relay == nil {
		upstream = author.cfg.ListenAddress
	}
	reader, inbox := startReceiptDatagramEndpoint(t, upstream)
	for _, pair := range [][2]*Service{{author, reader}, {reader, author}} {
		local, peer := pair[0], pair[1]
		addLocalContact(t, local, peer.identity)
		dst := domain.PeerIdentityFromWire(peer.Address())
		if relay != nil {
			record, _ := peer.SelfIdentityRecord()
			network := local.datagramLayer().network
			body, err := protocol.VerifyIdentityRecord(record, network, dst)
			if err != nil || !slices.Contains(body.DTypes.Types(), domain.DTypeDeliveryReceipt) {
				t.Fatalf("receipt support missing from verified record: %v", err)
			}
			if _, err := local.adoptLiveLayerRecord(network, record, body, time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		waitFor(t, 12*time.Second, "receipt route", func() bool {
			return datagramReachableNow(t, local, dst, domain.DTypeDeliveryReceipt)
		})
	}

	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: reader.Address()}
	wire := sealLayeredDMForTest(t, author.identity, reader.identity, ref, "receipt via relay", at)
	// Select only when a case requires it. This exercises the production
	// receipt sender, including per-peer support from handshake or identity.
	if sendSeen {
		if err := reader.SetDatagramPeers(domain.DTypeDeliveryReceipt, domain.PeerIdentityFromWire(author.Address())); err != nil {
			t.Fatal(err)
		}
	}
	if sendAck {
		if err := author.SetDatagramPeers(domain.DTypeDeliveryReceipt, domain.PeerIdentityFromWire(reader.Address())); err != nil {
			t.Fatal(err)
		}
	}
	env := protocol.Envelope{Topic: ref.Topic, ID: id, Sender: ref.Sender, Recipient: ref.Recipient, Flag: protocol.MessageFlagSenderDelete,
		Payload: []byte(wire), CreatedAt: at, ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
	wantStatus := func(status domain.DeliveryStatus, pending bool) {
		t.Helper()
		waitFor(t, 5*time.Second, "chatlog and retry "+string(status), func() bool {
			row, ok, err := outbox.store.EntryByRef(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			author.deliveryMu.RLock()
			defer author.deliveryMu.RUnlock()
			return ok && row.DeliveryStatus == status && (author.awaitingDelivered[messageIdentityOf(env)] != nil) == pending
		})
	}
	delivered := protocol.DeliveryReceipt{MessageID: id, Sender: reader.Address(), Recipient: author.Address(), Status: protocol.ReceiptStatusDelivered, DeliveredAt: at, NegotiatedSignature: true}
	msg := incomingMessage{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient, Flag: env.Flag, CreatedAt: at, Body: wire}
	var forwarded uint64
	if relay == nil {
		if ok, _, code := author.storeIncomingMessage(ctx, msg, true); !ok || code != "" {
			t.Fatalf("send: %v %s", ok, code)
		}
	} else {
		// Seed a received DM without also getting an automatic D4
		// receipt. The reader retains only its encrypted local history.
		if outbox.StoreMessage(ctx, env, StoreModeOwnOutgoing) != StoreInserted {
			t.Fatal("outbox insert failed")
		}
		history, _, err := reader.envelopeReader.OpenHistorySource(reader.identity, ref, identity.PublicKeyBase64(author.identity.PublicKey), wire)
		if err != nil {
			t.Fatal(err)
		}
		local, err := directmsg.SealLocalHistory(reader.identity, ref, history)
		if err != nil {
			t.Fatal(err)
		}
		stored := env
		stored.Payload = []byte(local)
		if inbox.StoreMessage(ctx, stored, StoreModeIncoming) != StoreInserted {
			t.Fatal("inbox insert failed")
		}
		author.deliveryMu.Lock()
		author.registerAwaitingDeliveredLocked(env, time.Now(), false)
		author.deliveryMu.Unlock()
		forwarded = relay.datagramMetrics.Snapshot().Forwarded
		checkWrongReceiptEnvelope(t, author, reader, ref, delivered)
		wantStatus(chatlog.StatusSent, true)
		receipt, ok := reader.prepareOwnDeliveryReceipt(ctx, delivered, true)
		if !ok {
			t.Fatal("sign delivered")
		}
		reader.distributeReceipt(receipt)
	}
	wantStatus(chatlog.StatusDelivered, false)

	seen := delivered
	seen.Status = protocol.ReceiptStatusSeen
	seen, ok := reader.prepareOwnDeliveryReceipt(ctx, seen, true)
	if !ok {
		t.Fatal("sign seen")
	}
	if updated, err := inbox.store.UpdateStatusRef(ctx, ref, chatlog.StatusSeen); err != nil || !updated {
		t.Fatalf("mark locally seen: %v, %v", updated, err)
	}
	reader.deliveryMu.Lock()
	reader.registerAwaitingSeenAckLocked(seen, time.Now())
	reader.deliveryMu.Unlock()
	wantAck := func() {
		t.Helper()
		waitFor(t, 5*time.Second, "seen_ack committed", func() bool {
			reader.deliveryMu.RLock()
			defer reader.deliveryMu.RUnlock()
			return reader.awaitingSeenAck[messageIdentityOf(env)] == nil
		})
		if rows, err := inbox.UnconfirmedSeen(); err != nil || len(rows) != 0 {
			t.Fatalf("pending durable seen: %d, %v", len(rows), err)
		}
	}
	if rows, err := inbox.UnconfirmedSeen(); err != nil || len(rows) != 1 {
		t.Fatalf("before confirmation: %d, %v", len(rows), err)
	}
	reader.distributeReceipt(seen)
	wantStatus(chatlog.StatusSeen, false)
	wantAck()
	if sendAck {
		waitFor(t, 5*time.Second, "selected seen_ack", func() bool {
			return receiptDatagramAttempts(author) == 1 && receiptDatagramCounts(reader).Accepted == 1
		})
	} else if receiptDatagramAttempts(author) != 0 || receiptDatagramCounts(reader).Calls != 0 {
		t.Fatal("ordinary ack unexpectedly used a datagram")
	}
	if sendSeen {
		// In the relayed fixture the original delivered was also selected.
		// A real D4 delivery, however, must reply on its own stream.
		n := uint64(1)
		if relay != nil {
			n++
		}
		waitFor(t, 5*time.Second, "selected receipt datagrams", func() bool {
			return receiptDatagramCounts(author).Accepted == n
		})
	}
	if relay == nil && sendSeen {
		// D4 already confirmed delivery. A later datagram for that
		// status is a duplicate, even if it arrives after seen.
		receipt, ok := reader.prepareOwnDeliveryReceipt(ctx, delivered, true)
		if !ok {
			t.Fatal("sign delivered")
		}
		reader.distributeReceipt(receipt)
		waitFor(t, 5*time.Second, "delivered deduplicated across transports", func() bool {
			return receiptDatagramCounts(author).Accepted == 2
		})
		wantStatus(chatlog.StatusSeen, false)
	}
	if relay == nil && sendAck {
		// Model an ACK dropped after queueing. Both selections are still
		// active. A repeated DM, the scheduled seen, and the reply to its
		// duplicate must all use the ordinary path, not the lost route.
		before := receiptDatagramAttempts(reader)
		msg.receiptPolicy = domain.ReceiptSignatureLayeredStrict
		reader.resendDeliveryReceipt(ctx, msg)
		ack, ok := author.prepareOwnDeliveryReceipt(ctx, protocol.DeliveryReceipt{
			MessageID: id, Sender: author.Address(), Recipient: reader.Address(), Status: protocol.ReceiptStatusSeenAck, DeliveredAt: at,
		}, true)
		if !ok || !reader.receiptAlreadySeen(ack) {
			t.Fatal("expected a signed ACK in the dedup set")
		}
		reader.deliveryMu.Lock()
		reader.seenReceipts.Delete(receiptKeyOf(ack))
		reader.registerAwaitingSeenAckLocked(seen, time.Now().Add(-time.Hour))
		reader.deliveryMu.Unlock()
		wantAck()
		if receiptDatagramAttempts(reader) != before || receiptDatagramAttempts(author) != 1 {
			t.Fatal("a receipt retry used the silently lost datagram path")
		}
	}
	if !sendSeen && receiptDatagramAttempts(reader) != 0 {
		t.Fatal("ordinary sends used receipt datagrams")
	}
	if relay != nil {
		n := uint64(3) // refused envelope, delivered, seen
		if sendAck {
			n++
		}
		if got := relay.datagramMetrics.Snapshot().Forwarded - forwarded; got < n {
			t.Fatalf("relay forwarded %d datagrams, want at least %d", got, n)
		}
	}
}

func checkWrongReceiptEnvelope(t *testing.T, author, reader *Service, ref domain.MessageRef, delivered protocol.DeliveryReceipt) {
	t.Helper()
	// A genuine receipt by the correct reader for a different envelope
	// with this exact reference must leave the retry and SQLite untouched.
	other := sealLayeredDMForTest(t, author.identity, reader.identity, ref, "other envelope", delivered.DeliveredAt)
	fp, err := author.layeredReceiptEnvelope(ref, other)
	if err != nil {
		t.Fatal(err)
	}
	wrong := delivered
	wrong.EnvelopeFingerprint = fp.fingerprint
	layer := reader.datagramLayer()
	frame := newServiceDatagram(t, reader, domain.PeerIdentityFromWire(author.Address()), domain.DTypeDeliveryReceipt, domain.RoutePolicyBest)
	frame.Payload, err = protocol.SealReceiptDatagram(layer.network, reader.identity, identity.BoxPublicKeyBase64(author.identity.BoxPublicKey), wrong)
	if err != nil {
		t.Fatal(err)
	}
	frame, err = protocol.SignDatagram(frame, layer.network, reader.identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	if result := layer.pipeline.SendLocal(t.Context(), datagram.LocalSenderDeliveryReceipt, datagram.LocalSendOpts{Frame: frame}); result.Kind() != datagram.SendQueued {
		t.Fatalf("queue wrong-envelope frame: %v", result)
	}
	waitFor(t, 5*time.Second, "wrong envelope rejected", func() bool { return receiptDatagramCounts(author).Rejected == 1 })
}
