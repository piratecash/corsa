package node

import (
	"bytes"
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestDMDatagramDisabledInbox(t *testing.T) {
	cfg, id := readyTestInputs(t)
	cfg.EnableDatagramV1, cfg.DisableDirectMessages = true, true
	s := NewService(cfg, id, nil)
	t.Cleanup(s.WaitBackground)
	record, _ := s.SelfIdentityRecord()
	for _, types := range [][]domain.DType{
		s.datagramLayer().types.DTypes(), declaredFrameDTypes(t, s.nodeHelloFrame()),
		declaredFrameDTypes(t, s.welcomeFrame("challenge", "")), signedRecordBodyDTypes(t, record),
	} {
		if slices.Contains(types, domain.DTypeDM) || !slices.Contains(types, domain.DTypeDeliveryReceipt) {
			t.Fatalf("disabled inbox declared %v", types)
		}
	}
}

func dmDatagramInboundLine(t *testing.T, signer, target *Service, payload []byte, class domain.DatagramClass) string {
	t.Helper()
	frame := newServiceDatagram(t, signer, domain.PeerIdentityFromWire(target.Address()), domain.DTypeDM, domain.RoutePolicyBest)
	frame.Payload, frame.Class = payload, class
	signed, err := protocol.SignDatagram(frame, networkName, signer.identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return mustDatagramLine(t, signed)
}

// Count the local signing gate as well as store calls. The DM handler never
// signs a delivered receipt simply because the store returned without error.
type dmDatagramInbox struct {
	*chatlogBackedStore
	signing atomic.Int32
	refusal StoreResult
}

func (db *dmDatagramInbox) StoreMessage(ctx context.Context, e protocol.Envelope, mode StoreMode) StoreResult {
	if db.refusal != 0 {
		return db.refusal
	}
	return db.chatlogBackedStore.StoreMessage(ctx, e, mode)
}

func (db *dmDatagramInbox) ReceiptSignaturePolicy(ctx context.Context, ref domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	db.signing.Add(1)
	return db.chatlogBackedStore.ReceiptSignaturePolicy(ctx, ref)
}

func TestDMDatagramAdmission(t *testing.T) {
	from, to, other := newDatagramLayerService(t, true), newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	src, dst := domain.PeerIdentityFromWire(from.Address()), domain.PeerIdentityFromWire(to.Address())
	db := &dmDatagramInbox{chatlogBackedStore: newChatlogBackedStore(t, dst)}
	to.RegisterMessageStore(db)
	t.Cleanup(to.WaitBackground)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	e := protocol.Envelope{Topic: "dm", ID: id, Sender: from.Address(), Recipient: to.Address(),
		Flag: protocol.MessageFlagAutoDeleteTTL, TTLSeconds: 300, CreatedAt: at,
		ReceiptSignature: domain.ReceiptSignatureNegotiated, LocalAuthorKey: "local-only", Hops: 9, StoredAt: at}
	seal := func(box string) string {
		t.Helper()
		body, err := directmsg.EncryptForMessageWithSignedReceipts(from.identity,
			domain.DMRecipient{Address: dst, BoxKeyBase64: box},
			domain.OutgoingDM{Body: "sealed text", CreatedAt: domain.TimeOf(at)}, e.Topic, string(id), true)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	e.Payload = []byte(seal(to.selfBoxKey))
	// First contact, with no address book entry at either endpoint.
	from.addKnownPubKey(to.Address(), identity.PublicKeyBase64(to.identity.PublicKey))
	from.addKnownBoxPair(to.Address(), to.selfBoxKey, to.selfBoxSig)
	payload, err := from.encodeDMDatagram(e)
	if err != nil || bytes.Contains(payload, []byte(id)) || bytes.Contains(payload, e.Payload) {
		t.Fatalf("unsealed or missing DM: %v", err)
	}
	frame, err := protocol.OpenDMDatagram(networkName, to.identity, src, payload)
	if err != nil || frame.Hops != 0 || frame.Body != string(e.Payload) || frame.Address != from.Address() || frame.Recipient != to.Address() {
		t.Fatalf("wrong DM projection: %v", err)
	}
	if _, err := protocol.OpenDMDatagram(networkName, other.identity, src, payload); err == nil {
		t.Fatal("foreign recipient opened a DM")
	}
	if _, err := protocol.OpenDMDatagram("other-network", to.identity, src, payload); err == nil {
		t.Fatal("opened under another network")
	}
	line := func(frame protocol.Frame) string {
		t.Helper()
		packet, err := protocol.SealDMDatagram(networkName, to.selfBoxKey, frame)
		if err != nil {
			t.Fatal(err)
		}
		return dmDatagramInboundLine(t, from, to, packet, domain.DatagramClassBulk)
	}
	deliver := func(raw string, reason datagram.DropReason, signed int32) {
		t.Helper()
		deliverReceiptTestLine(t, to, raw, reason)
		to.WaitBackground()
		if got := db.signing.Load(); got != signed {
			t.Fatalf("signing requests = %d, want %d", got, signed)
		}
	}
	deliver(dmDatagramInboundLine(t, from, to, payload, domain.DatagramClassControl), datagram.DropClassNotAllowedForType, 0)
	deliver(dmDatagramInboundLine(t, other, to, payload, domain.DatagramClassBulk), datagram.DropHandlerRejected, 0)
	wrong := frame
	wrong.BoxSig = other.selfBoxSig
	deliver(line(wrong), datagram.DropHandlerRejected, 0)
	wrong = frame
	wrong.Body = sealDMV2ForContextTest(t, from.identity, to.identity).Body
	deliver(line(wrong), datagram.DropHandlerRejected, 0)
	wrong.Body = sealDMBody(t, other.identity, to.Address(), to.selfBoxKey)
	deliver(line(wrong), datagram.DropHandlerRejected, 0)
	wrong.Body = seal(other.selfBoxKey)
	deliver(line(wrong), datagram.DropHandlerFailed, 0)
	wrong.Body, err = directmsg.EncryptForMessage(from.identity, domain.DMRecipient{Address: dst, BoxKeyBase64: to.selfBoxKey},
		domain.OutgoingDM{Body: "legacy receipt policy", CreatedAt: domain.TimeOf(at)}, e.Topic, string(id))
	if err != nil {
		t.Fatal(err)
	}
	deliver(line(wrong), datagram.DropHandlerRejected, 0)
	legacy := e
	legacy.Payload = []byte(wrong.Body)
	if _, err := from.encodeDMDatagram(legacy); err == nil {
		t.Fatal("local metadata overrode the sealed receipt policy")
	}
	wrong = frame
	wrong.CreatedAt = at.Add(-time.Hour).Format(time.RFC3339)
	deliver(line(wrong), datagram.DropHandlerRejected, 0)
	if _, known := to.knownPubKey(from.Address()); known || len(db.stored) != 0 {
		t.Fatal("rejected DM registered sender or reached storage")
	}
	raw := line(frame)
	for _, refusal := range []StoreResult{StoreFailed, StoreDeferred} {
		db.refusal = refusal
		deliver(raw, datagram.DropHandlerFailed, 0)
		if len(to.topics["dm"]) != 0 || to.seen.Has(envelopeRef(e).Key()) {
			t.Fatal("store failure poisoned admission")
		}
	}
	db.refusal = 0
	deliver(raw, datagram.DropReasonUnset, 1)
	deliver(raw, datagram.DropReplayDuplicate, 1)
	deliver(line(frame), datagram.DropReasonUnset, 2)
	wrong = frame
	wrong.Body = seal(to.selfBoxKey) // same ID, independently signed copies
	deliver(line(wrong), datagram.DropHandlerRejected, 2)
	if len(db.rows("dm", src)) != 1 || len(to.topics["dm"]) != 1 || len(to.relayRetry) != 0 || len(to.receipts) != 0 {
		t.Fatal("delivery did not stay local and idempotent")
	}
	got := to.topics["dm"][0]
	if !bytes.Equal(got.Payload, e.Payload) || got.ID != e.ID || got.Flag != e.Flag || got.TTLSeconds != e.TTLSeconds ||
		!got.CreatedAt.Equal(at) || got.ViaIdentity != "" || got.ReceiptSignature != e.ReceiptSignature {
		t.Fatal("stored DM was changed or recorded as direct presence")
	}
}

func TestDMDatagramAndD4ShareAdmission(t *testing.T) {
	for _, d4First := range []bool{false, true} {
		from, to := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
		addLocalContact(t, from, to.identity)
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		e := protocol.Envelope{Topic: "dm", ID: id, Sender: from.Address(), Recipient: to.Address(),
			Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second),
			ReceiptSignature: domain.ReceiptSignatureLayeredStrict}
		e.Payload = []byte(sealLayeredDMForTest(t, from.identity, to.identity, envelopeRef(e), "one copy", e.CreatedAt))
		packet, err := from.encodeDMDatagram(e)
		if err != nil {
			t.Fatal(err)
		}
		viaDatagram := func() {
			deliverReceiptTestLine(t, to, dmDatagramInboundLine(t, from, to, packet, domain.DatagramClassBulk), datagram.DropReasonUnset)
			to.WaitBackground()
		}
		viaD4 := func() {
			msg, err := incomingMessageFromFrame(ownDMFrame(e))
			if err != nil {
				t.Fatal(err)
			}
			msg.ViaIdentity = domain.PeerIdentityFromWire(from.Address())
			msg.SenderPubKey, msg.SenderBoxKey, msg.SenderBoxSig = identity.PublicKeyBase64(from.identity.PublicKey), from.selfBoxKey, from.selfBoxSig
			reply := make(chan protocol.DeliveryReceipt, 1)
			msg.d4Receipt = reply
			if _, _, code := to.storeIncomingMessage(t.Context(), msg, true); code != "" {
				t.Fatalf("D4 refused DM: %s", code)
			}
			to.WaitBackground()
			select {
			case receipt := <-reply:
				if receipt.MessageID != id || receipt.Status != protocol.ReceiptStatusDelivered || receipt.Signature == "" {
					t.Fatal("D4 response was not a signed delivery receipt")
				}
			default:
				t.Fatal("D4 did not answer")
			}
		}
		if d4First {
			viaD4()
			viaDatagram()
		} else {
			viaDatagram()
			viaD4()
		}
		if len(to.topics["dm"]) != 1 || len(to.receipts) != 0 || len(to.relayRetry) != 0 {
			t.Fatalf("D4 first %v: duplicate delivery or relay state", d4First)
		}
	}
}
