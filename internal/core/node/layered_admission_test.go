package node

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func layerKeyForTest(t *testing.T, owner *identity.Identity) domain.LayerPublicKey {
	t.Helper()
	key, err := owner.LayerEncapsulationKey(domain.NetworkID(networkName), domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// sealLayeredDMForTest seals a profile-1 direct message bound to this
// package's network, the way a build that sends two layers would.
func sealLayeredDMForTest(t *testing.T, author, recipient *identity.Identity, ref domain.MessageRef, body string, createdAt time.Time) string {
	t.Helper()
	return sealLayeredDMToKeyForTest(t, author, recipient, layerKeyForTest(t, recipient), ref, body, createdAt)
}

// sealLayeredDMToKeyForTest is sealLayeredDMForTest under a recipient layer
// key the caller obtained — over key_material, as a sending build will —
// instead of one derived from the recipient's identity.
func sealLayeredDMToKeyForTest(t *testing.T, author, recipient *identity.Identity, recipientKey domain.LayerPublicKey, ref domain.MessageRef, body string, createdAt time.Time) string {
	t.Helper()
	sealed, err := directmsg.EncryptLayeredForMessage(author, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(recipient.Address),
		BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(createdAt), Body: body}, directmsg.LayeredMessageOpts{
		Network: domain.NetworkID(networkName), MessageID: domain.MessageID(ref.ID),
		RecipientLayerKey: recipientKey, AuthorLayerKey: layerKeyForTest(t, author),
	})
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

// wireEnvelopeForTest mirrors the dm-v1 wire object field for field, in
// the order the author signs it.
type wireEnvelopeForTest struct {
	Version   string          `json:"version"`
	From      string          `json:"from"`
	To        string          `json:"to"`
	Recipient json.RawMessage `json:"recipient"`
	Sender    json.RawMessage `json:"sender"`
	Signature string          `json:"signature"`
}

func decodeWireEnvelopeForTest(t *testing.T, encoded string) wireEnvelopeForTest {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var envelope wireEnvelopeForTest
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}

// mixedPrefixEnvelopeForTest is what a broken author implementation puts
// on the wire: the recipient copy under the layer profile, its own copy
// classic, signed as a whole by the real author key. Authentic, and wrong
// in what the author signed.
func mixedPrefixEnvelopeForTest(t *testing.T, author, recipient *identity.Identity, layered string) string {
	t.Helper()
	envelope := decodeWireEnvelopeForTest(t, layered)
	classic := decodeWireEnvelopeForTest(t, sealDMBody(t, author, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey)))
	envelope.Sender = classic.Sender
	envelope.Signature = ""
	unsigned, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	envelope.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(author.PrivateKey, unsigned))
	signed, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(signed)
}

func TestUnreadableIncomingDroppedBeforeStorage(t *testing.T) {
	for _, kind := range []string{"classic", "layered", "control"} {
		t.Run(kind, func(t *testing.T) {
			s := newTestService(t, config.NodeTypeFull)
			author := registerSenderKey(t, s)
			store := newChatlogBackedStore(t, domain.PeerIdentityFromWire(s.Address()))
			s.RegisterMessageStore(store)
			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC().Truncate(time.Second)
			msg := incomingMessage{ID: id, Topic: "dm", Sender: author.Address, Recipient: s.Address(),
				Flag: protocol.MessageFlagSenderDelete, CreatedAt: at}
			_, stale := readyTestInputs(t)
			to := domain.DMRecipient{Address: domain.PeerIdentityFromWire(s.Address()), BoxKeyBase64: identity.BoxPublicKeyBase64(stale.BoxPublicKey)}
			out := domain.OutgoingDM{Body: "sealed to stale key", CreatedAt: domain.TimeOf(at)}
			switch kind {
			case "layered":
				msg.Body, err = directmsg.EncryptLayeredForMessage(author, to, out, directmsg.LayeredMessageOpts{
					Network: domain.NetworkID(networkName), MessageID: domain.MessageID(id),
					RecipientLayerKey: layerKeyForTest(t, s.identity), AuthorLayerKey: layerKeyForTest(t, author),
				})
			case "control":
				msg.Topic = protocol.TopicControlDM
				out.Body, out.Command, out.CommandData = "", domain.DMCommandMessageDelete, "{}"
				msg.Body, err = directmsg.EncryptForMessage(author, to, out, msg.Topic, string(id))
			default:
				msg.Body, err = directmsg.EncryptForMessage(author, to, out, msg.Topic, string(id))
			}
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if stored, _, code := s.storeIncomingMessage(t.Context(), msg, true); stored || code != protocol.ErrCodeStoreDeferred {
					t.Fatalf("unreadable %s: stored=%v code=%q", kind, stored, code)
				}
			}
			if len(store.rows("dm", domain.PeerIdentityFromWire(author.Address))) != 0 ||
				len(s.fetchDeliveryReceiptsFrame(author.Address).Receipts) != 0 {
				t.Fatal("unreadable message created a history entry or receipt")
			}
			// A refused copy must not consume the reference of a readable one.
			if kind != "control" {
				msg.Body = sealLayeredDMForTest(t, author, s.identity, admissionRef(msg), "readable", at)
				if stored, _, code := s.storeIncomingMessage(t.Context(), msg, true); !stored || code != "" {
					t.Fatalf("readable message with same ID: stored=%v code=%q", stored, code)
				}
			}
		})
	}
}

// TestLayeredDirectMessageEndToEnd: a profile-1 message crosses a real
// session, lands in the recipient's chatlog with its own policy key, opens
// there, and the author receives a signed delivered receipt.
func TestLayeredDirectMessageEndToEnd(t *testing.T) {
	t.Parallel()
	var store *chatlogBackedStore
	to, address, stopTo := listenerNode(t, func(svc *Service) {
		store = newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address()))
		svc.RegisterMessageStore(store)
	})
	defer stopTo()
	from, stopFrom := dialerNode(t, address, nil)
	defer stopFrom()
	waitForConditionMsg(t, 10*time.Second, "no bilateral negotiation for signed receipts", func() bool {
		return from.SupportsSignedReceipts(domain.PeerIdentityFromWire(to.Address())) &&
			to.SupportsSignedReceipts(domain.PeerIdentityFromWire(from.Address()))
	})
	_, binding := to.SelfIdentityRecord()
	if imported := from.HandleLocalFrame(protocol.Frame{Type: "import_contacts", Contacts: []protocol.ContactFrame{{
		Address: to.Address(), PubKey: string(binding.PubKey), BoxKey: string(binding.BoxKey), BoxSig: string(binding.BoxSig),
	}}}); imported.Type != "contacts_imported" {
		t.Fatalf("import recipient contact: %s", imported.Type)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	const text = "two layers, end to end"
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: from.Address(), Recipient: to.Address()}
	body := sealLayeredDMForTest(t, from.identity, to.identity, ref, text, createdAt)
	if stored := from.HandleLocalFrame(sendMessageFrame(ref.Topic, ref.ID, ref.Sender, ref.Recipient,
		"sender-delete", createdAt.Format(time.RFC3339), 0, body)); stored.Type != "message_stored" {
		t.Fatalf("send layered DM: %#v", stored)
	}
	if policy, err := from.localReceiptSignaturePolicy(t.Context(), ref); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("author's live policy = %v, %v; want layered_strict", policy, err)
	}

	waitForSignedReceipt(t, from, to, ref, protocol.ReceiptStatusDelivered)
	rows := store.rows("dm", domain.PeerIdentityFromWire(from.Address()))
	if len(rows) != 1 || rows[0].ID != ref.ID {
		t.Fatalf("recipient chatlog rows = %+v", rows)
	}
	plain, err := to.EnvelopeReader().DecryptForMessage(to.identity, ref, identity.PublicKeyBase64(from.identity.PublicKey), rows[0].Body)
	if err != nil || plain.Body != text {
		t.Fatalf("stored row opens as %+v, %v", plain, err)
	}
	if policy, err := chatlog.ReceiptSignaturePolicyFromMetadata(rows[0].Metadata); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("stored policy = %v, %v; want layered_strict", policy, err)
	}
}

// TestLayeredEnvelopeRefusedForGood: an authentic envelope whose author
// signed something no reader accepts is refused once and for all — no row,
// no receipt, the previous hop acknowledged, a counter and nothing else —
// and the refusal does not mark the message reference, so the genuine
// message under the same id is admitted afterwards.
func TestLayeredEnvelopeRefusedForGood(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	store := newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address()))
	svc.RegisterMessageStore(store)
	author := registerSenderKey(t, svc)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address, Recipient: svc.Address()}
	genuine := sealLayeredDMForTest(t, author, svc.identity, ref, "the genuine one", createdAt)
	arrive := func(body string) (bool, string) {
		stored, _, errCode := svc.storeIncomingMessage(t.Context(), incomingMessage{
			ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
			Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Body: body,
		}, true)
		return stored, errCode
	}

	if stored, errCode := arrive(mixedPrefixEnvelopeForTest(t, author, svc.identity, genuine)); stored || errCode != "" {
		t.Fatalf("refused envelope: stored=%v errCode=%q; want an acknowledged refusal", stored, errCode)
	}
	if rows := store.rows("dm", domain.PeerIdentityFromWire(author.Address)); len(rows) != 0 {
		t.Fatalf("refused envelope left rows: %+v", rows)
	}
	for _, frame := range svc.fetchDeliveryReceiptsFrame(author.Address).Receipts {
		if frame.MessageID == ref.ID {
			t.Fatalf("refused envelope produced a receipt: %+v", frame)
		}
	}
	if got := svc.keyHygieneStats().RefusedLayeredEnvelopes; got != 1 {
		t.Fatalf("refused_layered_envelopes = %d, want 1", got)
	}
	svc.gossipMu.RLock()
	poisoned := svc.seen.Has(ref.Key())
	svc.gossipMu.RUnlock()
	if poisoned {
		t.Fatal("the refusal marked the message reference as seen")
	}

	if stored, errCode := arrive(genuine); !stored || errCode != "" {
		t.Fatalf("genuine message after a refusal under its id: stored=%v errCode=%q", stored, errCode)
	}
	rows := store.rows("dm", domain.PeerIdentityFromWire(author.Address))
	if len(rows) != 1 || rows[0].Body != genuine {
		t.Fatalf("genuine message rows = %d", len(rows))
	}
	if got := svc.keyHygieneStats().RefusedLayeredEnvelopes; got != 1 {
		t.Fatalf("refused_layered_envelopes after the genuine message = %d, want 1", got)
	}
}

// TestLayeredEnvelopeLocalFailureIsNotFinal: an envelope this node cannot
// read because of itself (here: a reader bound to no network) is refused
// the ordinary way — not acknowledged, not counted — so the sender keeps
// retrying it.
func TestLayeredEnvelopeLocalFailureIsNotFinal(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address, Recipient: svc.Address()}
	svc.envelopeReader = directmsg.ClassicEnvelopeReader()
	stored, _, errCode := svc.storeIncomingMessage(t.Context(), incomingMessage{
		ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt,
		Body: sealLayeredDMForTest(t, author, svc.identity, ref, "unreadable here", createdAt),
	}, true)
	if stored || errCode != protocol.ErrCodeInvalidDirectMessageSig {
		t.Fatalf("local failure: stored=%v errCode=%q; want the retryable refusal", stored, errCode)
	}
	if got := svc.keyHygieneStats().RefusedLayeredEnvelopes; got != 0 {
		t.Fatalf("a local failure was counted as a final refusal: %d", got)
	}
}

// TestLayeredStrictRefusesUnsignedReceipts: no unsigned receipt confirms a
// layered message — not over a relay, not over a proved direct session
// with a build that cannot sign, and not after a restart, when only the
// durable store remembers the policy.
func TestLayeredStrictRefusesUnsignedReceipts(t *testing.T) {
	t.Parallel()
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	chat := newChatlogBackedStore(t, domain.PeerIdentityFromWire(author.Address))
	start := func() *Service {
		svc := NewService(config.Node{ListenAddress: "127.0.0.1:64646", TrustStorePath: t.TempDir() + "/trust.json", Type: config.NodeTypeFull, AllowPrivatePeers: true}, author, nil)
		t.Cleanup(svc.WaitBackground)
		svc.RegisterMessageStore(&chatlogBackedStore{t: t, store: chat.store, self: chat.self})
		return svc
	}
	svc := start()
	recipientKey := identity.PublicKeyBase64(recipient.PublicKey)
	if imported := svc.HandleLocalFrame(protocol.Frame{Type: "import_contacts", Contacts: []protocol.ContactFrame{{
		Address: recipient.Address, PubKey: recipientKey,
		BoxKey: identity.BoxPublicKeyBase64(recipient.BoxPublicKey), BoxSig: identity.SignBoxKeyBinding(recipient),
	}}}); imported.Type != "contacts_imported" {
		t.Fatalf("import recipient contact: %s", imported.Type)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address, Recipient: recipient.Address}
	if stored := svc.HandleLocalFrame(sendMessageFrame(ref.Topic, ref.ID, ref.Sender, ref.Recipient, "sender-delete",
		createdAt.Format(time.RFC3339), 0, sealLayeredDMForTest(t, author, recipient, ref, "signed receipts only", createdAt))); stored.Type != "message_stored" {
		t.Fatalf("send layered DM: %#v", stored)
	}
	unsigned := protocol.DeliveryReceipt{
		MessageID: protocol.MessageID(ref.ID), Sender: recipient.Address, Recipient: author.Address,
		Status: protocol.ReceiptStatusDelivered, DeliveredAt: createdAt,
	}
	provedLegacyDirect := func(bool) *netcore.NetCore { return &netcore.NetCore{} }
	refuse := func(svc *Service, phase string) {
		t.Helper()
		if policy, err := svc.localReceiptSignaturePolicy(t.Context(), ref); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
			t.Fatalf("%s: policy = %v, %v; want layered_strict", phase, policy, err)
		}
		// Even an authentic v1 signature by the intended recipient is not
		// evidence for this envelope. A second layered copy under the same
		// reference must not confirm the stored original either.
		other := sealLayeredDMForTest(t, author, recipient, ref, "different body", createdAt)
		otherFP, err := svc.layeredReceiptEnvelope(ref, other)
		if err != nil {
			t.Fatal(err)
		}
		bound, err := svc.receiptEnvelope(t.Context(), ref, domain.ReceiptSignatureLayeredStrict)
		original := bound.fingerprint
		if err != nil || original.IsZero() {
			t.Fatalf("%s: missing original fingerprint: %v", phase, err)
		}
		for _, fp := range []domain.EnvelopeFingerprint{{}, otherFP.fingerprint, original} {
			signed := unsigned
			signed.EnvelopeFingerprint = fp
			signed.Signature, err = protocol.SignDeliveryReceipt(domain.NetworkID(networkName), ref, signed, recipient)
			if err != nil {
				t.Fatal(err)
			}
			signed.SignerPublicKey = identity.PublicKeyBase64(recipient.PublicKey)
			signed.EnvelopeFingerprint = domain.EnvelopeFingerprint{}
			if svc.authenticateReceiptSignature(t.Context(), &signed) != (fp == original) {
				t.Fatalf("%s: receipt verification did not match stored body", phase)
			}
			if fp == original {
				continue
			}
			if got := svc.storeDeliveryReceipt(t.Context(), signed); got.stored || got.ackable {
				t.Fatalf("%s: wrong envelope signed receipt accepted: %+v", phase, got)
			}
		}
		for name, outcome := range map[string]receiptOutcome{
			"relayed":              svc.storeDeliveryReceipt(t.Context(), unsigned),
			"proved legacy direct": svc.storeDeliveryReceiptFrom(t.Context(), unsigned, nil, provedLegacyDirect),
		} {
			if outcome.stored || outcome.ackable {
				t.Fatalf("%s: unsigned %s receipt accepted: %+v", phase, name, outcome)
			}
		}
		entry, found, err := chat.store.EntryByRef(context.Background(), ref)
		if err != nil || !found || entry.DeliveryStatus == chatlog.StatusDelivered || entry.DeliveryStatus == chatlog.StatusSeen {
			t.Fatalf("%s: row status = %+v, found=%v err=%v", phase, entry.DeliveryStatus, found, err)
		}
	}
	refuse(svc, "live")
	refuse(start(), "after a restart")
}

// TestReseededLayeredMessageKeepsItsPolicy: an own envelope restored from
// the outbox comes back layered_strict from the envelope itself, even when
// the stored row lost its policy.
func TestReseededLayeredMessageKeepsItsPolicy(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: "4d3c2b1a-0f9e-4d8c-8b7a-6f5e4d3c2b1a", Sender: svc.Address(), Recipient: recipient.Address}
	envelope := protocol.Envelope{ID: protocol.MessageID(ref.ID), Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
		CreatedAt: createdAt, Payload: []byte(sealLayeredDMForTest(t, svc.identity, recipient, ref, "reseeded", createdAt)),
		ReceiptSignature: domain.ReceiptSignatureUnsigned}
	if got := svc.reseededReceiptSignature(envelope, identity.PublicKeyBase64(svc.identity.PublicKey)); got != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("reseeded policy = %v, want layered_strict", got)
	}
	envelope.ReceiptSignature = domain.ReceiptSignatureLayeredStrict
	svc.deliveryMu.Lock()
	svc.awaitingDelivered[messageIdentityOf(envelope)] = &deliveryRetryEntry{Envelope: envelope}
	svc.deliveryMu.Unlock()
	policy := svc.liveReceiptSignaturePolicy(ref)
	fp, err := svc.receiptEnvelope(t.Context(), ref, policy)
	if err != nil || fp.fingerprint.IsZero() || policy != domain.ReceiptSignatureLayeredStrict {
		t.Fatalf("retry without cached sent ID lost envelope binding: %v, %v", policy, err)
	}
}
