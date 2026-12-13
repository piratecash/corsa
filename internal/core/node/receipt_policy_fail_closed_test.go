package node

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func unsignedDeliveredForTest(ref domain.MessageRef, at time.Time) protocol.DeliveryReceipt {
	return protocol.DeliveryReceipt{
		MessageID: protocol.MessageID(ref.ID), Sender: ref.Recipient, Recipient: ref.Sender,
		Status: protocol.ReceiptStatusDelivered, DeliveredAt: at,
	}
}

func provedLegacyDirectForTest(bool) *netcore.NetCore { return &netcore.NetCore{} }

// TestLostReceiptPolicyRefusesUnsignedReceipt: a store that answers with a
// value that is not a policy has lost the answer, and a lost answer must not
// let an unsigned receipt confirm the message — not relayed and not over a
// proved legacy session. The same receipt under an explicit unsigned policy
// is accepted, which is what makes the refusal the policy's doing.
func TestLostReceiptPolicyRefusesUnsignedReceipt(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		policy  domain.ReceiptSignaturePolicy
		accepts bool
	}{
		"lost policy":     {policy: domain.ReceiptSignatureUnset, accepts: false},
		"unknown value":   {policy: domain.ReceiptSignaturePolicy(9), accepts: false},
		"explicit legacy": {policy: domain.ReceiptSignatureUnsigned, accepts: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for transport, deliver := range map[string]func(*Service, protocol.DeliveryReceipt) receiptOutcome{
				"relayed": func(svc *Service, receipt protocol.DeliveryReceipt) receiptOutcome {
					return svc.storeDeliveryReceipt(t.Context(), receipt)
				},
				"proved legacy direct": func(svc *Service, receipt protocol.DeliveryReceipt) receiptOutcome {
					return svc.storeDeliveryReceiptFrom(t.Context(), receipt, nil, provedLegacyDirectForTest)
				},
			} {
				svc := newTestService(t, config.NodeTypeFull)
				recipient, err := identity.Generate()
				if err != nil {
					t.Fatal(err)
				}
				store := NewMockMessageStore(t)
				store.EXPECT().ReceiptSignaturePolicy(mock.Anything, mock.Anything).Return(tc.policy, nil).Maybe()
				store.EXPECT().UpdateDeliveryStatus(mock.Anything, mock.Anything).Return(true).Maybe()
				svc.RegisterMessageStore(store)
				id, err := protocol.NewMessageID()
				if err != nil {
					t.Fatal(err)
				}
				ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: svc.Address(), Recipient: recipient.Address}
				// A message this node sent and no longer holds in memory
				// (delivered once, or reseeded): only the store answers its
				// policy.
				svc.deliveryMu.Lock()
				svc.sentDMIDs.Add(ref.Key())
				svc.deliveryMu.Unlock()
				outcome := deliver(svc, unsignedDeliveredForTest(ref, time.Now().UTC().Truncate(time.Second)))
				if outcome.stored != tc.accepts || (!tc.accepts && outcome.ackable) {
					t.Fatalf("%s receipt: %+v, want stored=%v", transport, outcome, tc.accepts)
				}
			}
		})
	}
}

// TestLostLivePolicyRefusesUnsignedReceipt is the same rule for a node
// without a store (corsa-node): an own envelope held for delivery whose
// policy was lost answers as the strictest policy.
func TestLostLivePolicyRefusesUnsignedReceipt(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: svc.Address(), Recipient: recipient.Address}
	envelope := protocol.Envelope{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient, CreatedAt: createdAt,
		Payload: []byte(sealDMBody(t, svc.identity, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey)))}
	svc.deliveryMu.Lock()
	svc.registerAwaitingDeliveredLocked(envelope, createdAt, false)
	svc.deliveryMu.Unlock()

	for transport, outcome := range map[string]receiptOutcome{
		"relayed":              svc.storeDeliveryReceipt(t.Context(), unsignedDeliveredForTest(ref, createdAt)),
		"proved legacy direct": svc.storeDeliveryReceiptFrom(t.Context(), unsignedDeliveredForTest(ref, createdAt), nil, provedLegacyDirectForTest),
	} {
		if outcome.stored || outcome.ackable {
			t.Fatalf("%s unsigned receipt confirmed a message whose policy was lost: %+v", transport, outcome)
		}
	}
}

// TestTransitEnvelopeCarriesExplicitUnsignedPolicy: a transit DM states its
// policy at admission, so the backlog never holds a value that reads as a
// lost answer.
func TestTransitEnvelopeCarriesExplicitUnsignedPolicy(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	author := registerSenderKey(t, svc)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	if stored, _, errCode := svc.storeIncomingMessage(t.Context(), incomingMessage{
		ID: id, Topic: "dm", Sender: author.Address, Recipient: recipient.Address,
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt,
		Body: sealDMBody(t, author, recipient.Address, identity.BoxPublicKeyBase64(recipient.BoxPublicKey)),
	}, true); !stored || errCode != "" {
		t.Fatalf("transit admission: stored=%v errCode=%q", stored, errCode)
	}
	svc.gossipMu.RLock()
	defer svc.gossipMu.RUnlock()
	for _, message := range svc.topics["dm"] {
		if message.ID == id && message.ReceiptSignature != domain.ReceiptSignatureUnsigned {
			t.Fatalf("transit envelope policy = %s, want an explicit unsigned", message.ReceiptSignature)
		}
	}
}

// TestReseededPolicyTakesTheStricterAnswer: the envelope's own answer raises
// a stored policy and never lowers it; a lost stored policy is replaced by
// the envelope's answer; an envelope that reads nothing leaves the stored
// value as it is.
func TestReseededPolicyTakesTheStricterAnswer(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	localKey := identity.PublicKeyBase64(svc.identity.PublicKey)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: svc.Address(), Recipient: recipient.Address}
	negotiated, err := directmsg.EncryptForMessageWithSignedReceipts(svc.identity, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "negotiated"}, ref.Topic, ref.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	envelope := func(payload string, stored domain.ReceiptSignaturePolicy) protocol.Envelope {
		return protocol.Envelope{ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
			CreatedAt: time.Now().UTC(), Payload: []byte(payload), ReceiptSignature: stored}
	}
	for name, tc := range map[string]struct {
		payload string
		stored  domain.ReceiptSignaturePolicy
		want    domain.ReceiptSignaturePolicy
	}{
		"stricter stored policy is kept":      {negotiated, domain.ReceiptSignatureStrict, domain.ReceiptSignatureStrict},
		"weaker stored policy is raised":      {negotiated, domain.ReceiptSignatureUnsigned, domain.ReceiptSignatureNegotiated},
		"lost stored policy is replaced":      {negotiated, domain.ReceiptSignatureUnset, domain.ReceiptSignatureNegotiated},
		"unreadable envelope keeps the store": {"not an envelope", domain.ReceiptSignatureNegotiated, domain.ReceiptSignatureNegotiated},
		"unreadable envelope keeps it lost":   {"not an envelope", domain.ReceiptSignatureUnset, domain.ReceiptSignatureUnset},
	} {
		if got := svc.reseededReceiptSignature(envelope(tc.payload, tc.stored), localKey); got != tc.want {
			t.Fatalf("%s: reseeded policy = %s, want %s", name, got, tc.want)
		}
	}
}

// TestLayeredStrictWithoutStoreSurvivesRestart: a node without a store
// (corsa-node) answers the receipt policy from memory. A layered message it
// sent refuses unsigned receipts — relayed and over a proved legacy
// session — live, and again after a restart that restores the envelope from
// the outbox with its stored policy lost: the reseed reads it back from the
// envelope.
func TestLayeredStrictWithoutStoreSurvivesRestart(t *testing.T) {
	t.Parallel()
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	start := func() *Service {
		svc := NewService(config.Node{ListenAddress: "127.0.0.1:64646", TrustStorePath: t.TempDir() + "/trust.json",
			Type: config.NodeTypeFull, AllowPrivatePeers: true}, author, nil)
		t.Cleanup(svc.WaitBackground)
		return svc
	}
	svc := start()
	if imported := svc.HandleLocalFrame(protocol.Frame{Type: "import_contacts", Contacts: []protocol.ContactFrame{{
		Address: recipient.Address, PubKey: identity.PublicKeyBase64(recipient.PublicKey),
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
	body := sealLayeredDMForTest(t, author, recipient, ref, "no store on this node", createdAt)
	if stored := svc.HandleLocalFrame(sendMessageFrame(ref.Topic, ref.ID, ref.Sender, ref.Recipient, "sender-delete",
		createdAt.Format(time.RFC3339), 0, body)); stored.Type != "message_stored" {
		t.Fatalf("send layered DM: %#v", stored)
	}
	refuse := func(svc *Service, phase string) {
		t.Helper()
		if policy, err := svc.localReceiptSignaturePolicy(t.Context(), ref); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
			t.Fatalf("%s: live policy = %s, %v; want layered_strict", phase, policy, err)
		}
		for name, outcome := range map[string]receiptOutcome{
			"relayed":              svc.storeDeliveryReceipt(t.Context(), unsignedDeliveredForTest(ref, createdAt)),
			"proved legacy direct": svc.storeDeliveryReceiptFrom(t.Context(), unsignedDeliveredForTest(ref, createdAt), nil, provedLegacyDirectForTest),
		} {
			if outcome.stored || outcome.ackable {
				t.Fatalf("%s: unsigned %s receipt accepted: %+v", phase, name, outcome)
			}
		}
	}
	refuse(svc, "live")

	restarted := start()
	restarted.RegisterDeliveryOutbox(stubDeliveryOutbox{envelopes: []protocol.Envelope{{
		ID: id, Topic: ref.Topic, Sender: ref.Sender, Recipient: ref.Recipient,
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Payload: []byte(body),
		ReceiptSignature: domain.ReceiptSignatureUnsigned,
	}}})
	refuse(restarted, "after a restart")
}

// TestBroadcastStatesUnsignedPolicyWhenStoreFails: a broadcast owes no
// receipt, so it carries an explicit unsigned policy into the store and a
// failed store does not hold it back from the backlog and routing. Left
// unset, the fail-closed reading of a lost policy refused every foreign
// global message whose local write failed.
func TestBroadcastStatesUnsignedPolicyWhenStoreFails(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeClient)
	var offered []domain.ReceiptSignaturePolicy
	svc.RegisterMessageStore(newCustomStoreMock(t, func(envelope protocol.Envelope, _ StoreMode) StoreResult {
		offered = append(offered, envelope.ReceiptSignature)
		return StoreFailed
	}))
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	msg, err := incomingMessageFromFrame(protocol.Frame{
		Type: "send_message", ID: string(id), Topic: "global", Address: foreign.Address,
		Recipient: "*", Body: "hello", Flag: "immutable",
		CreatedAt: svc.deliveryClock().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	msg.Via = "192.0.2.123:64646"

	stored, count, code := svc.storeIncomingMessage(t.Context(), msg, false)

	if code == protocol.ErrCodeStoreDeferred || !stored || count != 1 {
		t.Fatalf("foreign broadcast with a failed store: stored=%v count=%d code=%q, want admitted to the backlog", stored, count, code)
	}
	if len(offered) != 1 || offered[0] != domain.ReceiptSignatureUnsigned {
		t.Fatalf("policy offered to the store = %v, want exactly [unsigned]", offered)
	}
}

// TestReseedOfUnopenedClassicCopyKeepsTheLostPolicy: a classic envelope
// states its receipt policy only inside the sealed copy. When the own copy
// no longer opens, the envelope has said nothing, so a lost stored policy
// stays lost (and is read fail-closed) instead of being replaced by
// "unsigned", which would let an unsigned receipt confirm a message whose
// author asked for signed ones.
func TestReseedOfUnopenedClassicCopyKeepsTheLostPolicy(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	foreignBox, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	// Same signing key, other box key: the envelope verifies as this
	// node's, but its own copy is sealed to a key this node does not hold.
	rekeyed := *svc.identity
	rekeyed.BoxPrivateKey, rekeyed.BoxPublicKey = foreignBox.BoxPrivateKey, foreignBox.BoxPublicKey
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := directmsg.EncryptForMessageWithSignedReceipts(&rekeyed, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "negotiated"}, "dm", string(id), true)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		stored domain.ReceiptSignaturePolicy
		want   domain.ReceiptSignaturePolicy
	}{
		"lost policy stays lost":    {domain.ReceiptSignatureUnset, domain.ReceiptSignatureUnset},
		"stored policy is kept":     {domain.ReceiptSignatureNegotiated, domain.ReceiptSignatureNegotiated},
		"weak stored policy stands": {domain.ReceiptSignatureUnsigned, domain.ReceiptSignatureUnsigned},
	} {
		envelope := protocol.Envelope{ID: id, Topic: "dm", Sender: svc.Address(), Recipient: recipient.Address,
			CreatedAt: time.Now().UTC(), Payload: []byte(payload), ReceiptSignature: tc.stored}
		if got := svc.reseededReceiptSignature(envelope, identity.PublicKeyBase64(svc.identity.PublicKey)); got != tc.want {
			t.Errorf("%s: reseeded policy = %s, want %s", name, got, tc.want)
		}
	}
}
