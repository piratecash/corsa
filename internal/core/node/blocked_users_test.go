package node

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/dmcontrol"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func blockTestUser(t *testing.T, svc *Service, author string) domain.PeerIdentity {
	t.Helper()
	list, err := blocklist.Open(filepath.Join(t.TempDir(), "identity"), domain.PeerIdentityFromWire(svc.Address()))
	if err != nil {
		t.Fatal(err)
	}
	svc.RegisterUserBlocks(list)
	peer := domain.PeerIdentityFromWire(author)
	if err = list.Set(peer, true); err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestBlockedUserLocalDMOnly(t *testing.T) {
	svc := newTestService(t, config.NodeTypeFull)
	sender, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	peer := blockTestUser(t, svc, sender.Address)
	other := domaintest.ID("other").String()
	pub, box, sig := senderKeyTriple(sender)
	msg := incomingMessage{ID: "first", Topic: "dm", Sender: sender.Address, Recipient: svc.Address(), CreatedAt: time.Now().UTC(), Flag: protocol.MessageFlagImmutable, TTLSeconds: 86400, Body: sealDMBody(t, sender, svc.Address(), identity.BoxPublicKeyBase64(svc.identity.BoxPublicKey)), SenderPubKey: pub, SenderBoxKey: box, SenderBoxSig: sig}
	for _, topic := range []string{"dm", protocol.TopicControlDM} {
		in := msg
		in.Topic = topic
		if stored, count, code := svc.storeIncomingMessage(t.Context(), in, true); stored || count != 0 || code != "" {
			t.Fatalf("blocked %s: %v %d %q", topic, stored, count, code)
		}
	}
	if len(svc.topics["dm"]) != 0 || svc.seen.Has(string(msg.ID)) || svc.known.Has(sender.Address) {
		t.Fatal("blocked message reached local state")
	}
	for _, in := range []incomingMessage{
		{Topic: "dm", Sender: sender.Address, Recipient: other},
		{Topic: "dm", Sender: other, Recipient: svc.Address()},
		{Topic: "global", Sender: sender.Address, Recipient: "*"},
	} {
		if svc.dropsInboundDM(in) {
			t.Fatalf("wrong target blocked: %s", in.Topic)
		}
	}
	outbound := protocol.Envelope{Topic: "dm", Sender: svc.Address(), Recipient: sender.Address, ID: "queued"}
	if svc.noteOwnEnvelopeEmitted(outbound, time.Now()) {
		t.Fatal("queued DM cleared for blocked recipient")
	}
	if err = svc.UserBlocks().Set(peer, false); err != nil {
		t.Fatal(err)
	}
	msg.ID = "after-unblock"
	if stored, _, code := svc.storeIncomingMessage(t.Context(), msg, true); !stored || code != "" {
		t.Fatalf("new DM after unblock: %v %q", stored, code)
	}
	if !svc.noteOwnEnvelopeEmitted(outbound, time.Now()) {
		t.Fatal("send still blocked after unblock")
	}
}

func TestBlockedUserReactionDatagram(t *testing.T) {
	svc := newDatagramLayerServiceOfType(t, domain.NodeTypeFull)
	store := &recordingControlStore{}
	svc.RegisterConversationControlStore(store)
	sender, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	peer := blockTestUser(t, svc, sender.Address)
	plain, err := dmcontrol.Encode(dmcontrol.ReactionsPayload(domain.ConversationDirect, []dmcontrol.Fact{{MessageID: "m1", Emoji: "👍", Op: domain.ReactionSet, Clock: 3}}))
	if err != nil {
		t.Fatal(err)
	}
	delivery, sealed := sealedControlDelivery(t, svc, sender, plain)
	handler := &dmControlHandler{svc: svc}
	if handler.Handle(t.Context(), delivery, sealed).Outcome() == datagram.HandlerAccepted || len(store.batches) != 0 {
		t.Fatal("blocked reaction reached storage")
	}
	if err = svc.UserBlocks().Set(peer, false); err != nil {
		t.Fatal(err)
	}
	if handler.Handle(t.Context(), delivery, sealed).Outcome() != datagram.HandlerAccepted || len(store.batches) != 1 {
		t.Fatal("unblocked reaction was dropped")
	}
}

func TestBlockedUserRetainsContactWithoutFileAccess(t *testing.T) {
	author := newDatagramLayerService(t, true)
	dst := newDatagramLayerService(t, true)
	addLocalContact(t, dst, author.identity)
	peer := blockTestUser(t, dst, author.Address())
	if dst.fileContact(peer) || dst.acceptFileFrom(peer) {
		t.Fatal("file access remains enabled")
	}
	if err := dst.UserBlocks().Set(peer, false); err != nil {
		t.Fatal(err)
	}
	if !dst.acceptFileFrom(peer) || !dst.fileContact(peer) {
		t.Fatal("unblocking lost trusted contact")
	}
}
