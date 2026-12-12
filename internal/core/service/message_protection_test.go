package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func layeredProfile1ForTest(t *testing.T) domain.MessageProtection {
	t.Helper()
	protection, err := domain.LayeredMessageProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	return protection
}

// sealV2ForServiceTest seals a dm-v2 message from author to recipient on the
// network the node harness reads.
func sealV2ForServiceTest(t *testing.T, author, recipient *identity.Identity, id, body string, createdAt time.Time) string {
	t.Helper()
	sealed, err := directmsg.SealV2(author, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, directmsg.V2Metadata{
		V2Binding: directmsg.V2Binding{Network: string(layerNoticeNetwork), ID: id, Topic: "dm",
			Flag: string(protocol.MessageFlagAnyDelete), Sender: author.Address, Recipient: recipient.Address},
		CreatedAt: createdAt.Unix(), ExpiresAt: createdAt.Add(time.Hour).Unix(),
	}, directmsg.PlainMessage{Body: body, CreatedAt: createdAt})
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

// TestEveryReadPathCarriesTheProtection: the history read and the live
// event read the same envelope to the same answer — profile 1 for a layered
// one, classic for a classic dm-v1 one and for dm-v2 — and an unreadable
// envelope produces no message at all, so it can never be shown with a
// protection it was not read under.
func TestEveryReadPathCarriesTheProtection(t *testing.T) {
	t.Parallel()
	client, self := newTestDesktopClientWithNode(t)
	// Set before the client is used, as the dm-v2 opt-in does: nothing has
	// read the field yet.
	client.dm.dmV2ReadNetwork = string(layerNoticeNetwork)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, client, author)
	selfBox := identity.BoxPublicKeyBase64(self.BoxPublicKey)
	createdAt := time.Now().UTC().Truncate(time.Second)

	classicID, layeredID, v2ID, unreadableID := testUUID(0xA1), testUUID(0xA2), testUUID(0xA3), testUUID(0xA4)
	classic, err := directmsg.EncryptForMessageWithSignedReceipts(author, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(self.Address), BoxKeyBase64: selfBox,
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic"}, "dm", classicID, true)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		id   string
		body string
		want domain.MessageProtection
	}{
		{"classic dm-v1", classicID, classic, domain.ClassicMessageProtection()},
		{"layered profile 1", layeredID, sealLayeredForServiceTest(t, author, self, selfBox, layeredID, "layered"), layeredProfile1ForTest(t)},
		{"dm-v2", v2ID, sealV2ForServiceTest(t, author, self, v2ID, "v2", createdAt), domain.ClassicMessageProtection()},
	}
	unreadable := sealLayeredForServiceTest(t, author, self, throwawayBoxKey(t), unreadableID, "unreadable")

	t.Run("live event", func(t *testing.T) {
		for _, tc := range cases {
			msg := client.dm.DecryptIncomingMessage(context.Background(), protocol.LocalChangeEvent{
				Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: tc.id, Sender: author.Address, Recipient: self.Address,
				Body: tc.body, Flag: string(protocol.MessageFlagAnyDelete), CreatedAt: createdAt.Format(time.RFC3339),
			})
			if msg == nil {
				t.Fatalf("%s: live event did not decrypt", tc.name)
			}
			if msg.Protection != tc.want {
				t.Fatalf("%s: live protection = %v, want %v", tc.name, msg.Protection, tc.want)
			}
		}
		if msg := client.dm.DecryptIncomingMessage(context.Background(), protocol.LocalChangeEvent{
			Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: unreadableID, Sender: author.Address, Recipient: self.Address,
			Body: unreadable, CreatedAt: createdAt.Format(time.RFC3339),
		}); msg != nil {
			t.Fatalf("unreadable live event produced %+v", msg)
		}
	})

	t.Run("history", func(t *testing.T) {
		records := make([]MessageRecord, 0, len(cases)+1)
		for _, tc := range append(cases, struct {
			name string
			id   string
			body string
			want domain.MessageProtection
		}{"unreadable", unreadableID, unreadable, domain.MessageProtection{}}) {
			records = append(records, MessageRecord{ID: tc.id, Timestamp: createdAt, Sender: author.Address, Recipient: self.Address, Body: tc.body})
		}
		history := decryptDirectMessagesWithOpener(self, client.dm.applicationOpener(),
			map[string]Contact{author.Address: {PubKey: identity.PublicKeyBase64(author.PublicKey)}},
			records, nil, nil, nil, nil)
		if len(history) != len(cases) {
			t.Fatalf("history = %d messages, want %d (the unreadable one dropped)", len(history), len(cases))
		}
		for i, tc := range cases {
			if history[i].ID != tc.id || history[i].Protection != tc.want {
				t.Fatalf("%s: history message %s protection = %v, want %v", tc.name, history[i].ID, history[i].Protection, tc.want)
			}
		}
	})
}

// TestOwnSendEchoAndHistoryAgreeOnProtection: the echo of a send states
// what the send sealed — both layers to a contact of this build, classic to
// one whose node answered without the layer — and a reload of the
// conversation reads the stored row to the same answer: the cache merging
// the two never flips the mark.
func TestOwnSendEchoAndHistoryAgreeOnProtection(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		know func(t *testing.T, c *DesktopClient, recipient *identity.Identity)
		want domain.MessageProtection
	}{
		"contact of this build": {know: knowContactLayer, want: layeredProfile1ForTest(t)},
		"contact without the layer": {know: func(t *testing.T, c *DesktopClient, recipient *identity.Identity) {
			knowContactIsClassic(t, c, domain.PeerIdentityFromWire(recipient.Address))
		}, want: domain.ClassicMessageProtection()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			client, _ := newTestDesktopClientWithNode(t)
			client.localNode.RegisterMessageStore(client)
			recipient, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			importContact(t, client, recipient)
			tc.know(t, client, recipient)
			peer := domain.PeerIdentityFromWire(recipient.Address)

			sent, err := client.SendDirectMessage(ctx, peer, domain.OutgoingDM{Body: "hello"})
			if err != nil {
				t.Fatalf("send: %v", err)
			}
			if sent.Protection != tc.want {
				t.Fatalf("echo protection = %v, want %v", sent.Protection, tc.want)
			}
			history, err := client.dm.FetchConversation(ctx, peer)
			if err != nil {
				t.Fatalf("FetchConversation: %v", err)
			}
			if len(history) != 1 || history[0].ID != sent.ID || history[0].Protection != sent.Protection {
				t.Fatalf("history = %+v; want the echo's protection %v", history, sent.Protection)
			}
		})
	}
}

// TestCacheReloadKeepsTheProtection: the reload's reading of the stored
// envelope is the authority on protection, and a reload that could not
// determine it does not take away what the live copy already knew.
func TestCacheReloadKeepsTheProtection(t *testing.T) {
	t.Parallel()
	peer := domain.PeerIdentityFromWire("1111111111111111111111111111111111111111")
	self := "2222222222222222222222222222222222222222"
	message := func(id string, protection domain.MessageProtection) DirectMessage {
		return DirectMessage{ID: id, Sender: domain.PeerIdentityFromWire(self), Recipient: peer,
			ReceiptStatus: MessageStatusSent, Protection: protection, Seq: 1}
	}
	layered := layeredProfile1ForTest(t)
	for _, tc := range []struct {
		name           string
		live, reloaded domain.MessageProtection
		want           domain.MessageProtection
	}{
		{"both classic", domain.ClassicMessageProtection(), domain.ClassicMessageProtection(), domain.ClassicMessageProtection()},
		{"reload corrects the echo", domain.ClassicMessageProtection(), layered, layered},
		{"reload without an answer keeps the live one", layered, domain.MessageProtection{}, layered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewConversationCache()
			id := testUUID(0xB1)
			cache.Load(peer, []DirectMessage{message(id, tc.live)}, 0)
			cache.Load(peer, []DirectMessage{message(id, tc.reloaded)}, 1)
			got := cache.Messages()
			if len(got) != 1 || got[0].Protection != tc.want {
				t.Fatalf("after reload = %+v, want protection %v", got, tc.want)
			}
		})
	}
}
