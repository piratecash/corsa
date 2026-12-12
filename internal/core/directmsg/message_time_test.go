package directmsg

import (
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// message_time_test.go pins where the time inside a sealed message comes
// from: the message's own CreatedAt, the moment its author wrote it. A held
// message is sealed later than it was written, and a time read from the
// clock at sealing would move it in the recipient's history.

var messageTimeWritten = time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)

func TestSealedPlaintextCarriesTheMessageTime(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := domain.MessageRef{Topic: "dm", ID: string(layerTestID), Sender: alice.Address, Recipient: bob.Address}
	msg := domain.OutgoingDM{Body: "written earlier", CreatedAt: domain.TimeOf(messageTimeWritten)}
	alicePub := identity.PublicKeyBase64(alice.PublicKey)

	seals := map[string]func() (string, error){
		"classic with signed receipts": func() (string, error) {
			return EncryptForMessageWithSignedReceipts(alice, dmRecipientOf(bob), msg, ref.Topic, ref.ID, true)
		},
		"classic bound": func() (string, error) {
			return EncryptForMessage(alice, dmRecipientOf(bob), msg, ref.Topic, ref.ID)
		},
		"classic unbound": func() (string, error) {
			return EncryptForParticipants(alice, dmRecipientOf(bob), msg)
		},
		"layered": func() (string, error) {
			return EncryptLayeredForMessage(alice, dmRecipientOf(bob), msg, layeredOpts(t, alice, bob))
		},
	}
	reader := layerReaderForTest(t, layerTestNetwork)
	for name, seal := range seals {
		encoded, err := seal()
		if err != nil {
			t.Fatalf("%s: seal: %v", name, err)
		}
		plain, err := reader.DecryptForMessage(bob, ref, alicePub, encoded)
		if err != nil {
			t.Fatalf("%s: read: %v", name, err)
		}
		if !plain.CreatedAt.Equal(messageTimeWritten) {
			t.Fatalf("%s: sealed time %v, want the message's %v", name, plain.CreatedAt, messageTimeWritten)
		}
	}
}

func TestSealRefusesAMessageWithoutItsTime(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	msg := domain.OutgoingDM{Body: "no time"}
	seals := map[string]func() (string, error){
		"classic with signed receipts": func() (string, error) {
			return EncryptForMessageWithSignedReceipts(alice, dmRecipientOf(bob), msg, "dm", string(layerTestID), true)
		},
		"classic bound": func() (string, error) {
			return EncryptForMessage(alice, dmRecipientOf(bob), msg, "dm", string(layerTestID))
		},
		"classic unbound": func() (string, error) {
			return EncryptForParticipants(alice, dmRecipientOf(bob), msg)
		},
		"layered": func() (string, error) {
			return EncryptLayeredForMessage(alice, dmRecipientOf(bob), msg, layeredOpts(t, alice, bob))
		},
	}
	for name, seal := range seals {
		encoded, err := seal()
		if !errors.Is(err, ErrMessageTimeMissing) || encoded != "" {
			t.Fatalf("%s: seal without a time = %q, %v; want ErrMessageTimeMissing", name, encoded, err)
		}
	}
}
