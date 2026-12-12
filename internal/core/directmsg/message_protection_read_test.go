package directmsg

import (
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// TestOpenForMessageReportsTheProtection: the reader hands back the
// classification it reached while opening, for both participants, so the
// application does not have to read the envelope a second time to learn
// what protected it.
func TestOpenForMessageReportsTheProtection(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	ref := layeredRef(alice, bob)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)

	classic, err := EncryptForMessageWithSignedReceipts(alice, dmRecipientOf(bob), domain.OutgoingDM{CreatedAt: domain.TimeOf(layerTestCreatedAt), Body: "classic"}, ref.Topic, ref.ID, true)
	if err != nil {
		t.Fatalf("EncryptForMessageWithSignedReceipts: %v", err)
	}
	layered := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "layered"})
	layeredProtection, err := domain.LayeredEnvelopeProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		encoded string
		body    string
		want    domain.EnvelopeProtection
	}{
		{"classic", classic, "classic", domain.ClassicEnvelopeProtection()},
		{"layered profile 1", layered, "layered", layeredProtection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, participant := range []*identity.Identity{bob, alice} {
				opened, err := reader.OpenForMessage(participant, ref, alicePub, tc.encoded)
				if err != nil {
					t.Fatalf("OpenForMessage(%s): %v", participant.Address, err)
				}
				if opened.Message == nil || opened.Message.Body != tc.body {
					t.Fatalf("OpenForMessage(%s) message = %+v", participant.Address, opened.Message)
				}
				if opened.Protection != tc.want {
					t.Fatalf("OpenForMessage(%s) protection = %v, want %v", participant.Address, opened.Protection, tc.want)
				}
			}
		})
	}
}

// TestOpenForMessageReportsNothingOnFailure: a read that did not produce a
// message produces no protection either — a caller acting on the pair never
// sees a classification beside a missing message.
func TestOpenForMessageReportsNothingOnFailure(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := layeredRef(alice, bob)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	layered := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "layered"})

	opened, err := ClassicEnvelopeReader().OpenForMessage(bob, ref, alicePub, layered)
	if !errors.Is(err, ErrLayerReaderUnavailable) {
		t.Fatalf("classic reader on a layered envelope = %v, want ErrLayerReaderUnavailable", err)
	}
	if opened.Message != nil || opened.Protection.Valid() {
		t.Fatalf("failed read returned %+v", opened)
	}

	rotated := rotateBoxKey(t, bob)
	opened, err = layerReaderForTest(t, layerTestNetwork).OpenForMessage(rotated, ref, alicePub, layered)
	if !errors.Is(err, ErrSealedUnreadable) {
		t.Fatalf("rotated recipient = %v, want ErrSealedUnreadable", err)
	}
	if opened.Message != nil || opened.Protection.Valid() {
		t.Fatalf("unreadable read returned %+v", opened)
	}
}
