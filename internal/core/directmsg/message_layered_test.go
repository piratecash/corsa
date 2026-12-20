package directmsg

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/layered"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

const (
	layerTestNetwork = domain.NetworkID("corsa-layer-test")
	layerTestID      = domain.MessageID("2f7c51e8-6a0b-4c1d-9e3f-5a6b7c8d9e0f")
)

var layerTestCreatedAt = time.Date(2026, 12, 12, 10, 30, 0, 0, time.UTC)

func layerKeyOf(t *testing.T, id *identity.Identity) domain.LayerPublicKey {
	t.Helper()
	key, err := id.LayerEncapsulationKey(layerTestNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatalf("LayerEncapsulationKey: %v", err)
	}
	return key
}

func dmRecipientOf(id *identity.Identity) domain.DMRecipient {
	return domain.DMRecipient{Address: domain.PeerIdentityFromWire(id.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(id.BoxPublicKey)}
}

func layeredOpts(t *testing.T, author, recipient *identity.Identity) LayeredMessageOpts {
	t.Helper()
	return LayeredMessageOpts{
		Network:           layerTestNetwork,
		MessageID:         layerTestID,
		RecipientLayerKey: layerKeyOf(t, recipient),
		AuthorLayerKey:    layerKeyOf(t, author),
	}
}

func layeredRef(author, recipient *identity.Identity) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: string(layerTestID), Sender: author.Address, Recipient: recipient.Address}
}

func sealLayeredForTest(t *testing.T, author, recipient *identity.Identity, msg domain.OutgoingDM) string {
	t.Helper()
	msg.CreatedAt = domain.TimeOf(layerTestCreatedAt)
	encoded, err := EncryptLayeredForMessage(author, dmRecipientOf(recipient), msg, layeredOpts(t, author, recipient))
	if err != nil {
		t.Fatalf("EncryptLayeredForMessage: %v", err)
	}
	return encoded
}

// sealLayeredPlainForTest seals an arbitrary inner plaintext, so a test can
// produce what an author with a broken implementation would sign.
func sealLayeredPlainForTest(t *testing.T, author, recipient *identity.Identity, plain []byte) string {
	t.Helper()
	encoded, err := sealLayeredEnvelope(author, dmRecipientOf(recipient), plain, layeredOpts(t, author, recipient))
	if err != nil {
		t.Fatalf("sealLayeredEnvelope: %v", err)
	}
	return encoded
}

func layerReaderForTest(t *testing.T, network domain.NetworkID) EnvelopeReader {
	t.Helper()
	reader, err := NewEnvelopeReader(network)
	if err != nil {
		t.Fatalf("NewEnvelopeReader: %v", err)
	}
	return reader
}

func decodeEnvelopeForTest(t *testing.T, encoded string) sealedEnvelope {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	var envelope sealedEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	return envelope
}

// resignForTest applies mutate and signs the result with the author's key:
// what the author's own (broken) implementation would put on the wire.
func resignForTest(t *testing.T, author *identity.Identity, encoded string, mutate func(*sealedEnvelope)) string {
	t.Helper()
	envelope := decodeEnvelopeForTest(t, encoded)
	mutate(&envelope)
	resigned, err := signEnvelope(author, envelope)
	if err != nil {
		t.Fatalf("signEnvelope: %v", err)
	}
	return resigned
}

// rewriteForTest applies mutate and keeps the original signature: what an
// intermediary without the author's key can do.
func rewriteForTest(t *testing.T, encoded string, mutate func(*sealedEnvelope)) string {
	t.Helper()
	envelope := decodeEnvelopeForTest(t, encoded)
	mutate(&envelope)
	raw, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func layerBlobForTest(t *testing.T, data string) []byte {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(data, "lp1."))
	if err != nil {
		t.Fatalf("decode blob: %v", err)
	}
	return raw
}

func encodeLayerBlobForTest(raw []byte) string {
	return "lp1." + base64.RawURLEncoding.EncodeToString(raw)
}

// flipBlobByte returns the copy's data with one byte of the decoded blob
// flipped; offset counts from the start of kind ∥ gen ∥ enc ∥ outer.
func flipBlobByte(t *testing.T, data string, offset int) string {
	t.Helper()
	raw := layerBlobForTest(t, data)
	raw[offset] ^= 0x01
	return encodeLayerBlobForTest(raw)
}

func innerPlainForTest(t *testing.T, author, recipient *identity.Identity, mutate func(*v1PlainMessage)) []byte {
	t.Helper()
	message := v1PlainMessage{
		PlainMessage:   PlainMessage{Body: "inner", CreatedAt: layerTestCreatedAt},
		Ref:            &v1MessageRef{Topic: "dm", ID: string(layerTestID), Sender: author.Address, Recipient: recipient.Address},
		SignedReceipts: true,
	}
	mutate(&message)
	plain, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("marshal inner: %v", err)
	}
	return plain
}

func requireOnlyClass(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	for _, other := range []error{ErrLayerEnvelopeInvalid, ErrSealedUnreadable, ErrEnvelopeAuth, ErrEnvelopeMalformed, ErrLayerReaderUnavailable} {
		if other != want && errors.Is(err, other) {
			t.Fatalf("err = %v also matches %v: the classes must not overlap", err, other)
		}
	}
}

// TestLayeredRoundTrip: the recipient reads the recipient copy, the author
// reads its own copy, and a message to oneself is read through the
// recipient role. Both copies carry the outer layer.
func TestLayeredRoundTrip(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	msg := domain.OutgoingDM{Body: "квантовый привет <&>", ReplyTo: "0b7d81f2-9c48-4a6e-9d10-0000000000aa"}

	for name, pair := range map[string]struct{ author, recipient *identity.Identity }{
		"alice to bob":  {alice, bob},
		"alice to self": {alice, alice},
	} {
		t.Run(name, func(t *testing.T) {
			encoded := sealLayeredForTest(t, pair.author, pair.recipient, msg)
			envelope := decodeEnvelopeForTest(t, encoded)
			if !strings.HasPrefix(envelope.Recipient.Data, "lp1.") || !strings.HasPrefix(envelope.Sender.Data, "lp1.") {
				t.Fatal("a copy is missing the outer layer")
			}
			ref := layeredRef(pair.author, pair.recipient)
			authorKey := identity.PublicKeyBase64(pair.author.PublicKey)
			for _, participant := range []*identity.Identity{pair.recipient, pair.author} {
				plain, err := reader.DecryptForMessage(participant, ref, authorKey, encoded)
				if err != nil {
					t.Fatalf("DecryptForMessage(%s): %v", participant.Address, err)
				}
				if plain.Body != msg.Body || plain.ReplyTo != string(msg.ReplyTo) || !plain.CreatedAt.Equal(layerTestCreatedAt) || !plain.SignedReceiptRequired {
					t.Fatalf("plain = %+v", plain)
				}
			}
			policy, err := reader.DataEnvelopeReceiptPolicy(pair.recipient, ref, authorKey, encoded)
			if err != nil || policy != domain.ReceiptSignatureLayeredStrict {
				t.Fatalf("DataEnvelopeReceiptPolicy = %v, %v; want layered_strict", policy, err)
			}
			for _, participant := range []*identity.Identity{pair.recipient, pair.author} {
				if _, policy, err := reader.ReadForMessage(participant, ref, authorKey, encoded); err != nil || policy != domain.ReceiptSignatureLayeredStrict {
					t.Fatalf("ReadForMessage(%s) policy = %v, %v; want layered_strict", participant.Address, policy, err)
				}
			}
			if err := reader.VerifyDataEnvelopeForRecipient(pair.recipient, ref, authorKey, encoded); err != nil {
				t.Fatalf("VerifyDataEnvelopeForRecipient: %v", err)
			}
			inspection, err := InspectEnvelope(ref.Sender, authorKey, ref.Recipient, encoded)
			if err != nil {
				t.Fatalf("InspectEnvelope: %v", err)
			}
			if profile, ok := inspection.Protection.LayerProfile(); !ok || profile != domain.LayerProfile1 {
				t.Fatalf("protection = %v, want layered profile 1", inspection.Protection)
			}
		})
	}
}

// TestLayeredAuthorCopyIsSealedForTheAuthorRole: the author copy opens only
// under the author role and the author's key, never under the recipient
// role, so a copy moved into the other slot is refused.
func TestLayeredAuthorCopyIsSealedForTheAuthorRole(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "roles"})
	ref := layeredRef(alice, bob)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)

	// Signed by the author: the copies swapped slots. Each reader now finds
	// the other role's copy in its own slot.
	swapped := resignForTest(t, alice, encoded, func(e *sealedEnvelope) { e.Recipient, e.Sender = e.Sender, e.Recipient })
	for _, participant := range []*identity.Identity{bob, alice} {
		_, err := reader.DecryptForMessage(participant, ref, alicePub, swapped)
		requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
	}

	// The same holds for a message to oneself, where both copies are sealed
	// to one key and only the role tells them apart.
	self := sealLayeredForTest(t, alice, alice, domain.OutgoingDM{Body: "self"})
	selfSwapped := resignForTest(t, alice, self, func(e *sealedEnvelope) { e.Recipient = e.Sender })
	_, err := reader.DecryptForMessage(alice, layeredRef(alice, alice), alicePub, selfSwapped)
	requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
}

// TestLayeredAuthorSignedCorruption: content the author signed but that a
// correct implementation never produces is a final refusal
// (ErrLayerEnvelopeInvalid), except a missing inner reference, which is
// classed with the reference checks (ErrEnvelopeAuth).
func TestLayeredAuthorSignedCorruption(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "corrupt me"})
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	classic := decodeEnvelopeForTest(t, sealTestEnvelope(t, alice, bob, "classic", ""))

	setGen := func(gen uint64) func(*sealedEnvelope) {
		return func(e *sealedEnvelope) {
			for _, part := range []*sealedPart{&e.Recipient, &e.Sender} {
				raw := layerBlobForTest(t, part.Data)
				binary.BigEndian.PutUint64(raw[1:9], gen)
				part.Data = encodeLayerBlobForTest(raw)
			}
		}
	}
	cases := map[string]struct {
		mutate func(*sealedEnvelope)
		also   error
	}{
		"corrupt enc": {mutate: func(e *sealedEnvelope) { e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, 9) }, also: layered.ErrLayerOpenFailed},
		"corrupt outer": {mutate: func(e *sealedEnvelope) {
			e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, len(layerBlobForTest(t, e.Recipient.Data))-1)
		}, also: layered.ErrLayerOpenFailed},
		"blob too short": {mutate: func(e *sealedEnvelope) {
			e.Recipient.Data = encodeLayerBlobForTest(layerBlobForTest(t, e.Recipient.Data)[:layered.BlobOverhead-1])
		}, also: layered.ErrLayerBlobInvalid},
		"non-canonical blob text": {mutate: func(e *sealedEnvelope) { e.Recipient.Data += "\n" }, also: layered.ErrLayerBlobInvalid},
		"mixed prefixes":          {mutate: func(e *sealedEnvelope) { e.Sender = classic.Sender }},
		"unknown profile": {mutate: func(e *sealedEnvelope) {
			e.Recipient.Data = "lp2." + strings.TrimPrefix(e.Recipient.Data, "lp1.")
			e.Sender.Data = "lp2." + strings.TrimPrefix(e.Sender.Data, "lp1.")
		}},
		"gen 3":               {mutate: setGen(3), also: domain.ErrUnsupportedLayerGeneration},
		"gen 0":               {mutate: setGen(0), also: domain.ErrInvalidLayerGeneration},
		"malformed ephemeral": {mutate: func(e *sealedEnvelope) { e.Recipient.Ephemeral = e.Recipient.Ephemeral[:20] }},
		"malformed nonce":     {mutate: func(e *sealedEnvelope) { e.Recipient.Nonce = "not*base64" }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			corrupted := resignForTest(t, alice, encoded, tc.mutate)
			_, err := reader.DecryptForMessage(bob, layeredRef(alice, bob), alicePub, corrupted)
			requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
			if tc.also != nil && !errors.Is(err, tc.also) {
				t.Fatalf("err = %v, want it to also match %v", err, tc.also)
			}
			if _, err := reader.DataEnvelopeReceiptPolicy(bob, layeredRef(alice, bob), alicePub, corrupted); !errors.Is(err, ErrLayerEnvelopeInvalid) {
				t.Fatalf("DataEnvelopeReceiptPolicy = %v, want ErrLayerEnvelopeInvalid", err)
			}
		})
	}

	plainCases := map[string]struct {
		plain []byte
		want  error
	}{
		"signed_receipts=false":         {innerPlainForTest(t, alice, bob, func(m *v1PlainMessage) { m.SignedReceipts = false }), ErrLayerEnvelopeInvalid},
		"inner not JSON":                {[]byte("not json"), ErrLayerEnvelopeInvalid},
		"no message_ref":                {innerPlainForTest(t, alice, bob, func(m *v1PlainMessage) { m.Ref = nil }), ErrEnvelopeAuth},
		"message_ref of another sender": {innerPlainForTest(t, alice, bob, func(m *v1PlainMessage) { m.Ref.Sender = bob.Address }), ErrEnvelopeAuth},
	}
	for name, tc := range plainCases {
		t.Run(name, func(t *testing.T) {
			sealed := sealLayeredPlainForTest(t, alice, bob, tc.plain)
			_, err := reader.DecryptForMessage(bob, layeredRef(alice, bob), alicePub, sealed)
			requireOnlyClass(t, err, tc.want)
		})
	}
}

// TestLayeredIntermediaryTampering: everything a node without the author's
// key can change is an authentication failure, never a final refusal: a
// final refusal sends a genuine notice, which an intermediary must not be
// able to cause.
func TestLayeredIntermediaryTampering(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "in transit"})
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	ref := layeredRef(alice, bob)

	envelopes := map[string]string{
		"swapped copies": rewriteForTest(t, encoded, func(e *sealedEnvelope) { e.Recipient, e.Sender = e.Sender, e.Recipient }),
		"corrupt enc":    rewriteForTest(t, encoded, func(e *sealedEnvelope) { e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, 9) }),
		"corrupt outer": rewriteForTest(t, encoded, func(e *sealedEnvelope) {
			e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, len(layerBlobForTest(t, e.Recipient.Data))-1)
		}),
		"stripped layer": rewriteForTest(t, encoded, func(e *sealedEnvelope) {
			e.Recipient.Data = strings.TrimPrefix(e.Recipient.Data, "lp1.")
			e.Sender.Data = strings.TrimPrefix(e.Sender.Data, "lp1.")
		}),
	}
	for name, tampered := range envelopes {
		t.Run(name, func(t *testing.T) {
			_, err := reader.DecryptForMessage(bob, ref, alicePub, tampered)
			requireOnlyClass(t, err, ErrEnvelopeAuth)
		})
	}

	otherID := ref
	otherID.ID = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"
	otherTopic := ref
	otherTopic.Topic = "dm-control"
	noTopic := ref
	noTopic.Topic = ""
	noID := ref
	noID.ID = ""
	for name, frame := range map[string]domain.MessageRef{"frame id": otherID, "frame topic": otherTopic, "empty topic": noTopic, "empty id": noID} {
		t.Run(name, func(t *testing.T) {
			_, err := reader.DecryptForMessage(bob, frame, alicePub, encoded)
			requireOnlyClass(t, err, ErrEnvelopeAuth)
			if _, err := reader.DataEnvelopeReceiptPolicy(bob, frame, alicePub, encoded); !errors.Is(err, ErrEnvelopeAuth) {
				t.Fatalf("DataEnvelopeReceiptPolicy = %v, want ErrEnvelopeAuth", err)
			}
		})
	}
}

// TestLayeredReaderClasses covers the remaining rows of the read table.
func TestLayeredReaderClasses(t *testing.T) {
	t.Parallel()
	alice, bob, carol := newEnvelopeIdentity(t), newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "classes"})
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	ref := layeredRef(alice, bob)

	t.Run("other network fails the outer layer", func(t *testing.T) {
		_, err := layerReaderForTest(t, "corsa-other-network").DecryptForMessage(bob, ref, alicePub, encoded)
		requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
	})
	t.Run("identity outside the pair", func(t *testing.T) {
		_, err := layerReaderForTest(t, layerTestNetwork).DecryptForMessage(carol, ref, alicePub, encoded)
		requireOnlyClass(t, err, ErrEnvelopeAuth)
	})
	t.Run("outer opened, inner did not", func(t *testing.T) {
		reader := layerReaderForTest(t, layerTestNetwork)
		rotated := rotateBoxKey(t, bob)
		_, err := reader.DecryptForMessage(rotated, ref, alicePub, encoded)
		requireOnlyClass(t, err, ErrSealedUnreadable)
		policy, err := reader.DataEnvelopeReceiptPolicy(rotated, ref, alicePub, encoded)
		if err != nil || policy != domain.ReceiptSignatureLayeredStrict {
			t.Fatalf("DataEnvelopeReceiptPolicy = %v, %v; profile 1 is layered_strict without decryption", policy, err)
		}
		if _, policy, err := reader.ReadForMessage(rotated, ref, alicePub, encoded); !errors.Is(err, ErrSealedUnreadable) || policy != domain.ReceiptSignatureLayeredStrict {
			t.Fatalf("ReadForMessage policy = %v, %v; want layered_strict with ErrSealedUnreadable", policy, err)
		}
	})
	t.Run("forged signature", func(t *testing.T) {
		_, err := layerReaderForTest(t, layerTestNetwork).DecryptForMessage(bob, ref, identity.PublicKeyBase64(carol.PublicKey), encoded)
		requireOnlyClass(t, err, ErrEnvelopeAuth)
	})
	t.Run("control command in a data envelope", func(t *testing.T) {
		plain := innerPlainForTest(t, alice, bob, func(m *v1PlainMessage) { m.Command = string(domain.DMCommandDecryptFailed) })
		sealed := sealLayeredPlainForTest(t, alice, bob, plain)
		if _, err := layerReaderForTest(t, layerTestNetwork).DataEnvelopeReceiptPolicy(bob, ref, alicePub, sealed); !errors.Is(err, ErrEnvelopeAuth) {
			t.Fatalf("DataEnvelopeReceiptPolicy = %v, want ErrEnvelopeAuth", err)
		}
	})
	t.Run("legacy entry points refuse instead of misclassifying", func(t *testing.T) {
		_, err := DecryptForMessage(bob, ref, alicePub, encoded)
		requireOnlyClass(t, err, ErrLayerReaderUnavailable)
		if _, err := DataEnvelopeReceiptPolicy(bob, ref, alicePub, encoded); !errors.Is(err, ErrLayerReaderUnavailable) {
			t.Fatalf("DataEnvelopeReceiptPolicy = %v, want ErrLayerReaderUnavailable", err)
		}
		if _, err := (EnvelopeReader{}).DecryptForMessage(bob, ref, alicePub, encoded); !errors.Is(err, ErrLayerReaderUnavailable) {
			t.Fatalf("zero EnvelopeReader = %v, want ErrLayerReaderUnavailable", err)
		}
	})
	t.Run("reader refuses an invalid network", func(t *testing.T) {
		if _, err := NewEnvelopeReader(""); !errors.Is(err, domain.ErrInvalidNetworkID) {
			t.Fatalf("NewEnvelopeReader(\"\") = %v, want ErrInvalidNetworkID", err)
		}
	})
}

// TestClassicThroughReaderUnchanged: the network-bound reader reads classic
// envelopes exactly like the legacy entry points.
func TestClassicThroughReaderUnchanged(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	ref := layeredRef(alice, bob)

	bound, err := EncryptForMessageWithSignedReceipts(alice, dmRecipientOf(bob), domain.OutgoingDM{CreatedAt: domain.TimeOf(layerTestCreatedAt), Body: "bound"}, ref.Topic, ref.ID, true)
	if err != nil {
		t.Fatalf("EncryptForMessageWithSignedReceipts: %v", err)
	}
	unbound := sealTestEnvelope(t, alice, bob, "unbound", "")
	for name, encoded := range map[string]string{"bound": bound, "unbound": unbound} {
		t.Run(name, func(t *testing.T) {
			for _, participant := range []*identity.Identity{bob, alice} {
				viaReader, readerErr := reader.DecryptForMessage(participant, ref, alicePub, encoded)
				legacy, legacyErr := DecryptForMessage(participant, ref, alicePub, encoded)
				if readerErr != nil || legacyErr != nil || viaReader.Body != legacy.Body || viaReader.SignedReceiptRequired != legacy.SignedReceiptRequired {
					t.Fatalf("reader = %+v, %v; legacy = %+v, %v", viaReader, readerErr, legacy, legacyErr)
				}
			}
			inspection, err := InspectEnvelope(ref.Sender, alicePub, ref.Recipient, encoded)
			if err != nil || !inspection.Protection.IsClassic() {
				t.Fatalf("InspectEnvelope = %+v, %v; want classic", inspection, err)
			}
		})
	}
	rotated := rotateBoxKey(t, bob)
	_, readerErr := reader.DecryptForMessage(rotated, ref, alicePub, bound)
	_, legacyErr := DecryptForMessage(rotated, ref, alicePub, bound)
	if !errors.Is(readerErr, ErrSealedUnreadable) || !errors.Is(legacyErr, ErrSealedUnreadable) {
		t.Fatalf("unreadable classic: reader %v, legacy %v", readerErr, legacyErr)
	}
	policy, err := reader.DataEnvelopeReceiptPolicy(rotated, ref, alicePub, bound)
	if err != nil || policy != domain.ReceiptSignatureUnsigned {
		t.Fatalf("classic unreadable receipt policy = %v, %v; want unsigned, nil as before", policy, err)
	}
	for name, tc := range map[string]struct {
		encoded string
		want    domain.ReceiptSignaturePolicy
	}{
		"signed receipts requested": {bound, domain.ReceiptSignatureNegotiated},
		"legacy":                    {unbound, domain.ReceiptSignatureUnsigned},
	} {
		if policy, err := reader.DataEnvelopeReceiptPolicy(bob, ref, alicePub, tc.encoded); err != nil || policy != tc.want {
			t.Fatalf("%s: DataEnvelopeReceiptPolicy = %v, %v; want %v", name, policy, err, tc.want)
		}
		if _, policy, err := reader.ReadForMessage(alice, ref, alicePub, tc.encoded); err != nil || policy != tc.want {
			t.Fatalf("%s: ReadForMessage(author) = %v, %v; want %v", name, policy, err, tc.want)
		}
	}
}

// innerSizeBody returns a body whose inner JSON is exactly size bytes,
// filled with unit (escaped or multibyte runes count as several bytes).
func innerSizeBody(t *testing.T, author, recipient *identity.Identity, size int, unit string) domain.OutgoingDM {
	t.Helper()
	ref := v1MessageRef{Topic: "dm", ID: string(layerTestID), Sender: author.Address, Recipient: recipient.Address}
	empty, err := marshalV1Plain(domain.OutgoingDM{}, &ref, true, layerTestCreatedAt)
	if err != nil {
		t.Fatalf("marshalV1Plain: %v", err)
	}
	unitBytes, err := json.Marshal(unit)
	if err != nil {
		t.Fatalf("marshal unit: %v", err)
	}
	unitSize := len(unitBytes) - 2
	room := size - len(empty)
	body := strings.Repeat(unit, room/unitSize) + strings.Repeat("a", room%unitSize)
	msg := domain.OutgoingDM{Body: body, CreatedAt: domain.TimeOf(layerTestCreatedAt)}
	full, err := marshalV1Plain(msg, &ref, true, layerTestCreatedAt)
	if err != nil || len(full) != size {
		t.Fatalf("inner JSON = %d bytes, want %d (%v)", len(full), size, err)
	}
	return msg
}

// TestLayeredSizeBoundary pins docs/protocol/layered-encryption.md §11: 17 137 bytes of inner JSON
// fit (body 65 535), 17 138 do not (body 65 538), whatever the text is made of.
func TestLayeredSizeBoundary(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	for _, unit := range []string{"a", "ж", "<", "😀"} {
		t.Run(unit, func(t *testing.T) {
			fits := innerSizeBody(t, alice, bob, 17137, unit)
			encoded, err := EncryptLayeredForMessage(alice, dmRecipientOf(bob), fits, layeredOpts(t, alice, bob))
			if err != nil || len(encoded) != 65535 {
				t.Fatalf("17 137-byte inner JSON: %d bytes, %v; want 65 535", len(encoded), err)
			}
			plain, err := reader.DecryptForMessage(bob, layeredRef(alice, bob), alicePub, encoded)
			if err != nil || plain.Body != fits.Body {
				t.Fatalf("boundary message unreadable: %v", err)
			}
			over := innerSizeBody(t, alice, bob, 17138, unit)
			encoded, err = EncryptLayeredForMessage(alice, dmRecipientOf(bob), over, layeredOpts(t, alice, bob))
			if !errors.Is(err, ErrEnvelopeTooLarge) || encoded != "" {
				t.Fatalf("17 138-byte inner JSON = %d bytes, %v; want ErrEnvelopeTooLarge", len(encoded), err)
			}
			unchecked, err := sealLayeredEnvelope(alice, dmRecipientOf(bob), mustInnerPlain(t, alice, bob, over), layeredOpts(t, alice, bob))
			if err != nil || len(unchecked) != 65538 {
				t.Fatalf("unchecked 17 138-byte envelope = %d bytes, %v; want 65 538", len(unchecked), err)
			}
			// The author signed an envelope over the limit: a final refusal.
			_, err = reader.DecryptForMessage(bob, layeredRef(alice, bob), alicePub, unchecked)
			requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
		})
	}
}

func mustInnerPlain(t *testing.T, author, recipient *identity.Identity, msg domain.OutgoingDM) []byte {
	t.Helper()
	ref := v1MessageRef{Topic: "dm", ID: string(layerTestID), Sender: author.Address, Recipient: recipient.Address}
	plain, err := marshalV1Plain(msg, &ref, true, layerTestCreatedAt)
	if err != nil {
		t.Fatalf("marshalV1Plain: %v", err)
	}
	return plain
}

// TestLayeredOversizeByteVariantIsNotFinal: padding a genuine envelope past
// the limit with JSON whitespace does not touch the signature. The size is
// judged on the signed form, so an intermediary cannot turn a genuine
// envelope into a final refusal.
func TestLayeredOversizeByteVariantIsNotFinal(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	encoded, err := EncryptLayeredForMessage(alice, dmRecipientOf(bob), innerSizeBody(t, alice, bob, 17137, "a"), layeredOpts(t, alice, bob))
	if err != nil {
		t.Fatalf("EncryptLayeredForMessage: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	padded := base64.RawURLEncoding.EncodeToString(append(bytes.Repeat([]byte(" "), 64), raw...))
	if len(padded) <= domain.MaxRelayMessageBodyBytes {
		t.Fatalf("padded variant is %d bytes, not over the limit", len(padded))
	}
	if _, err := reader.DecryptForMessage(bob, layeredRef(alice, bob), alicePub, padded); err != nil {
		t.Fatalf("byte variant of a genuine envelope refused: %v", err)
	}
}

// TestEncryptLayeredRefusesInvalidRequests: nothing is sealed for a request
// that would produce an envelope no reader accepts.
func TestEncryptLayeredRefusesInvalidRequests(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	msg := domain.OutgoingDM{Body: "refuse", CreatedAt: domain.TimeOf(layerTestCreatedAt)}
	cases := map[string]struct {
		mutate func(*LayeredMessageOpts, *domain.OutgoingDM)
		want   error
	}{
		"no created_at":      {func(_ *LayeredMessageOpts, m *domain.OutgoingDM) { m.CreatedAt = domain.OptionalTime{} }, ErrMessageTimeMissing},
		"malformed id":       {func(o *LayeredMessageOpts, _ *domain.OutgoingDM) { o.MessageID = "message-id" }, ErrLayeredSendInvalid},
		"invalid network":    {func(o *LayeredMessageOpts, _ *domain.OutgoingDM) { o.Network = "" }, ErrLayeredSendInvalid},
		"author key foreign": {func(o *LayeredMessageOpts, _ *domain.OutgoingDM) { o.AuthorLayerKey = o.RecipientLayerKey }, ErrLayeredSendInvalid},
		"control command":    {func(_ *LayeredMessageOpts, m *domain.OutgoingDM) { m.Command = domain.DMCommandDecryptFailed }, ErrLayeredSendInvalid},
		"recipient key broken": {func(o *LayeredMessageOpts, _ *domain.OutgoingDM) {
			o.RecipientLayerKey.EK = o.RecipientLayerKey.EK[:10]
		}, layered.ErrLayerKeyInvalid},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			opts, request := layeredOpts(t, alice, bob), msg
			tc.mutate(&opts, &request)
			if encoded, err := EncryptLayeredForMessage(alice, dmRecipientOf(bob), request, opts); !errors.Is(err, tc.want) || encoded != "" {
				t.Fatalf("EncryptLayeredForMessage = %q, %v; want %v", encoded, err, tc.want)
			}
		})
	}
}

func fingerprintForTest(t *testing.T, author *identity.Identity, recipient *identity.Identity, encoded string) domain.EnvelopeFingerprint {
	t.Helper()
	inspection, err := InspectEnvelope(author.Address, identity.PublicKeyBase64(author.PublicKey), recipient.Address, encoded)
	if err != nil {
		t.Fatalf("InspectEnvelope: %v", err)
	}
	return inspection.Fingerprint
}

// TestEnvelopeFingerprint pins what the fingerprint is computed from — the
// parse the signature was verified against — and what byte variants of one
// genuine envelope do to it.
func TestEnvelopeFingerprint(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "fingerprint"})
	envelope := decodeEnvelopeForTest(t, encoded)
	unsigned, err := marshalUnsignedEnvelope(envelope)
	if err != nil {
		t.Fatalf("marshalUnsignedEnvelope: %v", err)
	}
	signature, err := base64.RawURLEncoding.DecodeString(envelope.Signature)
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	want := domain.EnvelopeFingerprint(sha256.Sum256(append(bytes.Clone(unsigned), signature...)))
	if got := fingerprintForTest(t, alice, bob, encoded); got != want {
		t.Fatalf("fingerprint = %s, want SHA-256(unsigned ∥ signature) = %s", got, want)
	}
	if other := fingerprintForTest(t, alice, bob, sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "fingerprint"})); other == want {
		t.Fatal("two distinct envelopes share a fingerprint")
	}

	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	text := string(raw)
	sigText := envelope.Signature
	alphabet := "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, sigText[len(sigText)-1])
	trailingBits := sigText[:len(sigText)-1] + string(alphabet[last|0x03])
	if trailingBits == sigText {
		t.Fatal("signature already has non-zero trailing bits")
	}

	// Accepted variants: transit can produce them without the author's key,
	// and they keep the fingerprint because it is computed from the parse.
	accepted := map[string]string{
		"line break in body base64": encoded[:100] + "\n" + encoded[100:],
		"key case":                  base64.RawURLEncoding.EncodeToString([]byte(strings.Replace(strings.Replace(text, `"version"`, `"VERSION"`, 1), `"data"`, `"Data"`, 1))),
		"whitespace":                base64.RawURLEncoding.EncodeToString([]byte(strings.ReplaceAll(text, `,"`, ` ,  "`))),
		"duplicate key":             base64.RawURLEncoding.EncodeToString([]byte(`{"to":"` + alice.Address + `",` + text[1:])),
		"signature trailing bits":   base64.RawURLEncoding.EncodeToString([]byte(strings.Replace(text, sigText, trailingBits, 1))),
	}
	for name, variant := range accepted {
		t.Run(name, func(t *testing.T) {
			if variant == encoded {
				t.Fatal("variant is identical to the original")
			}
			if got := fingerprintForTest(t, alice, bob, variant); got != want {
				t.Fatalf("fingerprint of a byte variant = %s, want %s", got, want)
			}
		})
	}

	// Refused variants: a line break inside a signed string changes the
	// decoded string, so the signature no longer verifies.
	envelope.Recipient.Data = envelope.Recipient.Data[:50] + "\n" + envelope.Recipient.Data[50:]
	refused := rewriteForTest(t, encoded, func(e *sealedEnvelope) { *e = envelope })
	if _, err := InspectEnvelope(alice.Address, identity.PublicKeyBase64(alice.PublicKey), bob.Address, refused); !errors.Is(err, ErrEnvelopeAuth) {
		t.Fatalf("line break inside data = %v, want ErrEnvelopeAuth", err)
	}
}

// TestInspectEnvelopeKeepsFingerprintOnRefusal: a classification refusal
// still reports the fingerprint, because the final refusal is keyed by it.
func TestInspectEnvelopeKeepsFingerprintOnRefusal(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "mixed"})
	classic := decodeEnvelopeForTest(t, sealTestEnvelope(t, alice, bob, "classic", ""))
	mixed := resignForTest(t, alice, encoded, func(e *sealedEnvelope) { e.Sender = classic.Sender })
	inspection, err := InspectEnvelope(alice.Address, identity.PublicKeyBase64(alice.PublicKey), bob.Address, mixed)
	requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
	if inspection.Fingerprint.IsZero() || inspection.Protection.Valid() {
		t.Fatalf("inspection = %+v; want a fingerprint and no protection", inspection)
	}
}

// TestLayeredEnvelopeCarriesNoSecret: the envelope and the error of every
// refusal path are scanned for every private key, seed and seed_gen of both
// participants in every encoding.
func TestLayeredEnvelopeCarriesNoSecret(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	secrets := secretscan.Secrets{}
	for i, id := range []*identity.Identity{alice, bob} {
		label := fmt.Sprintf("identity-%d", i)
		secrets.AddEd25519(label, id.PrivateKey)
		secrets.Add(label+"/x25519-box", id.BoxPrivateKey.Bytes())
		if _, err := secrets.AddLayerKeygen(label, id.PrivateKey.Seed(), string(layerTestNetwork), 1); err != nil {
			t.Fatalf("recompute the layer key derivation: %v", err)
		}
	}
	if _, found := secrets.Find(fmt.Sprintf("%d", alice.PrivateKey.Seed())); !found {
		t.Fatal("the scanner does not see a seed rendered as a decimal byte list: it is inert")
	}

	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "secret-free"})
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	secrets.AssertValueAbsent(t, "envelope", encoded)
	secrets.AssertValueAbsent(t, "envelope JSON", string(raw))

	reader := layerReaderForTest(t, layerTestNetwork)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	ref := layeredRef(alice, bob)
	corrupt := resignForTest(t, alice, encoded, func(e *sealedEnvelope) { e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, 9) })
	_, invalidErr := reader.DecryptForMessage(bob, ref, alicePub, corrupt)
	_, unreadableErr := reader.DecryptForMessage(rotateBoxKey(t, bob), ref, alicePub, encoded)
	_, networkErr := layerReaderForTest(t, "corsa-other-network").DecryptForMessage(bob, ref, alicePub, encoded)
	opts := layeredOpts(t, alice, bob)
	opts.AuthorLayerKey = opts.RecipientLayerKey
	_, sendErr := EncryptLayeredForMessage(alice, dmRecipientOf(bob), domain.OutgoingDM{CreatedAt: domain.TimeOf(layerTestCreatedAt), Body: "x"}, opts)
	for name, err := range map[string]error{"invalid": invalidErr, "unreadable": unreadableErr, "network": networkErr, "send": sendErr} {
		if err == nil {
			t.Fatalf("%s path did not fail", name)
		}
		secrets.AssertValueAbsent(t, name+" error", err)
		secrets.AssertAbsent(t, name+" message", err.Error())
	}
}

// TestLayeredFrameChecksPrecedeLayers: an author-signed broken layer read
// under a tampered frame is an authentication failure. The frame checks run
// before the layers, so an intermediary that rewrites the topic or id of a
// broken envelope still cannot cause a final refusal for it.
func TestLayeredFrameChecksPrecedeLayers(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	reader := layerReaderForTest(t, layerTestNetwork)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "order"})
	broken := resignForTest(t, alice, encoded, func(e *sealedEnvelope) { e.Recipient.Data = flipBlobByte(t, e.Recipient.Data, 9) })
	alicePub := identity.PublicKeyBase64(alice.PublicKey)

	genuine := layeredRef(alice, bob)
	if _, err := reader.DecryptForMessage(bob, genuine, alicePub, broken); !errors.Is(err, ErrLayerEnvelopeInvalid) {
		t.Fatalf("genuine frame = %v, want ErrLayerEnvelopeInvalid", err)
	}
	wrongTopic := genuine
	wrongTopic.Topic = "dm-control"
	noID := genuine
	noID.ID = ""
	for name, frame := range map[string]domain.MessageRef{"topic": wrongTopic, "id": noID} {
		t.Run(name, func(t *testing.T) {
			_, err := reader.DecryptForMessage(bob, frame, alicePub, broken)
			requireOnlyClass(t, err, ErrEnvelopeAuth)
		})
	}
}

// TestLayeredReaderLocalFailureIsNotFinal: an identity that cannot derive its
// layer key fails for a reason of its own. That must not become the final
// refusal reserved for what the author signed.
func TestLayeredReaderLocalFailureIsNotFinal(t *testing.T) {
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "local failure"})
	withoutSeed := *bob
	withoutSeed.PrivateKey = nil
	reader := layerReaderForTest(t, layerTestNetwork)
	_, err := reader.DecryptForMessage(&withoutSeed, layeredRef(alice, bob), identity.PublicKeyBase64(alice.PublicKey), encoded)
	if !errors.Is(err, ErrLayerReaderUnavailable) {
		t.Fatalf("DecryptForMessage = %v, want ErrLayerReaderUnavailable", err)
	}
	if errors.Is(err, ErrLayerEnvelopeInvalid) || errors.Is(err, ErrSealedUnreadable) {
		t.Fatalf("DecryptForMessage = %v: a local failure classified as the envelope's", err)
	}
}

// TestSealedUnreadableNamesTheLayerOutcome: every unreadable copy reports
// what its reader learned about the outer layer, so the decrypt_failed
// notice states it instead of leaving it to the absence of a field. A
// layered envelope whose outer layer opened says so; a classic one says it
// has no layer; an error of another class has no outcome at all.
func TestSealedUnreadableNamesTheLayerOutcome(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	alicePub := identity.PublicKeyBase64(alice.PublicKey)
	ref := layeredRef(alice, bob)
	reader := layerReaderForTest(t, layerTestNetwork)
	rotated := rotateBoxKey(t, bob)

	layered := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "layered"})
	_, layeredErr := reader.DecryptForMessage(rotated, ref, alicePub, layered)
	classic, err := EncryptForMessageWithSignedReceipts(alice, dmRecipientOf(bob), domain.OutgoingDM{CreatedAt: domain.TimeOf(layerTestCreatedAt), Body: "classic"}, ref.Topic, ref.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	_, readerClassicErr := reader.DecryptForMessage(rotated, ref, alicePub, classic)
	_, legacyClassicErr := DecryptForMessage(rotated, ref, alicePub, classic)

	for name, tc := range map[string]struct {
		err  error
		want domain.LayerOpenOutcome
	}{
		"layered, inner did not open":    {layeredErr, domain.LayerOpenOuterOpened},
		"classic through the reader":     {readerClassicErr, domain.LayerOpenNotLayered},
		"classic through the legacy API": {legacyClassicErr, domain.LayerOpenNotLayered},
	} {
		if !errors.Is(tc.err, ErrSealedUnreadable) {
			t.Fatalf("%s: err = %v, want ErrSealedUnreadable", name, tc.err)
		}
		if got, ok := SealedUnreadableOutcome(tc.err); !ok || got != tc.want {
			t.Fatalf("%s: SealedUnreadableOutcome = %s, %v; want %s", name, got, ok, tc.want)
		}
	}
	for _, other := range []error{nil, ErrEnvelopeAuth, ErrLayerEnvelopeInvalid, ErrLayerReaderUnavailable} {
		if got, ok := SealedUnreadableOutcome(other); ok {
			t.Fatalf("SealedUnreadableOutcome(%v) = %s; an error of another class has no outcome", other, got)
		}
	}
}

// TestClassicEnvelopeReaderIsExplicit: the reader without a network is a
// named constructor, and it refuses a layered envelope as a local failure.
func TestClassicEnvelopeReaderIsExplicit(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	layered := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "needs a network"})
	reader := ClassicEnvelopeReader()
	if reader.ReadsLayers() {
		t.Fatal("the classic reader claims to read layers")
	}
	if !layerReaderForTest(t, layerTestNetwork).ReadsLayers() {
		t.Fatal("a network-bound reader does not read layers")
	}
	_, err := reader.DecryptForMessage(bob, layeredRef(alice, bob), identity.PublicKeyBase64(alice.PublicKey), layered)
	requireOnlyClass(t, err, ErrLayerReaderUnavailable)
}

// TestAdmissionKeepsFingerprintOnRefusal: the recipient's admission of a
// refused envelope returns the refusal class unchanged together with the
// fingerprint of the read that refused it, so the refusal is recorded
// without a second verification.
func TestAdmissionKeepsFingerprintOnRefusal(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	encoded := sealLayeredForTest(t, alice, bob, domain.OutgoingDM{Body: "mixed"})
	classic := decodeEnvelopeForTest(t, sealTestEnvelope(t, alice, bob, "classic", ""))
	mixed := resignForTest(t, alice, encoded, func(e *sealedEnvelope) { e.Sender = classic.Sender })
	reader := layerReaderForTest(t, layerTestNetwork)

	admission, err := reader.AdmitDataEnvelope(bob, layeredRef(alice, bob), identity.PublicKeyBase64(alice.PublicKey), mixed)
	requireOnlyClass(t, err, ErrLayerEnvelopeInvalid)
	inspection, _ := InspectEnvelope(alice.Address, identity.PublicKeyBase64(alice.PublicKey), bob.Address, mixed)
	if admission.Fingerprint.IsZero() || admission.Fingerprint != inspection.Fingerprint || admission.Policy.Valid() {
		t.Fatalf("admission = %+v; want fingerprint %s and no policy", admission, inspection.Fingerprint)
	}

	admission, err = reader.AdmitDataEnvelope(bob, layeredRef(alice, bob), identity.PublicKeyBase64(alice.PublicKey), encoded)
	if err != nil || admission.Policy != domain.ReceiptSignatureLayeredStrict || admission.Fingerprint != fingerprintForTest(t, alice, bob, encoded) {
		t.Fatalf("admission of a readable envelope = %+v, %v", admission, err)
	}
}

// TestLayeredInnerSizeCheckMatchesTheSeal: the check a pending message is
// held to at compose time, when the profile is not known yet, answers
// exactly what the seal will answer under the strictest profile — fits at
// MaxLayeredInnerJSONBytes, too large one byte past it.
func TestLayeredInnerSizeCheckMatchesTheSeal(t *testing.T) {
	t.Parallel()
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := domain.MessageRef{Topic: "dm", ID: string(layerTestID), Sender: alice.Address, Recipient: bob.Address}
	for _, unit := range []string{"a", "ж", "😀"} {
		t.Run(unit, func(t *testing.T) {
			fits := innerSizeBody(t, alice, bob, MaxLayeredInnerJSONBytes, unit)
			if err := CheckLayeredInnerSize(ref, fits); err != nil {
				t.Fatalf("inner JSON of %d bytes refused: %v", MaxLayeredInnerJSONBytes, err)
			}
			if _, err := EncryptLayeredForMessage(alice, dmRecipientOf(bob), fits, layeredOpts(t, alice, bob)); err != nil {
				t.Fatalf("the seal refused what the check let through: %v", err)
			}
			over := innerSizeBody(t, alice, bob, MaxLayeredInnerJSONBytes+1, unit)
			if err := CheckLayeredInnerSize(ref, over); !errors.Is(err, ErrEnvelopeTooLarge) {
				t.Fatalf("inner JSON of %d bytes = %v, want ErrEnvelopeTooLarge", MaxLayeredInnerJSONBytes+1, err)
			}
		})
	}
}

func TestMainnetLayeredMessageContexts(t *testing.T) {
	author, recipient := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := layeredRef(author, recipient)
	pub := identity.PublicKeyBase64(author.PublicKey)
	reader := StoredEnvelopeReader()
	msg := domain.OutgoingDM{Body: "transition", CreatedAt: domain.TimeOf(layerTestCreatedAt)}
	for _, tc := range []struct {
		network  domain.NetworkID
		from, to string
	}{
		{domain.LegacyMainnetID, legacyPrefix, mainnetPrefix},
		{domain.LegacyMainnetID, mainnetPrefix, nativePrefix},
		{domain.MainnetID, nativePrefix, mainnetPrefix},
	} {
		key := func(id *identity.Identity) domain.LayerPublicKey {
			k, err := id.LayerEncapsulationKey(tc.network, domain.LayerKindMLKEM768, domain.PublishedGeneration(tc.network))
			if err != nil {
				t.Fatal(err)
			}
			return k
		}
		from, to := tc.from, tc.to
		mainnet := from != legacyPrefix
		opts := LayeredMessageOpts{Network: tc.network, Mainnet: from == mainnetPrefix, MessageID: layerTestID, AuthorLayerKey: key(author), RecipientLayerKey: key(recipient)}
		encoded, err := EncryptLayeredForMessage(author, dmRecipientOf(recipient), msg, opts)
		if err != nil {
			t.Fatal(err)
		}
		inspection, err := InspectEnvelope(ref.Sender, pub, ref.Recipient, encoded)
		if err != nil || inspection.Mainnet != mainnet {
			t.Fatalf("want mainnet=%t, got %t err=%v", mainnet, inspection.Mainnet, err)
		}
		if from != nativePrefix {
			live := layerReaderForTest(t, domain.MainnetID)
			if _, err := live.DecryptForMessage(recipient, ref, pub, encoded); err == nil {
				t.Fatal("historical layer accepted on live mainnet")
			}
		}
		for _, id := range []*identity.Identity{author, recipient} {
			plain, err := reader.DecryptForMessage(id, ref, pub, encoded)
			if err != nil || plain.Body != msg.Body {
				t.Fatalf("mainnet=%t, open: %v", mainnet, err)
			}
		}
		switchRecipient := func(e *sealedEnvelope) {
			if !strings.HasPrefix(e.Recipient.Data, from) {
				t.Fatalf("expected signed prefix %s", from)
			}
			e.Recipient.Data = to + strings.TrimPrefix(e.Recipient.Data, from)
		}
		mixed := resignForTest(t, author, encoded, switchRecipient)
		if _, err := InspectEnvelope(ref.Sender, pub, ref.Recipient, mixed); err == nil {
			t.Fatal("mixed network copies accepted")
		}
		swapped := resignForTest(t, author, encoded, func(e *sealedEnvelope) {
			switchRecipient(e)
			e.Sender.Data = to + strings.TrimPrefix(e.Sender.Data, from)
		})
		if _, err := reader.DecryptForMessage(recipient, ref, pub, swapped); err == nil {
			t.Fatal("relabelled envelope opened")
		}
	}
}

// Both signed copies must name the generation of mp2, including the
// copy a recipient does not open and the two copies in transit.
func TestMainnetLayerGenerationBoundToBothCopies(t *testing.T) {
	author, recipient := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := layeredRef(author, recipient)
	pub := identity.PublicKeyBase64(author.PublicKey)
	reader := layerReaderForTest(t, domain.MainnetID)
	msg := domain.OutgoingDM{Body: "current", CreatedAt: domain.TimeOf(layerTestCreatedAt)}
	key := func(id *identity.Identity, gen domain.LayerGeneration) domain.LayerPublicKey {
		k, err := id.LayerEncapsulationKey(domain.MainnetID, domain.LayerKindMLKEM768, gen)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	opts := LayeredMessageOpts{Network: domain.MainnetID, MessageID: layerTestID,
		AuthorLayerKey: key(author, 2), RecipientLayerKey: key(recipient, 2)}
	encoded, err := EncryptLayeredForMessage(author, dmRecipientOf(recipient), msg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyEnvelope(ref.Sender, pub, ref.Recipient, encoded); err != nil {
		t.Fatal(err)
	}
	for _, senderCopy := range []bool{false, true} {
		stale := opts
		if senderCopy {
			stale.AuthorLayerKey = key(author, 1)
		} else {
			stale.RecipientLayerKey = key(recipient, 1)
		}
		if _, err := EncryptLayeredForMessage(author, dmRecipientOf(recipient), msg, stale); !errors.Is(err, ErrLayeredSendInvalid) {
			t.Fatalf("senderCopy=%t seal accepted a stale generation: %v", senderCopy, err)
		}
		changed := resignForTest(t, author, encoded, func(e *sealedEnvelope) {
			part := &e.Recipient
			if senderCopy {
				part = &e.Sender
			}
			raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(part.Data, nativePrefix))
			if err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint64(raw[1:9], 1)
			part.Data = nativePrefix + base64.RawURLEncoding.EncodeToString(raw)
		})
		if err := VerifyEnvelope(ref.Sender, pub, ref.Recipient, changed); !errors.Is(err, ErrLayerEnvelopeInvalid) {
			t.Fatalf("senderCopy=%t relay accepted stale generation: %v", senderCopy, err)
		}
		for _, readerID := range []*identity.Identity{author, recipient} {
			if _, err := reader.DecryptForMessage(readerID, ref, pub, changed); !errors.Is(err, ErrLayerEnvelopeInvalid) {
				t.Fatalf("senderCopy=%t endpoint accepted stale generation: %v", senderCopy, err)
			}
		}
	}
}
