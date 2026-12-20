package directmsg

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

func TestLocalHistoryRoundTrip(t *testing.T) {
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := layeredRef(alice, bob)
	profile, err := domain.LayeredMessageProtection(domain.LayerProfile1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		v2, signed bool
		protection domain.MessageProtection
		policy     domain.ReceiptSignaturePolicy
	}{
		{"classic", false, false, domain.ClassicMessageProtection(), domain.ReceiptSignatureUnsigned},
		{"negotiated", false, true, domain.ClassicMessageProtection(), domain.ReceiptSignatureNegotiated},
		{"layered", false, true, profile, domain.ReceiptSignatureLayeredStrict},
		{"dm-v2", true, false, domain.ClassicMessageProtection(), domain.ReceiptSignatureStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := LocalHistory{
				Message: &PlainMessage{Body: "ARCHIVE_BODY_MUST_STAY_PRIVATE", ReplyTo: "reply-id", RetryOf: "old-id",
					CreatedAt: time.Now(), SignedReceiptRequired: tc.signed, Command: "file_announce", CommandData: "ARCHIVE_FILE"},
				Fingerprint: domain.EnvelopeFingerprint{1}, Protection: tc.protection, V2: tc.v2,
				WireHash: sha256.Sum256([]byte("exact wire bytes")), ReceiptPolicy: tc.policy,
			}
			for _, owner := range []*identity.Identity{alice, bob} {
				body, err := SealLocalHistory(owner, ref, h)
				if err != nil || !IsLocalHistory(body) {
					t.Fatalf("seal: %v", err)
				}
				if strings.Contains(body, "ARCHIVE_") || strings.Contains(fmt.Sprintf("%+v %#v", h, h), "ARCHIVE_") {
					t.Fatal("local body or log exposed plaintext")
				}
				if err := VerifyEnvelope(alice.Address, identity.PublicKeyBase64(alice.PublicKey), bob.Address, body); err == nil {
					t.Fatal("local copy accepted as wire data")
				}
				got, err := OpenLocalHistory(owner, ref, body)
				if err != nil || !h.equal(got) {
					t.Fatalf("local roundtrip changed the message or receipt evidence: %v", err)
				}
				// Exactly one HPKE blob. Check the actual generation in its header.
				fields := strings.Split(body, ".")
				if len(fields) != 6 {
					t.Fatal("expected one profile blob")
				}
				raw, err := base64.RawURLEncoding.DecodeString(fields[5])
				if err != nil || len(raw) < 9 || raw[0] != byte(domain.LayerKindMLKEM768) || binary.BigEndian.Uint64(raw[1:9]) != 2 {
					t.Fatal("archive not sealed under generation 2")
				}
			}
		})
	}
}

func TestLocalHistoryRejectsTampering(t *testing.T) {
	alice, bob := newEnvelopeIdentity(t), newEnvelopeIdentity(t)
	ref := layeredRef(alice, bob)
	h := LocalHistory{Message: &PlainMessage{Body: "local test", CreatedAt: layerTestCreatedAt},
		Protection: domain.ClassicMessageProtection(), ReceiptPolicy: domain.ReceiptSignatureUnsigned}
	body, err := SealLocalHistory(bob, ref, h)
	if err != nil {
		t.Fatal(err)
	}
	reject := func(id *identity.Identity, r domain.MessageRef, body string) {
		t.Helper()
		got, err := OpenLocalHistory(id, r, body)
		if err == nil || errors.Is(err, ErrSealedUnreadable) || got != (LocalHistory{}) {
			t.Fatalf("unsafe local failure: %v", err)
		}
	}
	reject(nil, ref, body)
	reject(alice, ref, body)
	third := newEnvelopeIdentity(t)
	reject(third, ref, body)
	if _, err := SealLocalHistory(third, ref, h); err == nil {
		t.Fatal("sealed another profile's conversation")
	}
	for _, alter := range []func(*domain.MessageRef){
		func(r *domain.MessageRef) { r.Topic = "other" },
		func(r *domain.MessageRef) { r.ID += "-other" },
		func(r *domain.MessageRef) { r.Sender = third.Address },
		func(r *domain.MessageRef) { r.Recipient = third.Address },
		func(r *domain.MessageRef) { r.Sender, r.Recipient = r.Recipient, r.Sender },
	} {
		r := ref
		alter(&r)
		reject(bob, r, body)
	}
	reject(bob, ref, "hist1.")
	reject(bob, ref, body[:len(body)-1])
	reject(bob, ref, body+strings.Repeat("x", maxHistoryBytes))
	parts := strings.Split(body, ".")
	for i := range parts {
		mod := append([]string(nil), parts...)
		next := "A"
		if strings.HasPrefix(mod[i], next) {
			next = "B"
		}
		mod[i] = next + mod[i][1:]
		reject(bob, ref, strings.Join(mod, "."))
	}
	// A signature on the right bytes for a different purpose cannot
	// certify a local row, even if the signer is the owner.
	part := strings.Join(parts[2:], ".")
	sig := ed25519.Sign(bob.PrivateKey, []byte(ref.Key()+part))
	reject(bob, ref, LocalHistoryPrefix+base64.RawURLEncoding.EncodeToString(sig)+"."+part)
	// Even a valid owner signature cannot change the generation.
	raw, err := base64.RawURLEncoding.DecodeString(parts[5])
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint64(raw[1:9], 1)
	parts[5] = base64.RawURLEncoding.EncodeToString(raw)
	part = strings.Join(parts[2:], ".")
	sig = ed25519.Sign(bob.PrivateKey, []byte(historySignatureDomain+ref.Key()+part))
	reject(bob, ref, LocalHistoryPrefix+base64.RawURLEncoding.EncodeToString(sig)+"."+part)
	h.Message.SignedReceiptRequired = true
	if _, err := SealLocalHistory(bob, ref, h); err == nil {
		t.Fatal("signed receipt downgraded")
	}
}
