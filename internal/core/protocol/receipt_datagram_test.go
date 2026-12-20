package protocol

import (
	"bytes"
	"crypto/ecdh"
	"encoding/base64"
	"encoding/binary"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/ecdhgcm"
)

func receiptDatagramIdentity(t *testing.T) *identity.Identity {
	t.Helper()
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestReceiptDatagram(t *testing.T) {
	author, reader := receiptDatagramIdentity(t), receiptDatagramIdentity(t)
	ref := domain.MessageRef{Topic: "dm", ID: "488bb98e-e742-4b3b-b72c-63ec90ecffda", Sender: author.Address, Recipient: reader.Address}
	for i, status := range []string{ReceiptStatusDelivered, ReceiptStatusSeen, ReceiptStatusSeenAck} {
		t.Run(status, func(t *testing.T) {
			src, dst := reader, author
			if status == ReceiptStatusSeenAck {
				src, dst = author, reader
			}
			r := DeliveryReceipt{
				Sender: src.Address, Recipient: dst.Address, MessageID: MessageID(ref.ID), Status: status,
				DeliveredAt:         time.Unix(1_800_000_000, 0).In(time.FixedZone("local", 3600)),
				EnvelopeFingerprint: domain.EnvelopeFingerprint{1, 3, 5},
				ObservedAt:          time.Now(), NegotiatedSignature: true,
			}
			public := identity.BoxPublicKeyBase64(dst.BoxPublicKey)
			seal := func() []byte {
				t.Helper()
				sealed, err := SealReceiptDatagram(domain.MainnetID, src, public, r)
				if err != nil || len(sealed) != 234 {
					t.Fatalf("seal returned %d bytes: %v", len(sealed), err)
				}
				return sealed
			}
			sealed := seal()
			if bytes.Equal(sealed, seal()) {
				t.Fatal("two sends reused the seal")
			}
			// Pin the v1 layout and KDF context independently of the decoder.
			plain, err := ecdhgcm.Open(dst.BoxPrivateKey, &ecdhgcm.SealedBox{
				EphemeralPub: sealed[:32], Nonce: sealed[32:44], Ciphertext: sealed[44:],
			}, "corsa-delivery-receipt-v1|"+domain.MainnetID+"|"+src.Address+"|"+dst.Address)
			if err != nil || len(plain) != 174 || plain[0] != 1 || plain[1] != byte(i+1) ||
				string(plain[2:38]) != ref.ID || binary.BigEndian.Uint64(plain[38:46]) != 1_800_000_000 ||
				!bytes.Equal(plain[46:78], r.EnvelopeFingerprint[:]) || !bytes.Equal(plain[78:110], src.PublicKey) {
				t.Fatalf("unexpected receipt plaintext layout: %v", err)
			}
			sig, err := SignDeliveryReceipt(domain.MainnetID, ref, r, src)
			if err != nil || sig != base64.RawURLEncoding.EncodeToString(plain[110:]) {
				t.Fatalf("receipt signature does not cover the original reference: %v", err)
			}
			got, err := OpenReceiptDatagram(domain.MainnetID, dst, domain.PeerIdentityFromWire(src.Address), sealed)
			if err != nil {
				t.Fatal(err)
			}
			r.DeliveredAt, r.ObservedAt, r.NegotiatedSignature = r.DeliveredAt.UTC(), time.Time{}, false
			r.Signature, r.SignerPublicKey = sig, identity.PublicKeyBase64(src.PublicKey)
			if got != r {
				t.Fatal("receipt did not round-trip with UTC timestamp and local-only fields cleared")
			}
		})
	}
}

func TestReceiptDatagramRefusals(t *testing.T) {
	src, dst, other := receiptDatagramIdentity(t), receiptDatagramIdentity(t), receiptDatagramIdentity(t)
	r := DeliveryReceipt{
		Sender: src.Address, Recipient: dst.Address, Status: ReceiptStatusDelivered,
		MessageID: "6f32f7d8-4507-4157-a8c0-15cf23f2abd9", DeliveredAt: time.Unix(1_800_000_000, 0).UTC(),
		EnvelopeFingerprint: domain.EnvelopeFingerprint{1},
	}
	key := identity.BoxPublicKeyBase64(dst.BoxPublicKey)
	for name, change := range map[string]func(*DeliveryReceipt){
		"id":               func(r *DeliveryReceipt) { r.MessageID = "arbitrary" },
		"status":           func(r *DeliveryReceipt) { r.Status = MessageStatusSent },
		"unsigned profile": func(r *DeliveryReceipt) { r.EnvelopeFingerprint = domain.EnvelopeFingerprint{} },
		"sender":           func(r *DeliveryReceipt) { r.Sender = other.Address },
		"self":             func(r *DeliveryReceipt) { r.Recipient = src.Address },
		"zero time":        func(r *DeliveryReceipt) { r.DeliveredAt = time.Time{} },
		"subsecond":        func(r *DeliveryReceipt) { r.DeliveredAt = r.DeliveredAt.Add(time.Nanosecond) },
		"out of range":     func(r *DeliveryReceipt) { r.DeliveredAt = time.Date(10000, 1, 1, 1, 1, 1, 0, time.UTC) },
	} {
		bad := r
		change(&bad)
		if _, err := SealReceiptDatagram(domain.MainnetID, src, key, bad); err == nil {
			t.Errorf("sealed invalid %s", name)
		}
	}

	sealed, err := SealReceiptDatagram(domain.MainnetID, src, key, r)
	if err != nil {
		t.Fatal(err)
	}
	sender := domain.PeerIdentityFromWire(src.Address)
	reject := func(name string, network domain.NetworkID, local *identity.Identity, peer domain.PeerIdentity, body []byte) {
		t.Helper()
		if got, err := OpenReceiptDatagram(network, local, peer, body); err == nil || got != (DeliveryReceipt{}) {
			t.Errorf("returned a receipt for %s", name)
		}
	}
	reject("wrong network", "testnet", dst, sender, sealed)
	reject("wrong sender", domain.MainnetID, dst, domain.PeerIdentityFromWire(other.Address), sealed)
	reject("wrong box", domain.MainnetID, other, sender, sealed)
	rebound := *dst
	rebound.Address = other.Address
	reject("wrong recipient, same box", domain.MainnetID, &rebound, sender, sealed)
	reject("truncated", domain.MainnetID, dst, sender, sealed[:len(sealed)-1])
	reject("trailing byte", domain.MainnetID, dst, sender, append(bytes.Clone(sealed), 0))
	damaged := bytes.Clone(sealed)
	damaged[len(damaged)-1] ^= 1
	reject("damaged seal", domain.MainnetID, dst, sender, damaged)

	// A sender can seal arbitrary bytes, including a signed v1 receipt.
	// Opening the box alone must never suffice for admission.
	label := receiptDatagramLabel(domain.MainnetID, r.Sender, r.Recipient)
	plain, err := ecdhgcm.Open(dst.BoxPrivateKey, &ecdhgcm.SealedBox{
		EphemeralPub: sealed[:32], Nonce: sealed[32:44], Ciphertext: sealed[44:],
	}, label)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := ecdh.X25519().NewPublicKey(dst.BoxPublicKey)
	if err != nil {
		t.Fatal(err)
	}
	reseal := func(name string, body []byte) {
		t.Helper()
		box, err := ecdhgcm.Seal(pub, body, label)
		if err != nil {
			t.Fatal(err)
		}
		reject(name, domain.MainnetID, dst, sender, bytes.Join([][]byte{box.EphemeralPub, box.Nonce, box.Ciphertext}, nil))
	}
	for name, pos := range map[string]int{"version": 0, "status": 1, "id": 2, "timestamp": 45, "fingerprint": 47, "author": 78, "signature": 110} {
		bad := bytes.Clone(plain)
		bad[pos] ^= 1
		reseal(name, bad)
	}
	r.EnvelopeFingerprint = domain.EnvelopeFingerprint{}
	sig, err := SignDeliveryReceipt(domain.MainnetID, receiptDatagramRef(r), r, src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base64.RawURLEncoding.Decode(plain[110:], []byte(sig)); err != nil {
		t.Fatal(err)
	}
	reseal("v1 signature under a v2 fingerprint", plain)
	clear(plain[46:78])
	reseal("v1 signature without fingerprint", plain)
}
