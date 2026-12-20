package protocol

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/ecdhgcm"
)

// receiptDatagramWire is the fixed-width plaintext, in binary.BigEndian
// order. All three statuses have the same externally visible length.
type receiptDatagramWire struct {
	Version     byte
	Status      byte
	ID          [domain.MessageIDMaxLen]byte
	UnixSeconds int64
	Fingerprint domain.EnvelopeFingerprint
	PublicKey   [ed25519.PublicKeySize]byte
	Signature   [ed25519.SignatureSize]byte
}

const (
	receiptDatagramVersion = 1
	receiptEphemeralBytes  = 32
	receiptPrefixBytes     = receiptEphemeralBytes + 12 // X25519 public key and GCM nonce

	// ReceiptDatagramBytes is the complete sealed payload before wire encoding.
	ReceiptDatagramBytes = receiptPrefixBytes + 174 + 16 // plaintext and GCM tag
)

var receiptDatagramStatuses = [...]string{"", ReceiptStatusDelivered, ReceiptStatusSeen, ReceiptStatusSeenAck}

// The label binds the ciphertext to the same network and ordered endpoints
// as the routed signature. Both endpoint strings have a fixed width.
func receiptDatagramLabel(network domain.NetworkID, sender, recipient string) string {
	return "corsa-delivery-receipt-v1|" + network.String() + "|" + sender + "|" + recipient
}

func receiptDatagramRef(r DeliveryReceipt) domain.MessageRef {
	ref := domain.MessageRef{Topic: "dm", ID: string(r.MessageID), Sender: r.Recipient, Recipient: r.Sender}
	if r.Status == ReceiptStatusSeenAck {
		ref.Sender, ref.Recipient = ref.Recipient, ref.Sender
	}
	return ref
}

func validDatagramReceipt(r DeliveryReceipt) bool {
	// Keep the signed time representable in the existing RFC3339 journals.
	year := r.DeliveredAt.UTC().Year()
	return year >= 1 && year <= 9999 && !r.EnvelopeFingerprint.IsZero() && domain.MessageID(r.MessageID).IsValid()
}

// SealReceiptDatagram signs the receipt against the original DM envelope
// fingerprint supplied by the local message store. A retry gets a fresh seal.
func SealReceiptDatagram(network domain.NetworkID, signer *identity.Identity, recipientBoxKey string, receipt DeliveryReceipt) ([]byte, error) {
	if signer == nil || len(signer.PrivateKey) != ed25519.PrivateKeySize || len(signer.PublicKey) != ed25519.PublicKeySize ||
		identity.Fingerprint(signer.PublicKey) != receipt.Sender || !validDatagramReceipt(receipt) {
		return nil, ErrReceiptSignature
	}
	dst, err := domain.ParsePeerIdentity(receipt.Recipient)
	if err != nil || dst.IsZero() || receipt.Sender == receipt.Recipient {
		return nil, ErrReceiptSignature
	}
	signature, err := SignDeliveryReceipt(network, receiptDatagramRef(receipt), receipt, signer)
	if err != nil {
		return nil, err
	}
	wire := receiptDatagramWire{
		Version: receiptDatagramVersion, UnixSeconds: receipt.DeliveredAt.Unix(),
		Fingerprint: receipt.EnvelopeFingerprint,
	}
	for i, status := range receiptDatagramStatuses {
		if status == receipt.Status {
			wire.Status = byte(i)
			break
		}
	}
	copy(wire.ID[:], receipt.MessageID)
	copy(wire.PublicKey[:], signer.PublicKey)
	if _, err := base64.RawURLEncoding.Decode(wire.Signature[:], []byte(signature)); err != nil {
		return nil, err
	}
	plain, err := binary.Append(nil, binary.BigEndian, wire)
	if err != nil {
		return nil, err
	}
	key, err := base64.StdEncoding.Strict().DecodeString(recipientBoxKey)
	if err != nil {
		return nil, err
	}
	target, err := ecdh.X25519().NewPublicKey(key)
	if err != nil {
		return nil, err
	}
	box, err := ecdhgcm.Seal(target, plain, receiptDatagramLabel(network, receipt.Sender, receipt.Recipient))
	if err != nil {
		return nil, err
	}
	sealed := make([]byte, 0, ReceiptDatagramBytes)
	sealed = append(sealed, box.EphemeralPub...)
	sealed = append(sealed, box.Nonce...)
	return append(sealed, box.Ciphertext...), nil
}

// OpenReceiptDatagram verifies a v2 receipt from the authenticated routed
// source. The signed fingerprint is a claim: before admitting the receipt the
// caller must independently obtain and match the local envelope fingerprint.
func OpenReceiptDatagram(network domain.NetworkID, local *identity.Identity, sender domain.PeerIdentity, sealed []byte) (DeliveryReceipt, error) {
	if local == nil || local.BoxPrivateKey == nil || sender.IsZero() || len(sealed) != ReceiptDatagramBytes {
		return DeliveryReceipt{}, ErrReceiptSignature
	}
	dst, err := domain.ParsePeerIdentity(local.Address)
	if err != nil || dst.IsZero() || dst == sender {
		return DeliveryReceipt{}, ErrReceiptSignature
	}
	plain, err := ecdhgcm.Open(local.BoxPrivateKey, &ecdhgcm.SealedBox{
		EphemeralPub: sealed[:receiptEphemeralBytes],
		Nonce:        sealed[receiptEphemeralBytes:receiptPrefixBytes],
		Ciphertext:   sealed[receiptPrefixBytes:],
	}, receiptDatagramLabel(network, sender.String(), local.Address))
	if err != nil {
		return DeliveryReceipt{}, ErrReceiptSignature
	}

	var wire receiptDatagramWire
	if n, err := binary.Decode(plain, binary.BigEndian, &wire); err != nil || n != len(plain) ||
		wire.Version != receiptDatagramVersion || wire.Status == 0 || int(wire.Status) >= len(receiptDatagramStatuses) {
		return DeliveryReceipt{}, ErrReceiptSignature
	}
	r := DeliveryReceipt{
		Sender: sender.String(), Recipient: local.Address,
		MessageID: MessageID(wire.ID[:]), Status: receiptDatagramStatuses[wire.Status],
		DeliveredAt: time.Unix(wire.UnixSeconds, 0).UTC(), EnvelopeFingerprint: wire.Fingerprint,
		SignerPublicKey: base64.StdEncoding.EncodeToString(wire.PublicKey[:]),
		Signature:       base64.RawURLEncoding.EncodeToString(wire.Signature[:]),
	}
	if !validDatagramReceipt(r) || VerifyDeliveryReceipt(network, receiptDatagramRef(r), r, r.SignerPublicKey, r.Signature) != nil {
		return DeliveryReceipt{}, ErrReceiptSignature
	}
	return r, nil
}
