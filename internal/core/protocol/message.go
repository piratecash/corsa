package protocol

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

type MessageID string

type MessageFlag string

const (
	MessageFlagImmutable     MessageFlag = "immutable"
	MessageFlagSenderDelete  MessageFlag = "sender-delete"
	MessageFlagAnyDelete     MessageFlag = "any-delete"
	MessageFlagAutoDeleteTTL MessageFlag = "auto-delete-ttl"
	DefaultMessageTimeDrift              = 10 * time.Minute
)

type Envelope struct {
	ID         MessageID
	Topic      string
	Sender     string
	Recipient  string
	Flag       MessageFlag
	TTLSeconds int
	Payload    []byte
	CreatedAt  time.Time

	// The fields below are NODE-LOCAL bookkeeping — Envelope is an
	// in-memory struct (no json tags); the wire shape is MessageFrame.
	// They exist for the transit-retention and hop-budget layers.
	// ReceiptSignature is the receipt policy decided at admission: for a
	// local direct message from the authenticated envelope (the layer
	// profile, or the opened copy of a classic one) or restored from the
	// durable store; unsigned for transit and broadcast envelopes, which
	// owe this node no receipt. Unset only where no answer exists (an
	// envelope built outside admission, or a policy the store lost); see
	// domain.ReceiptSignaturePolicy for how that is read.
	ReceiptSignature domain.ReceiptSignaturePolicy

	// LocalAuthorKey is populated only on the copy handed to durable storage.
	// It also covers first contact before the address book learns the key.
	LocalAuthorKey string `json:"-"`

	// Hops is the remaining propagation budget THIS node may stamp on
	// outbound gossip for the message (already decremented at
	// admission for transit; full default budget for locally
	// originated messages). Hops < 1 means the message must not be
	// re-gossiped — store/deliver only.
	Hops int

	// Via is the transport address of the peer the message arrived
	// from (ingress link). Gossip fan-out excludes it so a message is
	// never echoed straight back where it came from. Empty for
	// locally originated messages.
	Via string

	// ViaIdentity is the authenticated identity (Ed25519 fingerprint)
	// of the ingress peer, when known. Address comparison alone cannot
	// suppress an inbound-only next-hop: the routing table keys those
	// sessions as "inbound:<raw remote addr>" while Via carries the
	// sanitized overlay address, and dialOrigin canonicalization does
	// not bridge the two forms. Identity comparison does. Empty for
	// local sends and for ingress links whose identity is not (yet)
	// established.
	ViaIdentity string

	// StoredAt is the LOCAL admission time, used by the transit
	// in-flight sweep (transitInFlightWindow anchors here, NOT at the
	// sender-controlled CreatedAt — a hostile sender could otherwise
	// post-date messages to dodge eviction). Zero only in legacy
	// test fixtures; the sweep falls back to CreatedAt then.
	StoredAt time.Time
}

type DeliveryReceipt struct {
	// Both endpoints derive the verification input from their own accepted
	// envelope. A sealed datagram's signed claim must match that local value
	// before admission. Ordinary receipt frames never supply it.
	EnvelopeFingerprint domain.EnvelopeFingerprint `json:"-"`
	// NegotiatedSignature is local dispatch bookkeeping for signed DM v1.
	NegotiatedSignature bool
	// Signature is the receipt author’s optional end-to-end proof.
	Signature       string
	SignerPublicKey string
	MessageID       MessageID
	Sender          string
	Recipient       string
	Status          string
	// DeliveredAt is the REMOTE node's claim about when it took delivery,
	// printed by its clock. It is forwarded verbatim and never rewritten:
	// it is somebody else's statement, and relaying an altered copy would
	// be putting words in their mouth.
	DeliveredAt time.Time
	// ObservedAt is the LOCAL admission time — when THIS node learned of
	// the receipt — and is what the UI shows, for the same reason
	// Envelope.StoredAt anchors the transit sweep instead of CreatedAt.
	// The two clocks are not the same clock, and the user's own message
	// carries theirs: a peer running a minute slow otherwise puts "✓✓
	// 13:46" under a message the user sent at 13:47, which reads as
	// delivery preceding the send.
	//
	// Local to this node: set on admission, carried to the desktop by the
	// receipt event and by the local fetch reply, and left out of every
	// frame this node sends to another one.
	ObservedAt time.Time
}

const (
	ReceiptStatusDelivered = "delivered"
	ReceiptStatusSeen      = "seen"
	// ReceiptStatusSeenAck is the end-to-end acknowledgement the ORIGINAL
	// message sender returns for a received "seen" receipt, so the
	// seen-sender can stop retrying it. Travels over the existing receipt
	// transport (push_delivery_receipt / relay_delivery_receipt).
	ReceiptStatusSeenAck = "seen_ack"
)

// The two delivery states a node reports about the sender's OWN message,
// before any peer has said anything about it.
//
// Neither is a receipt status and neither travels between nodes: no peer
// has anything to say about a message that has not reached them. They
// exist so the sender's own client can tell "waiting for them to come
// back" from "gone out, waiting for the confirmation" — two states the
// chatlog necessarily records as one, because on the wire they are the
// same thing.
const (
	// MessageStatusQueued: stored locally, NOT on the wire — the recipient
	// is unreachable and the reachability gate is holding it.
	MessageStatusQueued = "queued"
	// MessageStatusSent: it has left this machine.
	MessageStatusSent = "sent"
)

func NewMessageID() (MessageID, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", fmt.Errorf("generate message uuid: %w", err)
	}

	data[6] = (data[6] & 0x0f) | 0x40
	data[8] = (data[8] & 0x3f) | 0x80

	return MessageID(fmt.Sprintf(
		"%s-%s-%s-%s-%s",
		hex.EncodeToString(data[0:4]),
		hex.EncodeToString(data[4:6]),
		hex.EncodeToString(data[6:8]),
		hex.EncodeToString(data[8:10]),
		hex.EncodeToString(data[10:16]),
	)), nil
}

func (f MessageFlag) Valid() bool {
	switch f {
	case MessageFlagImmutable, MessageFlagSenderDelete, MessageFlagAnyDelete, MessageFlagAutoDeleteTTL:
		return true
	default:
		return false
	}
}

// ReceiptStatusConfirmsDelivery reports whether a stored delivery status
// means the recipient demonstrably holds the message. Only the two
// statuses a chatlog row can carry qualify: seen_ack is scheduler
// plumbing for our own outgoing seen receipt and never lands on a row.
//
// Callers use it to tell a message that is still ours to withdraw from
// one the recipient has already acknowledged.
func ReceiptStatusConfirmsDelivery(status string) bool {
	switch status {
	case ReceiptStatusDelivered, ReceiptStatusSeen:
		return true
	}
	return false
}

// IsValidReceiptStatus reports whether the wire receipt status is one of
// the protocol-defined values.
func IsValidReceiptStatus(status string) bool {
	switch status {
	case ReceiptStatusDelivered, ReceiptStatusSeen, ReceiptStatusSeenAck:
		return true
	}
	return false
}
