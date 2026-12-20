package directmsg

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/ecdhgcm"
)

type PlainMessage struct {
	// SignedReceiptRequired is derived from the authenticated v1 reference.
	SignedReceiptRequired bool      `json:"-"`
	Body                  string    `json:"body"`
	CreatedAt             time.Time `json:"created_at"`
	ReplyTo               string    `json:"reply_to,omitempty"`
	Command               string    `json:"command,omitempty"`      // e.g. "file_announce"; empty for regular DMs
	CommandData           string    `json:"command_data,omitempty"` // JSON-encoded payload; empty for regular DMs
	// RetryOf is the original message id this envelope re-sends after a
	// decrypt-failure recovery (docs/protocol/identity-lookup.md §4.10).
	// Inside the encrypted part, like ReplyTo, and for the same privacy
	// reason: the relation between two ciphertexts is nobody's business
	// but the two endpoints'.
	RetryOf string `json:"retry_of,omitempty"`
}

// Decrypt failures are three DIFFERENT situations with three different
// recoveries, and the §4.10 machinery may only ever act on the last one:
// malformed bytes and a failed authentication carry no proof of who sent
// them (no notice — it would be spendable slander), while an AUTHENTICATED
// envelope whose sealed parts will not open proves the counterparty's key
// changed — the one case worth a decrypt_failed notice.
var (
	// ErrEnvelopeMalformed — the bytes are not a well-formed dm-v1
	// envelope: base64/JSON breakage or an unknown version.
	ErrEnvelopeMalformed = errors.New("direct message: malformed envelope")

	// ErrEnvelopeAuth — structure is fine but authentication failed: the
	// addresses do not match or the signature does not verify.
	ErrEnvelopeAuth = errors.New("direct message: envelope authentication failed")

	// ErrSealedUnreadable — the envelope IS authentic (signature and both
	// addresses verified) but neither sealed part opens with this
	// identity's keys: the confirmed crypto-fail class of §4.10. For a
	// layered envelope it means the outer layer opened and the inner one
	// did not, which proves the author sealed to this identity's layer key.
	ErrSealedUnreadable = errors.New("direct message: sealed payload unreadable with current keys")

	// ErrMessageTimeMissing — the message to seal states no CreatedAt.
	// The time inside the copies is the author's, so nothing is sealed
	// rather than a time made up at sealing.
	ErrMessageTimeMissing = errors.New("direct message: the message has no created_at")
)

// sealedUnreadableError is ErrSealedUnreadable together with what its
// reader learned about the outer layer. Every reader that produces the
// class states the outcome, so a decrypt_failed notice copies a fact
// instead of guessing one from a missing value.
type sealedUnreadableError struct {
	outcome domain.LayerOpenOutcome
}

func sealedUnreadable(outcome domain.LayerOpenOutcome) error {
	return sealedUnreadableError{outcome: outcome}
}

func (e sealedUnreadableError) Error() string {
	return ErrSealedUnreadable.Error() + " (" + e.outcome.String() + ")"
}

// Is makes the error the ErrSealedUnreadable class for errors.Is.
func (e sealedUnreadableError) Is(target error) bool { return target == ErrSealedUnreadable }

// SealedUnreadableOutcome returns the layer outcome of an ErrSealedUnreadable
// error; ok is false for an error of any other class.
func SealedUnreadableOutcome(err error) (domain.LayerOpenOutcome, bool) {
	var unreadable sealedUnreadableError
	if !errors.As(err, &unreadable) {
		return 0, false
	}
	return unreadable.outcome, true
}

type sealedEnvelope struct {
	Version   string     `json:"version"`
	From      string     `json:"from"`
	To        string     `json:"to"`
	Recipient sealedPart `json:"recipient"`
	Sender    sealedPart `json:"sender"`
	Signature string     `json:"signature"`
}

type sealedPart struct {
	Ephemeral string `json:"ephemeral"`
	Nonce     string `json:"nonce"`
	Data      string `json:"data"`
}

// v1MessageRef is carried inside both encrypted copies. Legacy readers ignore
// the extra JSON field, and relays still handle the original dm-v1 envelope.
type v1MessageRef struct {
	Topic     string `json:"topic"`
	ID        string `json:"id"`
	Sender    string `json:"sender"`
	Recipient string `json:"recipient"`
}

type v1PlainMessage struct {
	PlainMessage
	Ref            *v1MessageRef `json:"message_ref,omitempty"`
	SignedReceipts bool          `json:"signed_receipts,omitempty"`
}

func EncryptForParticipants(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM) (string, error) {
	return encryptV1WithReceiptPolicy(sender, recipient, msg, nil, false)
}

// messageTime is the time sealed into the copies of msg: the author's own,
// never one read at sealing.
func messageTime(msg domain.OutgoingDM) (time.Time, error) {
	if !msg.CreatedAt.Valid() {
		return time.Time{}, ErrMessageTimeMissing
	}
	return msg.CreatedAt.Time().UTC(), nil
}

// EncryptForMessage binds the reference without changing the dm-v1 envelope.
func EncryptForMessage(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM, topic, id string) (string, error) {
	return EncryptForMessageWithSignedReceipts(sender, recipient, msg, topic, id, false)
}

// EncryptForMessageWithSignedReceipts records the sender's receipt policy inside
// both sealed copies. A required policy never falls back to unbound encoding.
func EncryptForMessageWithSignedReceipts(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM, topic, id string, required bool) (string, error) {
	if topic == "" || id == "" {
		return "", ErrEnvelopeAuth
	}
	if required && topic != "dm" {
		return "", ErrEnvelopeAuth
	}
	ref := v1MessageRef{Topic: topic, ID: id, Sender: sender.Address, Recipient: recipient.Address.String()}
	encoded, err := encryptV1WithReceiptPolicy(sender, recipient, msg, &ref, required)
	if err != nil || len(encoded) <= domain.MaxRelayMessageBodyBytes {
		return encoded, err
	}
	if required {
		return "", errors.New("direct message exceeds the relay limit with required receipt signatures")
	}
	// Preserve delivery for messages at the legacy relay limit. The receiver
	// already supports unbound copies from older senders.
	return EncryptForParticipants(sender, recipient, msg)
}

func encryptV1(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM, ref *v1MessageRef) (string, error) {
	return encryptV1WithReceiptPolicy(sender, recipient, msg, ref, false)
}

func encryptV1WithReceiptPolicy(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM, ref *v1MessageRef, required bool) (string, error) {
	createdAt, err := messageTime(msg)
	if err != nil {
		return "", err
	}
	recipientKey, err := recipientBoxPublicKey(recipient)
	if err != nil {
		return "", err
	}

	plain, err := marshalV1Plain(msg, ref, required, createdAt)
	if err != nil {
		return "", err
	}

	recipientPart, err := sealForPublicKey(recipientKey, plain)
	if err != nil {
		return "", err
	}

	senderPart, err := sealForPublicKey(sender.BoxPrivateKey.PublicKey(), plain)
	if err != nil {
		return "", err
	}

	return signEnvelope(sender, sealedEnvelope{
		Version:   "dm-v1",
		From:      sender.Address,
		To:        recipient.Address.String(),
		Recipient: recipientPart,
		Sender:    senderPart,
	})
}

func recipientBoxPublicKey(recipient domain.DMRecipient) (*ecdh.PublicKey, error) {
	recipientBoxKey, err := base64.StdEncoding.DecodeString(recipient.BoxKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("decode recipient box key: %w", err)
	}
	recipientKey, err := ecdh.X25519().NewPublicKey(recipientBoxKey)
	if err != nil {
		return nil, fmt.Errorf("create recipient public key: %w", err)
	}
	return recipientKey, nil
}

// marshalV1Plain is the plaintext both copies of a dm-v1 envelope seal.
func marshalV1Plain(msg domain.OutgoingDM, ref *v1MessageRef, required bool, createdAt time.Time) ([]byte, error) {
	plain, err := json.Marshal(v1PlainMessage{Ref: ref, SignedReceipts: required, PlainMessage: PlainMessage{
		Body:        msg.Body,
		CreatedAt:   createdAt,
		ReplyTo:     string(msg.ReplyTo),
		Command:     string(msg.Command),
		CommandData: msg.CommandData,
		RetryOf:     string(msg.RetryOf),
	}})
	if err != nil {
		return nil, fmt.Errorf("marshal direct message: %w", err)
	}
	return plain, nil
}

// signEnvelope signs the unsigned fields of envelope and returns the wire
// form. The signature is computed last, over both filled copies, so it
// covers whatever layers the copies carry.
func signEnvelope(sender *identity.Identity, envelope sealedEnvelope) (string, error) {
	unsignedBytes, err := marshalUnsignedEnvelope(envelope)
	if err != nil {
		return "", err
	}
	signed := envelope
	signed.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(sender.PrivateKey, unsignedBytes))
	encoded, err := json.Marshal(signed)
	if err != nil {
		return "", fmt.Errorf("marshal direct envelope: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(encoded), nil
}

func DecryptForIdentity(id *identity.Identity, senderAddress, senderPublicKeyBase64, recipientAddress, encoded string) (*PlainMessage, error) {
	return DecryptForMessage(id, domain.MessageRef{Sender: senderAddress, Recipient: recipientAddress}, senderPublicKeyBase64, encoded)
}

// DecryptForMessage checks the encrypted reference when present and reads
// messages produced by versions that did not write one. It has no network,
// so a layered envelope is refused with ErrLayerReaderUnavailable; reading
// one takes an EnvelopeReader.
func DecryptForMessage(id *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (*PlainMessage, error) {
	read, err := readEnvelope(id, ref, senderPublicKeyBase64, encoded, ClassicEnvelopeReader().layers)
	return read.message, err
}

// envelopeRead is what one read of an envelope learned, kept together so a
// caller that has to act on a failure does not read the envelope again.
type envelopeRead struct {
	legacyLayer bool
	message     *PlainMessage
	// protection is set once the verified envelope classified.
	protection domain.EnvelopeProtection
	// fingerprint is set once the signature verified, also when the
	// classification or the opening then failed.
	fingerprint domain.EnvelopeFingerprint
}

// readEnvelope verifies the signature, classifies the verified envelope and
// opens it through the matching path. The classification and the
// fingerprint are returned even when a later step fails, because some
// callers decide by them alone.
func readEnvelope(id *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string, layers layeredEnvelopeOpener) (envelopeRead, error) {
	verified, err := verifyEnvelopeParsed(ref.Sender, senderPublicKeyBase64, ref.Recipient, encoded)
	if err != nil {
		return envelopeRead{}, err
	}
	read := envelopeRead{fingerprint: verified.fingerprint()}
	read.protection, err = classifyEnvelope(verified.envelope)
	if err != nil {
		return read, err
	}
	profile, isLayered := read.protection.LayerProfile()
	if !isLayered {
		read.message, err = decryptClassicEnvelope(id, verified.envelope, ref)
		return read, err
	}
	read.legacyLayer = copyPrefix(verified.envelope.Recipient.Data) != nativePrefix
	read.message, err = layers.openLayered(id, verified, profile, ref)
	return read, err
}

func decryptClassicEnvelope(id *identity.Identity, envelope sealedEnvelope, ref domain.MessageRef) (*PlainMessage, error) {
	parts := []sealedPart{envelope.Recipient, envelope.Sender}
	for _, part := range parts {
		plain, err := openSealedPart(id, part, dmKeyLabel)
		if err != nil {
			continue
		}
		var message v1PlainMessage
		if err := json.Unmarshal(plain, &message); err != nil {
			return nil, fmt.Errorf("%w: invalid sealed DM payload", ErrEnvelopeMalformed)
		}
		if binding := message.Ref; binding != nil {
			if binding.Sender != envelope.From || binding.Recipient != envelope.To || binding.Topic == "" || binding.ID == "" ||
				(ref.Topic != "" && binding.Topic != ref.Topic) || (ref.ID != "" && binding.ID != ref.ID) {
				return nil, fmt.Errorf("%w: sealed message reference differs", ErrEnvelopeAuth)
			}
		}
		if message.SignedReceipts && (message.Ref == nil || message.Ref.Topic != "dm") {
			return nil, ErrEnvelopeAuth
		}
		message.SignedReceiptRequired = message.SignedReceipts
		return &message.PlainMessage, nil
	}

	// The envelope authenticated above; only the sealed halves refused the
	// current keys — the typed class the recovery machinery keys on.
	return nil, sealedUnreadable(domain.LayerOpenNotLayered)
}

// VerifyDataEnvelopeForRecipient checks the reference and rejects control
// commands carried as data. Unreadable copies retain legacy key recovery.
func VerifyDataEnvelopeForRecipient(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) error {
	_, err := DataEnvelopeReceiptPolicy(recipient, ref, senderPublicKeyBase64, encoded)
	return err
}

// DataEnvelopeReceiptPolicy verifies the envelope and returns the receipt
// policy it asks of this recipient: negotiated when the opened copy asks for
// signed receipts, unsigned otherwise and when the copy does not open.
func DataEnvelopeReceiptPolicy(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (domain.ReceiptSignaturePolicy, error) {
	admission, err := admitDataEnvelope(recipient, ref, senderPublicKeyBase64, encoded, ClassicEnvelopeReader().layers)
	return admission.Policy, err
}

// DataEnvelopeAdmission is what the recipient's admission of a data
// envelope learned.
type DataEnvelopeAdmission struct {
	// Policy is the receipt policy the envelope asks of the recipient; set
	// only when the error is nil.
	Policy domain.ReceiptSignaturePolicy
	// Fingerprint names the signed envelope; set once the signature
	// verified, also when the envelope is then refused, so a final refusal
	// is recorded without reading the envelope again.
	Fingerprint domain.EnvelopeFingerprint
}

func admitDataEnvelope(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string, layers layeredEnvelopeOpener) (DataEnvelopeAdmission, error) {
	if ref.Recipient != recipient.Address {
		return DataEnvelopeAdmission{}, ErrEnvelopeAuth
	}
	read, err := readEnvelope(recipient, ref, senderPublicKeyBase64, encoded, layers)
	admission := DataEnvelopeAdmission{Fingerprint: read.fingerprint}
	switch {
	case errors.Is(err, ErrSealedUnreadable):
		admission.Policy = receiptPolicyOf(read.protection, nil)
		return admission, nil
	case err != nil:
		return admission, err
	case domain.DMCommand(read.message.Command).IsControl():
		return admission, fmt.Errorf("%w: control command in data envelope", ErrEnvelopeAuth)
	default:
		admission.Policy = receiptPolicyOf(read.protection, read.message)
		return admission, nil
	}
}

// receiptPolicyOf is the receipt policy of a classified envelope. A layer
// profile decides it alone, so a copy that did not open and every holder of
// the envelope reach the same answer without the plaintext. A classic
// envelope needs its plaintext; one that did not open keeps the legacy
// answer, unsigned, that key recovery relies on.
func receiptPolicyOf(protection domain.EnvelopeProtection, message *PlainMessage) domain.ReceiptSignaturePolicy {
	_, isLayered := protection.LayerProfile()
	switch {
	case isLayered:
		return domain.ReceiptSignatureLayeredStrict
	case message != nil && message.SignedReceiptRequired:
		return domain.ReceiptSignatureNegotiated
	default:
		return domain.ReceiptSignatureUnsigned
	}
}

func VerifyEnvelope(senderAddress, senderPublicKeyBase64, recipientAddress, encoded string) error {
	envelope, err := verifyEnvelope(senderAddress, senderPublicKeyBase64, recipientAddress, encoded)
	if err != nil {
		return err
	}
	for _, data := range []string{envelope.Sender.Data, envelope.Recipient.Data} {
		switch copyPrefix(data) {
		case legacyPrefix, mainnetPrefix:
			return ErrLayerEnvelopeInvalid
		case nativePrefix:
			_, err := classifyEnvelope(envelope)
			return err
		}
	}
	return nil
}

// verifiedEnvelope is one parse of an envelope together with the exact
// bytes its signature was checked against. Everything derived from an
// envelope after verification (classification, fingerprint, layers) reads
// this parse, never the wire bytes again.
type verifiedEnvelope struct {
	envelope  sealedEnvelope
	unsigned  []byte
	signature []byte
}

// fingerprint is SHA-256(unsigned ∥ signature). Both halves are canonical
// re-encodings of the parse, so byte variants that verify share it.
func (v verifiedEnvelope) fingerprint() domain.EnvelopeFingerprint {
	digest := sha256.New()
	digest.Write(v.unsigned)
	digest.Write(v.signature)
	var fingerprint domain.EnvelopeFingerprint
	digest.Sum(fingerprint[:0])
	return fingerprint
}

// canonicalLen is the length of the wire form the author's signEnvelope
// produced for this parse. Transit can lengthen the received bytes without
// touching the signature; it cannot change this.
func (v verifiedEnvelope) canonicalLen() (int, error) {
	signed := v.envelope
	signed.Signature = base64.RawURLEncoding.EncodeToString(v.signature)
	raw, err := json.Marshal(signed)
	if err != nil {
		return 0, fmt.Errorf("marshal direct envelope: %w", err)
	}
	return base64.RawURLEncoding.EncodedLen(len(raw)), nil
}

func verifyEnvelope(senderAddress, senderPublicKeyBase64, recipientAddress, encoded string) (sealedEnvelope, error) {
	verified, err := verifyEnvelopeParsed(senderAddress, senderPublicKeyBase64, recipientAddress, encoded)
	return verified.envelope, err
}

func verifyEnvelopeParsed(senderAddress, senderPublicKeyBase64, recipientAddress, encoded string) (verifiedEnvelope, error) {
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return verifiedEnvelope{}, fmt.Errorf("%w: decode: %w", ErrEnvelopeMalformed, err)
	}

	var envelope sealedEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return verifiedEnvelope{}, fmt.Errorf("%w: unmarshal: %w", ErrEnvelopeMalformed, err)
	}

	if envelope.Version != "dm-v1" {
		return verifiedEnvelope{}, fmt.Errorf("%w: unsupported version %s", ErrEnvelopeMalformed, envelope.Version)
	}
	if envelope.From != senderAddress {
		return verifiedEnvelope{}, fmt.Errorf("%w: sender mismatch", ErrEnvelopeAuth)
	}
	if envelope.To != recipientAddress {
		return verifiedEnvelope{}, fmt.Errorf("%w: recipient mismatch", ErrEnvelopeAuth)
	}

	senderPublicKey, err := decodeSenderPublicKey(senderAddress, senderPublicKeyBase64)
	if err != nil {
		return verifiedEnvelope{}, err
	}

	signature, err := base64.RawURLEncoding.DecodeString(envelope.Signature)
	if err != nil {
		return verifiedEnvelope{}, fmt.Errorf("%w: decode signature: %w", ErrEnvelopeMalformed, err)
	}

	unsignedBytes, err := marshalUnsignedEnvelope(envelope)
	if err != nil {
		return verifiedEnvelope{}, err
	}

	if !senderPublicKey.Verify(unsignedBytes, signature) {
		return verifiedEnvelope{}, fmt.Errorf("%w: invalid signature", ErrEnvelopeAuth)
	}

	return verifiedEnvelope{envelope: envelope, unsigned: unsignedBytes, signature: signature}, nil
}

func marshalUnsignedEnvelope(envelope sealedEnvelope) ([]byte, error) {
	payload, err := json.Marshal(sealedEnvelope{
		Version:   envelope.Version,
		From:      envelope.From,
		To:        envelope.To,
		Recipient: envelope.Recipient,
		Sender:    envelope.Sender,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal unsigned envelope: %w", err)
	}
	return payload, nil
}

// decodeSenderPublicKey parses the sender's signing key and binds it to the
// sender address. Its failures are authentication failures: the envelope
// cannot be attributed to anybody, which is exactly what ErrEnvelopeAuth
// tells the recovery machinery.
func decodeSenderPublicKey(senderAddress, encoded string) (identity.PublicKey, error) {
	publicKey, err := identity.ParsePublicKeyBase64(encoded)
	if err != nil {
		return identity.PublicKey{}, fmt.Errorf("%w: sender public key: %w", ErrEnvelopeAuth, err)
	}
	if publicKey.Fingerprint() != senderAddress {
		return identity.PublicKey{}, fmt.Errorf("%w: sender public key does not match sender address", ErrEnvelopeAuth)
	}
	return publicKey, nil
}

const dmKeyLabel = "corsa-dm-v1"

func sealForPublicKey(publicKey *ecdh.PublicKey, plain []byte) (sealedPart, error) {
	return sealPart(publicKey, plain, dmKeyLabel)
}

func sealPart(publicKey *ecdh.PublicKey, plain []byte, label string) (sealedPart, error) {
	box, err := ecdhgcm.Seal(publicKey, plain, label)
	if err != nil {
		return sealedPart{}, err
	}

	return sealedPart{
		Ephemeral: base64.RawURLEncoding.EncodeToString(box.EphemeralPub),
		Nonce:     base64.RawURLEncoding.EncodeToString(box.Nonce),
		Data:      base64.RawURLEncoding.EncodeToString(box.Ciphertext),
	}, nil
}

func openLabeledPart(id *identity.Identity, part sealedPart, label string) (*PlainMessage, error) {
	plain, err := openSealedPart(id, part, label)
	if err != nil {
		return nil, err
	}
	var message PlainMessage
	if err := json.Unmarshal(plain, &message); err != nil {
		return nil, fmt.Errorf("unmarshal direct message: %w", err)
	}
	return &message, nil
}

func openSealedPart(id *identity.Identity, part sealedPart, label string) ([]byte, error) {
	ephemeralBytes, err := base64.RawURLEncoding.DecodeString(part.Ephemeral)
	if err != nil {
		return nil, fmt.Errorf("decode ephemeral key: %w", err)
	}

	nonce, err := base64.RawURLEncoding.DecodeString(part.Nonce)
	if err != nil {
		return nil, fmt.Errorf("decode nonce: %w", err)
	}

	ciphertext, err := base64.RawURLEncoding.DecodeString(part.Data)
	if err != nil {
		return nil, fmt.Errorf("decode ciphertext: %w", err)
	}

	box := &ecdhgcm.SealedBox{
		EphemeralPub: ephemeralBytes,
		Nonce:        nonce,
		Ciphertext:   ciphertext,
	}

	plain, err := ecdhgcm.Open(id.BoxPrivateKey, box, label)
	if err != nil {
		return nil, fmt.Errorf("decrypt payload: %w", err)
	}

	return plain, nil
}
