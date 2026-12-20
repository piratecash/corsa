package directmsg

import (
	"crypto/ecdh"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/ecdhgcm"
	"github.com/piratecash/corsa/internal/crypto/layered"
)

// message_layered.go seals and reads dm-v1 envelopes whose copies carry the
// outer layer of a layer profile (docs/protocol/layered-encryption.md). The
// envelope itself is unchanged: the outer layer replaces each copy's data,
// and the dm-v1 signature is computed over the result, so a relay that does
// not know the layer verifies and forwards it as before.

var (
	// ErrLayerEnvelopeInvalid — the envelope is authentic, and what the
	// author signed is refused: an unknown profile, copies with different
	// prefixes, a malformed or oversized layer, a generation this build
	// does not read, an outer layer that does not open, or an inner payload
	// that breaks the profile's rules. Only the author can cause it, which
	// is what makes it a final refusal rather than a transient failure.
	ErrLayerEnvelopeInvalid = errors.New("direct message: layered envelope refused")

	// ErrLayerReaderUnavailable — the envelope is layered and this reader
	// cannot open the outer layer for a reason of its own: it was built
	// without a network, or the identity cannot derive its layer key. It
	// says nothing about the envelope, must not be reported to its author
	// and is not a final refusal: the same envelope may read later.
	ErrLayerReaderUnavailable = errors.New("direct message: layered envelope needs a network-bound reader")

	// ErrEnvelopeTooLarge — the sealed envelope exceeds the relay body
	// limit. Nothing was produced; the plaintext must be shortened.
	ErrEnvelopeTooLarge = errors.New("direct message: envelope exceeds the relay body limit")

	// ErrLayeredSendInvalid — the request cannot be sealed into an envelope
	// a reader would accept: malformed id, time, network, control command,
	// or an author layer key that is not the sender's own.
	ErrLayeredSendInvalid = errors.New("direct message: invalid layered send request")
)

// dmLayerProfile is the one profile direct messages are sealed and read
// with. Any other classification is refused whole.
const dmLayerProfile = domain.LayerProfile1

// layerPrefixSeparator ends every profile's wire prefix. Classic data is
// unpadded base64url, whose alphabet has no '.', so a separator in a copy's
// data marks a layered copy even when its profile is unknown.
const layerPrefixSeparator = "."

// Equal-length signed markers preserve the relay and pending size limits.
// All carry profile 1. mp1 and mp2 bind HPKE and receipts to corsa-mainnet. mp2 also binds key derivation and KIDs to that ID.
const nativePrefix = "mp2."
const mainnetPrefix = "mp1."
const legacyPrefix = "lp1."

// LayeredMessageOpts are the parameters of one layered direct message.
// Every field is required. The time sealed into the copies is the
// message's own CreatedAt, as for a classic seal.
type LayeredMessageOpts struct {
	Mainnet   bool
	Network   domain.NetworkID
	MessageID domain.MessageID
	// RecipientLayerKey seals the recipient's copy.
	RecipientLayerKey domain.LayerPublicKey
	// AuthorLayerKey seals the author's own copy and must be the sender's
	// own key for its generation, or the author could not read its history.
	AuthorLayerKey domain.LayerPublicKey
}

func (o LayeredMessageOpts) validate(sender *identity.Identity, msg domain.OutgoingDM) error {
	if _, err := domain.AppendLayerNetworkID(nil, o.Network); err != nil {
		return fmt.Errorf("%w: %w", ErrLayeredSendInvalid, err)
	}
	if _, err := messageTime(msg); err != nil {
		return fmt.Errorf("%w: %w", ErrLayeredSendInvalid, err)
	}
	switch {
	case o.Network == domain.MainnetID && (o.AuthorLayerKey.Gen != domain.MainnetLayerGeneration || o.RecipientLayerKey.Gen != domain.MainnetLayerGeneration):
		return fmt.Errorf("%w: unexpected mainnet layer generation", ErrLayeredSendInvalid)
	case !o.MessageID.IsValid():
		return fmt.Errorf("%w: message id is not a UUID v4", ErrLayeredSendInvalid)
	case msg.Command.IsControl():
		return fmt.Errorf("%w: control command %q travels on the control topic", ErrLayeredSendInvalid, msg.Command)
	}
	own, err := sender.LayerEncapsulationKey(o.Network, o.AuthorLayerKey.Kind, o.AuthorLayerKey.Gen)
	if err != nil {
		return fmt.Errorf("%w: author layer key: %w", ErrLayeredSendInvalid, err)
	}
	if own.KID != o.AuthorLayerKey.KID {
		return fmt.Errorf("%w: author layer key is not the sender's own", ErrLayeredSendInvalid)
	}
	return nil
}

// EncryptLayeredForMessage builds a dm-v1 envelope of the dm topic under
// layer profile 1: the inner dm-v1 plaintext requires signed receipts and
// always carries the message reference, each copy is wrapped in the outer
// layer for its own role and key, and the envelope is signed after both
// copies are filled. The result is refused if it exceeds the relay limit.
//
// Nothing here checks that the recipient's layer key is authentic, so it
// has exactly one production caller — the seal of the service's protection
// gate, which compares SHA-256(ek) with the pin of the contact's stored
// requirement first — and TestLayeredSendHasOneProductionCaller keeps it
// that way. It is exported for that caller and for the tests of other
// packages that need a real layered envelope.
func EncryptLayeredForMessage(sender *identity.Identity, recipient domain.DMRecipient, msg domain.OutgoingDM, opts LayeredMessageOpts) (string, error) {
	if err := opts.validate(sender, msg); err != nil {
		return "", err
	}
	ref := v1MessageRef{
		Topic:     string(domain.DirectMessageTopic),
		ID:        string(opts.MessageID),
		Sender:    sender.Address,
		Recipient: recipient.Address.String(),
	}
	createdAt, err := messageTime(msg)
	if err != nil {
		return "", err
	}
	plain, err := marshalV1Plain(msg, &ref, true, createdAt)
	if err != nil {
		return "", err
	}
	encoded, err := sealLayeredEnvelope(sender, recipient, plain, opts)
	if err != nil {
		return "", err
	}
	if len(encoded) > domain.MaxRelayMessageBodyBytes {
		return "", fmt.Errorf("%w: %d bytes, limit %d", ErrEnvelopeTooLarge, len(encoded), domain.MaxRelayMessageBodyBytes)
	}
	return encoded, nil
}

// MaxLayeredInnerJSONBytes is the largest inner dm-v1 plaintext that still
// fits the relay limit under layer profile 1: the envelope length depends
// on the length of the inner JSON alone (docs/protocol/layered-encryption.md,
// envelope size), and this length gives exactly MaxRelayMessageBodyBytes.
const MaxLayeredInnerJSONBytes = 17137

// CheckLayeredInnerSize refuses, with ErrEnvelopeTooLarge, a message whose
// inner plaintext would not fit under layer profile 1. A message held for
// its recipient's key is checked by it when it is composed: its profile is
// not known yet, and a message that cannot be sealed under the strictest
// one must be refused while the author is still there to shorten it, not
// discovered too large after the key arrives.
func CheckLayeredInnerSize(ref domain.MessageRef, msg domain.OutgoingDM) error {
	createdAt, err := messageTime(msg)
	if err != nil {
		return err
	}
	plain, err := marshalV1Plain(msg, &v1MessageRef{Topic: ref.Topic, ID: ref.ID, Sender: ref.Sender, Recipient: ref.Recipient}, true, createdAt)
	if err != nil {
		return err
	}
	if len(plain) > MaxLayeredInnerJSONBytes {
		return fmt.Errorf("%w: inner message of %d bytes, limit %d", ErrEnvelopeTooLarge, len(plain), MaxLayeredInnerJSONBytes)
	}
	return nil
}

// sealLayeredEnvelope seals plain into both copies and signs the envelope.
// It neither validates the request nor bounds the size: that is the
// caller's, so a test can build what a broken author would sign.
func sealLayeredEnvelope(sender *identity.Identity, recipient domain.DMRecipient, plain []byte, opts LayeredMessageOpts) (string, error) {
	from, err := domain.ParsePeerIdentity(sender.Address)
	if err != nil {
		return "", fmt.Errorf("sender address: %w", err)
	}
	recipientKey, err := recipientBoxPublicKey(recipient)
	if err != nil {
		return "", err
	}
	binding := layered.Binding{
		MainnetContext: opts.Mainnet,
		Tag:            layered.ContextTagDM,
		Network:        opts.Network,
		Profile:        dmLayerProfile,
		From:           from,
		To:             recipient.Address,
	}
	recipientPart, err := sealLayeredCopy(binding, domain.LayerRoleRecipient, recipientKey, opts.RecipientLayerKey, plain)
	if err != nil {
		return "", err
	}
	senderPart, err := sealLayeredCopy(binding, domain.LayerRoleAuthor, sender.BoxPrivateKey.PublicKey(), opts.AuthorLayerKey, plain)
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

// sealLayeredCopy seals one copy with the inner layer and wraps its
// ciphertext in the outer layer bound to the inner ephemeral and nonce of
// this very copy.
func sealLayeredCopy(binding layered.Binding, role domain.LayerRole, boxKey *ecdh.PublicKey, layerKey domain.LayerPublicKey, plain []byte) (sealedPart, error) {
	box, err := ecdhgcm.Seal(boxKey, plain, dmKeyLabel)
	if err != nil {
		return sealedPart{}, err
	}
	inner, err := newInnerSealContext(box.EphemeralPub, box.Nonce)
	if err != nil {
		return sealedPart{}, err
	}
	binding.Role = role
	binding.Ephemeral = inner.ephemeral
	binding.Nonce = inner.nonce
	data, err := layered.Seal(binding, layerKey, box.Ciphertext)
	if err != nil {
		return sealedPart{}, err
	}
	if binding.Network == domain.MainnetID {
		data = nativePrefix + strings.TrimPrefix(data, legacyPrefix)
	} else if binding.MainnetContext {
		data = mainnetPrefix + strings.TrimPrefix(data, legacyPrefix)
	}
	return sealedPart{
		Ephemeral: base64.RawURLEncoding.EncodeToString(box.EphemeralPub),
		Nonce:     base64.RawURLEncoding.EncodeToString(box.Nonce),
		Data:      data,
	}, nil
}

// innerSealContext is the inner layer's ephemeral key and nonce of one
// copy, in the fixed-size form the outer layer's context takes.
type innerSealContext struct {
	ephemeral layered.InnerEphemeral
	nonce     layered.InnerNonce
}

func newInnerSealContext(ephemeral, nonce []byte) (innerSealContext, error) {
	var inner innerSealContext
	if len(ephemeral) != len(inner.ephemeral) || len(nonce) != len(inner.nonce) {
		return innerSealContext{}, fmt.Errorf("inner layer: ephemeral %d bytes, nonce %d bytes", len(ephemeral), len(nonce))
	}
	copy(inner.ephemeral[:], ephemeral)
	copy(inner.nonce[:], nonce)
	return inner, nil
}

// decodeInnerSealContext reads the copy's signed ephemeral and nonce. Both
// strings are covered by the signature, so a malformed one is the author's.
func decodeInnerSealContext(part sealedPart) (innerSealContext, error) {
	ephemeral, err := base64.RawURLEncoding.Strict().DecodeString(part.Ephemeral)
	if err != nil {
		return innerSealContext{}, fmt.Errorf("%w: decode ephemeral: %w", ErrLayerEnvelopeInvalid, err)
	}
	nonce, err := base64.RawURLEncoding.Strict().DecodeString(part.Nonce)
	if err != nil {
		return innerSealContext{}, fmt.Errorf("%w: decode nonce: %w", ErrLayerEnvelopeInvalid, err)
	}
	inner, err := newInnerSealContext(ephemeral, nonce)
	if err != nil {
		return innerSealContext{}, fmt.Errorf("%w: %w", ErrLayerEnvelopeInvalid, err)
	}
	return inner, nil
}

// classifyEnvelope decides the protection of a verified envelope from the
// prefixes of its two copies: the same registered prefix on both is that
// profile, no prefix on either is classic, anything else is refused. The
// prefix lives inside base64url(JSON), so only a parsed envelope shows it.
func classifyEnvelope(envelope sealedEnvelope) (domain.EnvelopeProtection, error) {
	recipientCopy, err := classifyCopy(envelope.Recipient.Data)
	if err != nil {
		return domain.EnvelopeProtection{}, err
	}
	senderCopy, err := classifyCopy(envelope.Sender.Data)
	if err != nil {
		return domain.EnvelopeProtection{}, err
	}
	if recipientCopy != senderCopy || copyPrefix(envelope.Recipient.Data) != copyPrefix(envelope.Sender.Data) {
		return domain.EnvelopeProtection{}, fmt.Errorf("%w: copies are %s and %s", ErrLayerEnvelopeInvalid, recipientCopy, senderCopy)
	}
	return recipientCopy, nil
}

func copyPrefix(data string) string {
	prefix, _, ok := strings.Cut(data, layerPrefixSeparator)
	if !ok {
		return ""
	}
	return prefix + layerPrefixSeparator
}

func classifyCopy(data string) (domain.EnvelopeProtection, error) {
	if payload, ok := strings.CutPrefix(data, nativePrefix); ok {
		if err := layered.CheckGeneration(dmLayerProfile, payload, domain.MainnetLayerGeneration); err != nil {
			return domain.EnvelopeProtection{}, fmt.Errorf("%w: %w", ErrLayerEnvelopeInvalid, err)
		}
		return domain.LayeredEnvelopeProtection(dmLayerProfile)
	}
	if strings.HasPrefix(data, mainnetPrefix) {
		return domain.LayeredEnvelopeProtection(domain.LayerProfile1)
	}
	prefix, _, marked := strings.Cut(data, layerPrefixSeparator)
	if !marked {
		return domain.ClassicEnvelopeProtection(), nil
	}
	profile, err := domain.LayerProfileForWirePrefix(prefix + layerPrefixSeparator)
	if err != nil {
		return domain.EnvelopeProtection{}, fmt.Errorf("%w: %w", ErrLayerEnvelopeInvalid, err)
	}
	protection, err := domain.LayeredEnvelopeProtection(profile)
	if err != nil {
		return domain.EnvelopeProtection{}, fmt.Errorf("%w: %w", ErrLayerEnvelopeInvalid, err)
	}
	return protection, nil
}

// EnvelopeInspection is what can be learned about an envelope without
// decrypting it.
type EnvelopeInspection struct {
	Mainnet    bool
	Protection domain.EnvelopeProtection
	// Fingerprint names the signed envelope independently of its byte form.
	Fingerprint domain.EnvelopeFingerprint
}

// InspectEnvelope verifies the signature and returns the classification and
// fingerprint of the verified parse. When the classification refuses the
// envelope (ErrLayerEnvelopeInvalid) the fingerprint is still set and the
// protection is left unclassified: the signature verified, and a final
// refusal is recorded by fingerprint.
func InspectEnvelope(senderAddress, senderPublicKeyBase64, recipientAddress, encoded string) (EnvelopeInspection, error) {
	verified, err := verifyEnvelopeParsed(senderAddress, senderPublicKeyBase64, recipientAddress, encoded)
	if err != nil {
		return EnvelopeInspection{}, err
	}
	inspection := EnvelopeInspection{Fingerprint: verified.fingerprint()}
	protection, err := classifyEnvelope(verified.envelope)
	if err != nil {
		return inspection, err
	}
	inspection.Protection = protection
	prefix := copyPrefix(verified.envelope.Recipient.Data)
	inspection.Mainnet = prefix == mainnetPrefix || prefix == nativePrefix
	return inspection, nil
}

// layeredEnvelopeOpener opens an envelope the classifier marked as layered.
// Whether a reader has a network is this type, not an empty string that
// might pass for one: networkLayers has one, unboundLayers has none.
type layeredEnvelopeOpener interface {
	openLayered(id *identity.Identity, verified verifiedEnvelope, profile domain.LayerProfileID, ref domain.MessageRef) (*PlainMessage, error)
}

// unboundLayers backs the classic reader and the package-level readers,
// which predate the layer and are not given a network.
type unboundLayers struct{}

func (unboundLayers) openLayered(*identity.Identity, verifiedEnvelope, domain.LayerProfileID, domain.MessageRef) (*PlainMessage, error) {
	return nil, ErrLayerReaderUnavailable
}

// networkLayers opens the outer layer for one validated network.
type networkLayers struct {
	stored  bool
	network domain.NetworkID
}

// EnvelopeReader reads dm-v1 envelopes of every protection: classic ones
// exactly as the package-level functions do, and layered ones when it was
// built for a network. The zero value is the classic reader.
type EnvelopeReader struct {
	layers layeredEnvelopeOpener
}

// ClassicEnvelopeReader reads classic envelopes only: the reader of a client
// without a node. A layered envelope is ErrLayerReaderUnavailable — a local
// failure that says nothing about the envelope.
func ClassicEnvelopeReader() EnvelopeReader {
	return EnvelopeReader{layers: unboundLayers{}}
}

// NewEnvelopeReader binds a reader to the node's network, which is part of
// every layer key and ciphertext context.
func NewEnvelopeReader(network domain.NetworkID) (EnvelopeReader, error) {
	if _, err := domain.AppendLayerNetworkID(nil, network); err != nil {
		return EnvelopeReader{}, err
	}
	return EnvelopeReader{layers: networkLayers{network: network}}, nil
}

// StoredEnvelopeReader is limited to importing pre-33 mainnet history.
// It must never be used for peer input or for forwarding.
func StoredEnvelopeReader() EnvelopeReader {
	return EnvelopeReader{layers: networkLayers{network: domain.MainnetID, stored: true}}
}

// ReadsLayers reports whether the reader was built for a network and so
// opens layered envelopes.
func (r EnvelopeReader) ReadsLayers() bool {
	_, bound := r.layers.(networkLayers)
	return bound
}

func (r EnvelopeReader) opener() layeredEnvelopeOpener {
	if r.layers == nil {
		return unboundLayers{}
	}
	return r.layers
}

// DecryptForMessage verifies and opens the envelope for id. A layered
// envelope requires the exact frame reference: topic and id must be
// present and match the sealed reference.
func (r EnvelopeReader) DecryptForMessage(id *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (*PlainMessage, error) {
	read, err := readEnvelope(id, ref, senderPublicKeyBase64, encoded, r.opener())
	return read.message, err
}

// OpenedEnvelope is an opened dm-v1 envelope together with the
// classification it was opened under.
type OpenedEnvelope struct {
	Message    *PlainMessage
	Protection domain.EnvelopeProtection
}

// OpenForMessage is DecryptForMessage together with the envelope's
// protection, taken from the same read: the application shows what
// protected the message, and a second parse to learn it could disagree
// with the one that opened it. Both fields are set only when the error is
// nil.
func (r EnvelopeReader) OpenForMessage(id *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (OpenedEnvelope, error) {
	read, err := readEnvelope(id, ref, senderPublicKeyBase64, encoded, r.opener())
	if err != nil {
		return OpenedEnvelope{}, err
	}
	return OpenedEnvelope{Message: read.message, Protection: read.protection}, nil
}

// OpenHistorySource authenticates and opens both incoming and outgoing
// data DMs before storage. Evidence and plaintext come from a single parse.
// The bool identifies a retired layer that cannot be replayed by the outbox.
func (r EnvelopeReader) OpenHistorySource(id *identity.Identity, ref domain.MessageRef, authorKey, body string) (LocalHistory, bool, error) {
	read, err := readEnvelope(id, ref, authorKey, body, r.opener())
	if err != nil {
		return LocalHistory{}, false, err
	}
	if domain.DMCommand(read.message.Command).IsControl() {
		return LocalHistory{}, false, ErrEnvelopeAuth
	}
	return LocalHistory{
		Message:       read.message,
		Fingerprint:   read.fingerprint,
		Protection:    domain.MessageProtectionOfEnvelope(read.protection),
		ReceiptPolicy: receiptPolicyOf(read.protection, read.message),
	}, read.legacyLayer, nil
}

// ReadForMessage is DecryptForMessage together with the envelope's receipt
// policy. The policy is set whenever the envelope verified and classified,
// also when the copy does not open (ErrSealedUnreadable) or the layered
// envelope is refused: a layer profile decides it without the plaintext.
// It is unset when verification or classification failed.
func (r EnvelopeReader) ReadForMessage(id *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (*PlainMessage, domain.ReceiptSignaturePolicy, error) {
	read, err := readEnvelope(id, ref, senderPublicKeyBase64, encoded, r.opener())
	if !read.protection.Valid() {
		return read.message, 0, err
	}
	return read.message, receiptPolicyOf(read.protection, read.message), err
}

// DataEnvelopeReceiptPolicy is the reader's form of the package function. A
// layered envelope is always layered_strict, including when the inner layer
// does not open.
func (r EnvelopeReader) DataEnvelopeReceiptPolicy(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (domain.ReceiptSignaturePolicy, error) {
	admission, err := r.AdmitDataEnvelope(recipient, ref, senderPublicKeyBase64, encoded)
	return admission.Policy, err
}

// AdmitDataEnvelope is DataEnvelopeReceiptPolicy together with the
// envelope's fingerprint, which stays set when the envelope is refused. The
// error class is the one DataEnvelopeReceiptPolicy returns.
func (r EnvelopeReader) AdmitDataEnvelope(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) (DataEnvelopeAdmission, error) {
	return admitDataEnvelope(recipient, ref, senderPublicKeyBase64, encoded, r.opener())
}

// VerifyDataEnvelopeForRecipient is the reader's form of the package
// function.
func (r EnvelopeReader) VerifyDataEnvelopeForRecipient(recipient *identity.Identity, ref domain.MessageRef, senderPublicKeyBase64, encoded string) error {
	_, err := r.DataEnvelopeReceiptPolicy(recipient, ref, senderPublicKeyBase64, encoded)
	return err
}

// openLayered checks the envelope in the order of the specification: size,
// the frame's topic and id, the reader's role, the outer layer, the inner
// layer, then the sealed reference and the receipt policy. The checks an
// intermediary can fail come before the layers are touched, so tampering
// in transit never reaches a final refusal.
func (r networkLayers) openLayered(id *identity.Identity, verified verifiedEnvelope, profile domain.LayerProfileID, ref domain.MessageRef) (*PlainMessage, error) {
	if profile != dmLayerProfile {
		return nil, fmt.Errorf("%w: profile %d is not read for direct messages", ErrLayerEnvelopeInvalid, uint8(profile))
	}
	if err := checkLayeredSize(verified); err != nil {
		return nil, err
	}
	if err := checkLayeredFrame(profile, ref); err != nil {
		return nil, err
	}
	role, part, err := layeredCopyFor(id.Address, verified.envelope)
	if err != nil {
		return nil, err
	}
	inner, ciphertext, err := r.openOuterLayer(id, verified.envelope, profile, role, part)
	if err != nil {
		return nil, err
	}
	message, err := openInnerLayer(id.BoxPrivateKey, inner, ciphertext)
	if err != nil {
		return nil, err
	}
	if err := checkLayeredReference(message, verified.envelope, ref); err != nil {
		return nil, err
	}
	if !message.SignedReceipts {
		return nil, fmt.Errorf("%w: inner layer does not require signed receipts", ErrLayerEnvelopeInvalid)
	}
	message.SignedReceiptRequired = true
	return &message.PlainMessage, nil
}

// checkLayeredSize bounds the signed form, before any layer is parsed. The
// received bytes can be longer than what the author signed (JSON whitespace,
// line breaks in base64) without touching the signature, so judging them
// would let transit turn a genuine envelope into a final refusal. The
// received bytes are bounded elsewhere: a relay_message body by the same
// limit at admission, a pushed body only by the connection's line limit.
func checkLayeredSize(verified verifiedEnvelope) error {
	size, err := verified.canonicalLen()
	if err != nil {
		return err
	}
	if size > domain.MaxRelayMessageBodyBytes {
		return fmt.Errorf("%w: signed envelope is %d bytes, limit %d", ErrLayerEnvelopeInvalid, size, domain.MaxRelayMessageBodyBytes)
	}
	return nil
}

// checkLayeredFrame refuses a frame the profile does not cover. Topic and id
// are not signed, so this is an authentication failure, not the author's.
func checkLayeredFrame(profile domain.LayerProfileID, ref domain.MessageRef) error {
	switch {
	case !profile.AllowsTopic(domain.MessageTopic(ref.Topic)):
		return fmt.Errorf("%w: topic %q is not carried by layer profile %d", ErrEnvelopeAuth, ref.Topic, uint8(profile))
	case ref.ID == "":
		return fmt.Errorf("%w: layered envelope read without a message id", ErrEnvelopeAuth)
	default:
		return nil
	}
}

// layeredCopyFor picks the reader's copy by address. A message to oneself is
// read through the recipient copy; the two copies are never tried in turn.
func layeredCopyFor(address string, envelope sealedEnvelope) (domain.LayerRole, sealedPart, error) {
	switch address {
	case envelope.To:
		return domain.LayerRoleRecipient, envelope.Recipient, nil
	case envelope.From:
		return domain.LayerRoleAuthor, envelope.Sender, nil
	default:
		return 0, sealedPart{}, fmt.Errorf("%w: identity is outside the envelope pair", ErrEnvelopeAuth)
	}
}

// openOuterLayer opens the copy's outer layer through the opener, which
// keeps the layer's private key to itself.
func (r networkLayers) openOuterLayer(opener layered.Opener, envelope sealedEnvelope, profile domain.LayerProfileID, role domain.LayerRole, part sealedPart) (innerSealContext, []byte, error) {
	from, err := domain.ParsePeerIdentity(envelope.From)
	if err != nil {
		return innerSealContext{}, nil, fmt.Errorf("%w: sender address: %w", ErrEnvelopeAuth, err)
	}
	to, err := domain.ParsePeerIdentity(envelope.To)
	if err != nil {
		return innerSealContext{}, nil, fmt.Errorf("%w: recipient address: %w", ErrEnvelopeAuth, err)
	}
	inner, err := decodeInnerSealContext(part)
	if err != nil {
		return innerSealContext{}, nil, err
	}
	binding := layered.Binding{
		Tag:       layered.ContextTagDM,
		Network:   r.network,
		Profile:   profile,
		From:      from,
		To:        to,
		Role:      role,
		Ephemeral: inner.ephemeral,
		Nonce:     inner.nonce,
	}
	data := part.Data
	if payload, native := strings.CutPrefix(data, nativePrefix); native {
		if r.network != domain.MainnetID {
			return innerSealContext{}, nil, ErrLayerEnvelopeInvalid
		}
		data = legacyPrefix + payload
	} else if r.network == domain.MainnetID {
		if !r.stored {
			return innerSealContext{}, nil, ErrLayerEnvelopeInvalid
		}
		binding.Network = domain.LegacyMainnetID
	}
	if payload, ok := strings.CutPrefix(data, mainnetPrefix); ok {
		binding.MainnetContext = true
		data = legacyPrefix + payload
	}
	ciphertext, err := layered.Open(binding, data, opener)
	if err != nil {
		return innerSealContext{}, nil, classifyOuterLayerFailure(err)
	}
	return inner, ciphertext, nil
}

// classifyOuterLayerFailure names the author only for what the author
// signed: a blob that does not parse, or a well-formed one that does not
// open under this reader's key. Everything else — the identity cannot
// derive its key, the binding this reader built is refused — is the
// reader's own failure and must not become a final refusal.
func classifyOuterLayerFailure(err error) error {
	switch {
	case errors.Is(err, layered.ErrLayerBlobInvalid), errors.Is(err, layered.ErrLayerOpenFailed):
		return fmt.Errorf("%w: outer layer: %w", ErrLayerEnvelopeInvalid, err)
	default:
		return fmt.Errorf("%w: outer layer: %w", ErrLayerReaderUnavailable, err)
	}
}

// openInnerLayer opens the classic layer. Its failure after the outer layer
// opened means the box key changed: the recoverable class.
func openInnerLayer(boxKey *ecdh.PrivateKey, inner innerSealContext, ciphertext []byte) (v1PlainMessage, error) {
	plain, err := ecdhgcm.Open(boxKey, &ecdhgcm.SealedBox{
		EphemeralPub: inner.ephemeral[:],
		Nonce:        inner.nonce[:],
		Ciphertext:   ciphertext,
	}, dmKeyLabel)
	if err != nil {
		return v1PlainMessage{}, sealedUnreadable(domain.LayerOpenOuterOpened)
	}
	var message v1PlainMessage
	if err := json.Unmarshal(plain, &message); err != nil {
		return v1PlainMessage{}, fmt.Errorf("%w: inner payload is not a direct message", ErrLayerEnvelopeInvalid)
	}
	return message, nil
}

// checkLayeredReference requires the sealed reference and its agreement with
// the frame and the signed addresses. It is what binds the unsigned topic and
// id to the envelope.
func checkLayeredReference(message v1PlainMessage, envelope sealedEnvelope, ref domain.MessageRef) error {
	if message.Ref == nil {
		return fmt.Errorf("%w: layered envelope without a sealed message reference", ErrEnvelopeAuth)
	}
	expected := v1MessageRef{Topic: ref.Topic, ID: ref.ID, Sender: envelope.From, Recipient: envelope.To}
	if *message.Ref != expected {
		return fmt.Errorf("%w: sealed message reference differs", ErrEnvelopeAuth)
	}
	return nil
}
