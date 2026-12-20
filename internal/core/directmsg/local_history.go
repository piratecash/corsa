package directmsg

import (
	"crypto/ed25519"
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

// LocalHistory is the verified, opened data of a single endpoint. Protection
// and receipt evidence describe the original transport, never the archive.
// A local signature certifies what the owner stored, not the peer's authorship.
type LocalHistory struct {
	Message       *PlainMessage `json:"-"`
	Fingerprint   domain.EnvelopeFingerprint
	Protection    domain.MessageProtection
	V2            bool
	WireHash      [32]byte
	ReceiptPolicy domain.ReceiptSignaturePolicy
}

func (LocalHistory) Format(s fmt.State, _ rune) { _, _ = s.Write([]byte("[local DM]")) }

// hist1.<owner signature>.<ephemeral>.<nonce>.<profile blob>.
// The version freezes the local key generation even if the network advances.
// Ref.Key length-frames every field, including topic, ID and both addresses.
const (
	LocalHistoryPrefix                            = "hist1."
	historySignatureDomain                        = "corsa-history-v1/sign\x00"
	historyBoxLabel                               = "corsa-history-v1/box"
	historyGeneration      domain.LayerGeneration = 2
	maxHistoryBytes                               = 2 * domain.MaxRelayMessageBodyBytes
)

// A local failure must never enter the peer decrypt-failure notice path.
var errLocalHistory = errors.New("direct message: invalid local history record")

// IsLocalHistory classifies a stored row. It does not authenticate it.
func IsLocalHistory(body string) bool { return strings.HasPrefix(body, LocalHistoryPrefix) }

// These fields are all encrypted. PlainMessage omits SignedReceiptRequired
// from its JSON representation, so preserve it explicitly here.
type historyPayload struct {
	Message       *PlainMessage
	Signed        bool
	Profile       domain.LayerProfileID
	Fingerprint   [32]byte
	V2            bool
	WireHash      [32]byte
	ReceiptPolicy domain.ReceiptSignaturePolicy
}

func (h LocalHistory) valid() bool {
	if h.Message == nil || h.Message.CreatedAt.IsZero() || domain.DMCommand(h.Message.Command).IsControl() || !h.Protection.Determined() {
		return false
	}
	switch {
	case h.V2:
		return h.Protection.IsClassic() && h.ReceiptPolicy == domain.ReceiptSignatureStrict && h.WireHash != [32]byte{}
	case h.Protection.IsClassic():
		if h.Message.SignedReceiptRequired {
			return h.ReceiptPolicy == domain.ReceiptSignatureNegotiated
		}
		return h.ReceiptPolicy == domain.ReceiptSignatureUnsigned
	default:
		profile, ok := h.Protection.LayerProfile()
		return ok && profile == dmLayerProfile && h.Message.SignedReceiptRequired &&
			h.ReceiptPolicy == domain.ReceiptSignatureLayeredStrict && !h.Fingerprint.IsZero()
	}
}

func historyBinding(id *identity.Identity, ref domain.MessageRef) (layered.Binding, error) {
	if id == nil || id.BoxPrivateKey == nil || len(id.PublicKey) != ed25519.PublicKeySize ||
		len(id.PrivateKey) != ed25519.PrivateKeySize || ref.Topic != "dm" || ref.ID == "" ||
		(id.Address != ref.Recipient && id.Address != ref.Sender) {
		return layered.Binding{}, errLocalHistory
	}
	from, err := domain.ParsePeerIdentity(ref.Sender)
	if err != nil {
		return layered.Binding{}, errLocalHistory
	}
	to, err := domain.ParsePeerIdentity(ref.Recipient)
	if err != nil {
		return layered.Binding{}, errLocalHistory
	}
	role := domain.LayerRoleRecipient
	if id.Address != ref.Recipient {
		role = domain.LayerRoleAuthor
	}
	return layered.Binding{Tag: layered.ContextTagDM, Network: domain.MainnetID, Profile: dmLayerProfile,
		From: from, To: to, Role: role}, nil
}

// SealLocalHistory accepts only already authenticated, opened data from a
// storage boundary. Return no replacement unless it round-trips exactly.
func SealLocalHistory(id *identity.Identity, ref domain.MessageRef, h LocalHistory) (string, error) {
	b, err := historyBinding(id, ref)
	if err != nil || !h.valid() {
		return "", errLocalHistory
	}
	profile, _ := h.Protection.LayerProfile()
	payload := historyPayload{Message: h.Message, Signed: h.Message.SignedReceiptRequired, Profile: profile,
		Fingerprint: h.Fingerprint, V2: h.V2, WireHash: h.WireHash, ReceiptPolicy: h.ReceiptPolicy}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", errLocalHistory
	}
	defer clear(raw)
	box, err := ecdhgcm.Seal(id.BoxPrivateKey.PublicKey(), raw, historyBoxLabel)
	if err != nil {
		return "", errLocalHistory
	}
	key, err := id.LayerEncapsulationKey(b.Network, domain.LayerKindMLKEM768, historyGeneration)
	if err != nil {
		return "", errLocalHistory
	}
	copy(b.Ephemeral[:], box.EphemeralPub)
	copy(b.Nonce[:], box.Nonce)
	outer, err := layered.Seal(b, key, box.Ciphertext)
	if err != nil {
		return "", errLocalHistory
	}
	enc := base64.RawURLEncoding
	part := enc.EncodeToString(box.EphemeralPub) + "." + enc.EncodeToString(box.Nonce) + "." + outer
	signature := ed25519.Sign(id.PrivateKey, []byte(historySignatureDomain+ref.Key()+part))
	body := LocalHistoryPrefix + enc.EncodeToString(signature) + "." + part
	recovered, err := OpenLocalHistory(id, ref, body)
	if err != nil || !h.equal(recovered) {
		return "", errLocalHistory
	}
	return body, nil
}

func (h LocalHistory) equal(other LocalHistory) bool {
	a, b := *h.Message, *other.Message
	a.CreatedAt, b.CreatedAt = a.CreatedAt.UTC(), b.CreatedAt.UTC()
	h.Message, other.Message = nil, nil
	return h == other && a == b
}

// Require generation 2 at the point where the profile parser asks for a
// key. No legacy private key is ever derived by an archive read.
type historyOpener struct{ *identity.Identity }

func (o historyOpener) LayerEncapsulationKey(n domain.NetworkID, kind domain.LayerKind, gen domain.LayerGeneration) (domain.LayerPublicKey, error) {
	if gen != historyGeneration {
		return domain.LayerPublicKey{}, errLocalHistory
	}
	return o.Identity.LayerEncapsulationKey(n, kind, gen)
}

// OpenLocalHistory is for database reads only. Verify the owner's signature
// before attempting to open either layer or returning any receipt evidence.
func OpenLocalHistory(id *identity.Identity, ref domain.MessageRef, body string) (LocalHistory, error) {
	b, err := historyBinding(id, ref)
	if err != nil || !IsLocalHistory(body) || len(body) > maxHistoryBytes {
		return LocalHistory{}, errLocalHistory
	}
	sigText, part, ok := strings.Cut(body[len(LocalHistoryPrefix):], ".")
	enc := base64.RawURLEncoding.Strict()
	key, err := identity.ParsePublicKey(id.PublicKey)
	if err != nil || key.Fingerprint() != id.Address {
		return LocalHistory{}, errLocalHistory
	}
	signature, err := enc.DecodeString(sigText)
	if !ok || err != nil || len(sigText) != enc.EncodedLen(ed25519.SignatureSize) ||
		!key.Verify([]byte(historySignatureDomain+ref.Key()+part), signature) {
		return LocalHistory{}, errLocalHistory
	}
	eph, rest, _ := strings.Cut(part, ".")
	nonce, data, _ := strings.Cut(rest, ".")
	inner, err := decodeInnerSealContext(sealedPart{Ephemeral: eph, Nonce: nonce})
	if err != nil {
		return LocalHistory{}, errLocalHistory
	}
	b.Ephemeral, b.Nonce = inner.ephemeral, inner.nonce
	ct, err := layered.Open(b, data, historyOpener{id})
	if err != nil {
		return LocalHistory{}, errLocalHistory
	}
	raw, err := ecdhgcm.Open(id.BoxPrivateKey, &ecdhgcm.SealedBox{EphemeralPub: b.Ephemeral[:], Nonce: b.Nonce[:], Ciphertext: ct}, historyBoxLabel)
	if err != nil {
		return LocalHistory{}, errLocalHistory
	}
	defer clear(raw)
	var p historyPayload
	if json.Unmarshal(raw, &p) != nil || p.Message == nil {
		return LocalHistory{}, errLocalHistory
	}
	p.Message.SignedReceiptRequired = p.Signed
	protection := domain.ClassicMessageProtection()
	if p.Profile != 0 {
		protection, err = domain.LayeredMessageProtection(p.Profile)
		if err != nil {
			return LocalHistory{}, errLocalHistory
		}
	}
	h := LocalHistory{Message: p.Message, Fingerprint: p.Fingerprint, Protection: protection,
		V2: p.V2, WireHash: p.WireHash, ReceiptPolicy: p.ReceiptPolicy}
	if !h.valid() {
		return LocalHistory{}, errLocalHistory
	}
	return h, nil
}
