package protocol

import (
	"bytes"
	"crypto/ecdh"
	"encoding/base64"
	"encoding/json"
	"errors"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/crypto/ecdhgcm"
)

// Only the dm-v1 delivery fields and the author's public introduction
// travel inside the seal. The routed signature supplies both endpoints.
type dmDatagramWire struct {
	Version    byte   `json:"v"`
	ID         string `json:"id"`
	Flag       string `json:"flag"`
	CreatedAt  string `json:"created_at"`
	TTLSeconds int    `json:"ttl_seconds"`
	Body       string `json:"body"`
	PubKey     string `json:"pub_key"`
	BoxKey     string `json:"box_key"`
	BoxSig     string `json:"box_sig"`
}

const (
	dmDatagramEphemeral = 32
	dmDatagramPrefix    = dmDatagramEphemeral + 12 // X25519 public key and GCM nonce
	dmDatagramOverhead  = dmDatagramPrefix + 16    // GCM tag
)

var errDMDatagram = errors.New("dm: invalid sealed datagram")

func dmDatagramLabel(network domain.NetworkID, sender, recipient string) string {
	return "corsa-dm-datagram-v1|" + network.String() + "|" + sender + "|" + recipient
}

// SealDMDatagram wraps the original, already signed and encrypted message
// so intermediaries cannot read the message ID, creation time or TTL.
func SealDMDatagram(network domain.NetworkID, recipientBoxKey string, frame Frame) ([]byte, error) {
	if frame.Topic != "dm" || frame.Type != "send_message" || frame.Address == frame.Recipient ||
		!domain.MessageID(frame.ID).IsValid() || len(frame.Body) > domain.MaxRelayMessageBodyBytes {
		return nil, errDMDatagram
	}
	plain, err := json.Marshal(dmDatagramWire{
		Version: 1, ID: frame.ID, Flag: frame.Flag, CreatedAt: frame.CreatedAt, TTLSeconds: frame.TTLSeconds,
		Body: frame.Body, PubKey: frame.PubKey, BoxKey: frame.BoxKey, BoxSig: frame.BoxSig,
	})
	if err != nil || len(plain)+dmDatagramOverhead > domain.DatagramBulkPayloadCap {
		return nil, ErrDatagramPayloadTooLarge
	}
	key, err := base64.StdEncoding.Strict().DecodeString(recipientBoxKey)
	if err != nil {
		return nil, errDMDatagram
	}
	target, err := ecdh.X25519().NewPublicKey(key)
	if err != nil {
		return nil, errDMDatagram
	}
	box, err := ecdhgcm.Seal(target, plain, dmDatagramLabel(network, frame.Address, frame.Recipient))
	if err != nil {
		return nil, err
	}
	sealed := make([]byte, 0, len(plain)+dmDatagramOverhead)
	sealed = append(sealed, box.EphemeralPub...)
	sealed = append(sealed, box.Nonce...)
	return append(sealed, box.Ciphertext...), nil
}

// OpenDMDatagram binds the outer seal to the authenticated routed source
// and this recipient. The ordinary inbox must still authenticate the DM.
func OpenDMDatagram(network domain.NetworkID, local *identity.Identity, sender domain.PeerIdentity, sealed []byte) (Frame, error) {
	if local == nil || local.BoxPrivateKey == nil || sender.IsZero() || sender.String() == local.Address ||
		len(sealed) <= dmDatagramOverhead || len(sealed) > domain.DatagramBulkPayloadCap {
		return Frame{}, errDMDatagram
	}
	plain, err := ecdhgcm.Open(local.BoxPrivateKey, &ecdhgcm.SealedBox{
		EphemeralPub: sealed[:dmDatagramEphemeral],
		Nonce:        sealed[dmDatagramEphemeral:dmDatagramPrefix],
		Ciphertext:   sealed[dmDatagramPrefix:],
	}, dmDatagramLabel(network, sender.String(), local.Address))
	if err != nil {
		return Frame{}, errDMDatagram
	}
	var wire dmDatagramWire
	if json.Unmarshal(plain, &wire) != nil || wire.Version != 1 || !domain.MessageID(wire.ID).IsValid() {
		return Frame{}, errDMDatagram
	}
	// A single representation rejects duplicate fields and local bookkeeping.
	canonical, err := json.Marshal(wire)
	if err != nil || !bytes.Equal(plain, canonical) {
		return Frame{}, errDMDatagram
	}
	return Frame{
		Type: "send_message", Topic: "dm", Address: sender.String(), Recipient: local.Address,
		ID: wire.ID, Flag: wire.Flag, CreatedAt: wire.CreatedAt, TTLSeconds: wire.TTLSeconds,
		Body: wire.Body, PubKey: wire.PubKey, BoxKey: wire.BoxKey, BoxSig: wire.BoxSig,
	}, nil
}
