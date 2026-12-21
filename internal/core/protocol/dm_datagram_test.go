package protocol

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

func TestDMDatagramBulkBoundary(t *testing.T) {
	sender, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	reader, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	src := domain.PeerIdentityFromWire(sender.Address)
	box := identity.BoxPublicKeyBase64(reader.BoxPublicKey)
	id, err := NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	frame := Frame{Type: "send_message", Topic: "dm", ID: string(id), Address: sender.Address, Recipient: reader.Address,
		Flag: string(MessageFlagImmutable), CreatedAt: "2026-03-16T19:05:01Z", PubKey: identity.PublicKeyBase64(sender.PublicKey),
		BoxKey: identity.BoxPublicKeyBase64(sender.BoxPublicKey), BoxSig: identity.SignBoxKeyBinding(sender)}
	// Only the outer seal is under test. The inbox validates the DM itself.
	packet, err := SealDMDatagram(domain.MainnetID, box, frame)
	if err != nil {
		t.Fatal(err)
	}
	frame.Body = strings.Repeat("x", domain.DatagramBulkPayloadCap-len(packet))
	packet, err = SealDMDatagram(domain.MainnetID, box, frame)
	if err != nil || len(packet) != domain.DatagramBulkPayloadCap {
		t.Fatalf("at cap %d: %v", len(packet), err)
	}
	again, err := SealDMDatagram(domain.MainnetID, box, frame)
	if err != nil || bytes.Equal(again, packet) {
		t.Fatalf("no fresh seal: %v", err)
	}
	got, err := OpenDMDatagram(domain.MainnetID, reader, src, packet)
	if err != nil || got.Body != frame.Body || got.ID != frame.ID || got.CreatedAt != frame.CreatedAt {
		t.Fatalf("round trip: %v", err)
	}
	frame.Body += "x"
	if _, err := SealDMDatagram(domain.MainnetID, box, frame); !errors.Is(err, ErrDatagramPayloadTooLarge) {
		t.Fatalf("over cap: %v", err)
	}
	packet[len(packet)-1] ^= 1
	for _, bad := range [][]byte{nil, packet[:32], packet[:44], packet[:60], packet, append(packet, 0)} {
		if _, err := OpenDMDatagram(domain.MainnetID, reader, src, bad); err == nil {
			t.Fatalf("accepted malformed packet of length %d", len(bad))
		}
	}
}
