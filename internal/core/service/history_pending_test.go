package service

import (
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

func TestMigratePendingBody(t *testing.T) {
	id, peer := newEnvelopeIdentityForTest(t), newEnvelopeIdentityForTest(t)
	decision, err := domain.NewPendingDMDecision(domain.DMProtectionRequireLayered, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := pendingRowMetadata(decision)
	if err != nil {
		t.Fatal(err)
	}
	msg := identity.PendingMessage{
		Network: domain.LegacyMainnetID, Recipient: domain.PeerIdentityFromWire(peer.Address),
		ID: "2f7c51e8-6a0b-4c1d-9e3f-5a6b7c8d9e0f", CreatedAt: time.Unix(1700000000, 123).UTC(), Decision: decision,
	}
	const payload = `{"body":"PRIVATE_PENDING_BODY","reply_to":"reply","retry_of":"original","require_layer":true,"extra":"preserve"}`
	seal, err := id.SealPending(msg, []byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	entry := chatlog.Entry{Sender: id.Address, Recipient: peer.Address, ID: string(msg.ID), Body: string(seal),
		DeliveryStatus: domain.DeliveryStatusAwaitingKey, CreatedAt: msg.CreatedAt.Format(time.RFC3339Nano), Metadata: meta}
	body, err := migratePendingBody(id, entry)
	if err != nil || !strings.HasPrefix(body, mainnetPendingPrefix) || strings.Contains(body, "PRIVATE_PENDING_BODY") {
		t.Fatalf("migration failed: %v", err)
	}
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	text, err := openPendingText(id, domain.MainnetID, ref, msg.CreatedAt, decision, body)
	if err != nil || !text.RequireLayer || text.WithoutLayer || text.RetryOf != "original" || text.ReplyTo != "reply" {
		t.Fatalf("pending decision or message changed: %v", err)
	}
	msg.Network = domain.MainnetID
	opened, err := id.OpenPending(msg, identity.SealedPending(identity.PendingSealPrefix+strings.TrimPrefix(body, mainnetPendingPrefix)))
	if err != nil || string(opened) != payload {
		t.Fatal("pending bytes changed")
	}
	other, err := domain.NewPendingDMDecision(domain.DMProtectionPreferLayered)
	if err != nil {
		t.Fatal(err)
	}
	otherMeta, err := pendingRowMetadata(other)
	if err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*chatlog.Entry){
		func(e *chatlog.Entry) { e.Body = body },
		func(e *chatlog.Entry) {
			e.Body = identity.PendingSealPrefix + strings.TrimPrefix(body, mainnetPendingPrefix)
		},
		func(e *chatlog.Entry) { e.Sender = peer.Address },
		func(e *chatlog.Entry) { e.Recipient = newEnvelopeIdentityForTest(t).Address },
		func(e *chatlog.Entry) { e.CreatedAt = msg.CreatedAt.Add(time.Nanosecond).Format(time.RFC3339Nano) },
		func(e *chatlog.Entry) { e.ID = "2f7c51e8-6a0b-4c1d-9e3f-5a6b7c8d9e0a" },
		func(e *chatlog.Entry) { e.Metadata = otherMeta },
		func(e *chatlog.Entry) { e.DeliveryStatus = domain.DeliveryStatusSent },
	} {
		row := entry
		alter(&row)
		if data, err := migratePendingBody(id, row); err == nil || data != "" {
			t.Fatal("foreign, relabelled or mismatched pending row migrated")
		}
	}
}
