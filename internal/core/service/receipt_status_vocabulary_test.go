package service

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// TestReceiptOnlyRecordsDeliveryAndSeen: a receipt names delivered or seen.
// The statuses of layered delivery are this node's own verdicts; a peer that
// writes one into a receipt must not have it reported as recorded — that
// answer stops the node's retry for a message nobody confirmed.
func TestReceiptOnlyRecordsDeliveryAndSeen(t *testing.T) {
	t.Parallel()
	adapter, store, author := policyAdapterForTest(t)
	for _, status := range []string{string(domain.DeliveryStatusAwaitingKey), string(domain.DeliveryStatusUndeliverable), string(domain.DeliveryStatusSent), "bogus"} {
		envelope, recipient := outgoingDMForContextTest(t, author)
		if got := adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != node.StoreInserted {
			t.Fatalf("StoreMessage = %v, want StoreInserted", got)
		}
		receipt := protocol.DeliveryReceipt{MessageID: envelope.ID, Sender: recipient.Address, Recipient: author.Address,
			Status: status, DeliveredAt: time.Now().UTC()}
		if adapter.UpdateDeliveryStatus(t.Context(), receipt) {
			t.Fatalf("a receipt with status %q was reported as recorded", status)
		}
		row, _, err := store.EntryByRef(t.Context(), domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient})
		if err != nil {
			t.Fatal(err)
		}
		if row.DeliveryStatus != chatlog.StatusSent {
			t.Fatalf("a receipt with status %q moved the row to %q", status, row.DeliveryStatus)
		}
	}
}
