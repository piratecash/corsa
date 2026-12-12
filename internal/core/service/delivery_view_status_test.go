package service

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

const (
	viewAwaitingKey   = string(domain.DeliveryStatusAwaitingKey)
	viewUndeliverable = string(domain.DeliveryStatusUndeliverable)
	viewUnknown       = "from-a-newer-build"
)

// TestReceiptViewStepFollowsTheTable: the view moves a message the way the
// chatlog does — a receipt goes sent → delivered → seen and nowhere else.
// A status the view does not know is not the bottom of a ladder: nothing
// replaces it and it replaces nothing.
func TestReceiptViewStepFollowsTheTable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		from, to string
		want     viewStatusStep
	}{
		{"", MessageStatusSent, viewStatusAdvances},
		{"", MessageStatusSeen, viewStatusAdvances},
		{MessageStatusQueued, MessageStatusSent, viewStatusAdvances},
		{MessageStatusQueued, MessageStatusDelivered, viewStatusAdvances},
		{"retrying", MessageStatusDelivered, viewStatusAdvances},
		{MessageStatusSent, MessageStatusDelivered, viewStatusAdvances},
		{MessageStatusSent, MessageStatusSeen, viewStatusAdvances},
		{MessageStatusDelivered, MessageStatusSeen, viewStatusAdvances},

		{MessageStatusSent, MessageStatusSent, viewStatusSamePlace},
		{MessageStatusSeen, MessageStatusSeen, viewStatusSamePlace},
		{"", MessageStatusQueued, viewStatusSamePlace},
		{MessageStatusQueued, "", viewStatusSamePlace},
		{viewUndeliverable, viewUndeliverable, viewStatusSamePlace},

		{MessageStatusSeen, MessageStatusDelivered, viewStatusRefused},
		{MessageStatusDelivered, MessageStatusSent, viewStatusRefused},
		{MessageStatusSent, MessageStatusQueued, viewStatusRefused},
		{MessageStatusSent, "", viewStatusRefused},

		{viewAwaitingKey, MessageStatusSent, viewStatusRefused},
		{viewAwaitingKey, MessageStatusDelivered, viewStatusRefused},
		{viewUndeliverable, MessageStatusSent, viewStatusRefused},
		{viewUndeliverable, MessageStatusDelivered, viewStatusRefused},
		{viewUndeliverable, MessageStatusSeen, viewStatusRefused},
		{MessageStatusSent, viewUndeliverable, viewStatusRefused},
		{MessageStatusQueued, viewAwaitingKey, viewStatusRefused},
		{"", viewUndeliverable, viewStatusRefused},

		{viewUnknown, MessageStatusSent, viewStatusRefused},
		{viewUnknown, MessageStatusSeen, viewStatusRefused},
		{MessageStatusSeen, viewUnknown, viewStatusRefused},
		{"", viewUnknown, viewStatusRefused},
		{viewUnknown, "", viewStatusRefused},
	} {
		if got := receiptViewStep(tc.from, tc.to); got != tc.want {
			t.Errorf("receiptViewStep(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
}

func TestCacheNeverMovesPendingTerminalOrUnknownStatuses(t *testing.T) {
	t.Parallel()
	peer := domaintest.ID("bob")
	for _, held := range []string{viewAwaitingKey, viewUndeliverable, viewUnknown} {
		cache := NewConversationCache()
		cache.Load(peer, []DirectMessage{{ID: "m1", ReceiptStatus: held}}, 0)
		for _, receipt := range []string{MessageStatusSent, MessageStatusDelivered, MessageStatusSeen} {
			if cache.UpdateStatus("m1", receipt, domain.TimeOf(time.Now()), true) {
				t.Fatalf("a %s receipt moved a %s message", receipt, held)
			}
		}
		if got := cache.Messages()[0].ReceiptStatus; got != held {
			t.Fatalf("%s became %s", held, got)
		}
	}

	cache := NewConversationCache()
	cache.Load(peer, []DirectMessage{{ID: "m1", ReceiptStatus: MessageStatusDelivered}}, 0)
	for _, status := range []string{viewUndeliverable, viewAwaitingKey, viewUnknown} {
		if cache.UpdateStatus("m1", status, domain.TimeOf(time.Now()), true) {
			t.Fatalf("a receipt set %s", status)
		}
	}
	if got := cache.Messages()[0].ReceiptStatus; got != MessageStatusDelivered {
		t.Fatalf("delivered became %s", got)
	}
}

// TestReloadNeverDowngradesATerminalStatus: a live answer that is behind
// the snapshot, or that the view cannot place, does not overwrite it.
func TestReloadNeverDowngradesATerminalStatus(t *testing.T) {
	t.Parallel()
	peer := domaintest.ID("bob")
	for _, tc := range []struct{ live, loaded, want string }{
		{MessageStatusSent, viewUndeliverable, viewUndeliverable},
		{MessageStatusQueued, viewAwaitingKey, viewAwaitingKey},
		{viewUnknown, MessageStatusSent, MessageStatusSent},
		{viewUnknown, viewUndeliverable, viewUndeliverable},
	} {
		cache := NewConversationCache()
		cache.Load(peer, []DirectMessage{{ID: "m1", ReceiptStatus: tc.live}}, 0)
		cache.Load(peer, []DirectMessage{{ID: "m1", ReceiptStatus: tc.loaded}}, 0)
		if got := cache.Messages()[0].ReceiptStatus; got != tc.want {
			t.Errorf("live %q, loaded %q: kept %q, want %q", tc.live, tc.loaded, got, tc.want)
		}
	}
}
