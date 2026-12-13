package service

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
)

// An own row's note is read whole: the send's part from any row, the
// verdict's reason only from a settled one, and a part that cannot be read
// is left out without taking the other with it.
func TestOwnMessageNoteOfARow(t *testing.T) {
	cases := []struct {
		name  string
		entry chatlog.Entry
		want  domain.OwnMessageNote
	}{
		{
			name:  "settled with its reason and a send note",
			entry: chatlog.Entry{DeliveryStatus: domain.DeliveryStatusUndeliverable, Metadata: `{"undeliverable_reason":"no_signed_receipt","layer_key_conflict":true}`},
			want:  domain.OwnMessageNote{Send: domain.OwnSendNote{KeyConflict: true}, Undeliverable: domain.Some(domain.UndeliverableNoSignedReceipt)},
		},
		{
			name:  "a reason on a row that is not settled is not a verdict",
			entry: chatlog.Entry{DeliveryStatus: domain.DeliveryStatusSent, Metadata: `{"undeliverable_reason":"no_signed_receipt"}`},
			want:  domain.OwnMessageNote{},
		},
		{
			name:  "an unreadable send note keeps the reason",
			entry: chatlog.Entry{DeliveryStatus: domain.DeliveryStatusUndeliverable, Metadata: `{"undeliverable_reason":"file_missing","classic_reason":"because"}`},
			want:  domain.OwnMessageNote{Undeliverable: domain.Some(domain.UndeliverableFileMissing)},
		},
		{
			name:  "nothing stored",
			entry: chatlog.Entry{DeliveryStatus: domain.DeliveryStatusSent},
			want:  domain.OwnMessageNote{},
		},
	}
	for _, tc := range cases {
		if got := ownMessageNoteOf(tc.entry); got != tc.want {
			t.Errorf("%s: note = %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
