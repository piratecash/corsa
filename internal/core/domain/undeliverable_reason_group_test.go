package domain

import "testing"

// The bubble shows two groups of the terminal status, and a resend without
// the layer is offered for two reasons only; both are properties of the
// reason, so a reason added later is placed by this table and not by a
// default.
func TestUndeliverableReasonGroups(t *testing.T) {
	cases := []struct {
		reason      UndeliverableReason
		emitted     bool
		resendOffer bool
	}{
		{UndeliverableLayerRejected, true, false},
		{UndeliverableUnreadableByRecipient, true, true},
		{UndeliverableNoSignedReceipt, true, true},
		{UndeliverablePendingOpenFailed, false, false},
		{UndeliverableRecipientRefusedDM, false, false},
		{UndeliverableFileMissing, false, false},
	}
	if len(cases) != len(undeliverableReasonText) {
		t.Fatalf("the table covers %d reasons, the vocabulary has %d", len(cases), len(undeliverableReasonText))
	}
	for _, tc := range cases {
		if got := tc.reason.ReachedNetwork(); got != tc.emitted {
			t.Errorf("%s.ReachedNetwork() = %v, want %v", tc.reason, got, tc.emitted)
		}
		if got := tc.reason.OffersResendWithoutLayer(); got != tc.resendOffer {
			t.Errorf("%s.OffersResendWithoutLayer() = %v, want %v", tc.reason, got, tc.resendOffer)
		}
	}
	if UndeliverableReason(0).ReachedNetwork() || UndeliverableReason(0).OffersResendWithoutLayer() {
		t.Error("a value that is not a reason must answer no to both")
	}
}
