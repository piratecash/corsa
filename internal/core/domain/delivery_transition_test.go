package domain

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func everyDeliveryState() []DeliveryState {
	return []DeliveryState{
		DeliveryStateOf(DeliveryStatusSent),
		DeliveryStateOf(DeliveryStatusDelivered),
		DeliveryStateOf(DeliveryStatusSeen),
		DeliveryStateOf(DeliveryStatusAwaitingKey),
		UndeliverableDeliveryState(UndeliverableLayerRejected),
		UndeliverableDeliveryState(UndeliverableUnreadableByRecipient),
		UndeliverableDeliveryState(UndeliverablePendingOpenFailed),
		UndeliverableDeliveryState(UndeliverableNoSignedReceipt),
		UndeliverableDeliveryState(UndeliverableRecipientRefusedDM),
		UndeliverableDeliveryState(UndeliverableFileMissing),
	}
}

func everyDeliveryOperation() []DeliveryOperation {
	return []DeliveryOperation{
		DeliveryOpReceipt,
		DeliveryOpReplaceAwaitingKey,
		DeliveryOpSettleUndeliverable,
		DeliveryOpLateSignedReceipt,
	}
}

type deliveryStep struct {
	from, to DeliveryState
	op       DeliveryOperation
}

func (s deliveryStep) String() string {
	return fmt.Sprintf("%s -> %s by %s", s.from, s.to, s.op)
}

// TestDeliveryTransitionTable is the table row by row: exactly these steps
// are allowed, and every other combination of the statuses, the reasons and
// the operations is refused.
func TestDeliveryTransitionTable(t *testing.T) {
	sent := DeliveryStateOf(DeliveryStatusSent)
	delivered := DeliveryStateOf(DeliveryStatusDelivered)
	seen := DeliveryStateOf(DeliveryStatusSeen)
	awaiting := DeliveryStateOf(DeliveryStatusAwaitingKey)

	allowed := []deliveryStep{
		{awaiting, sent, DeliveryOpReplaceAwaitingKey},
		{awaiting, UndeliverableDeliveryState(UndeliverablePendingOpenFailed), DeliveryOpSettleUndeliverable},
		{awaiting, UndeliverableDeliveryState(UndeliverableRecipientRefusedDM), DeliveryOpSettleUndeliverable},
		{awaiting, UndeliverableDeliveryState(UndeliverableFileMissing), DeliveryOpSettleUndeliverable},
		{sent, delivered, DeliveryOpReceipt},
		{sent, seen, DeliveryOpReceipt},
		{delivered, seen, DeliveryOpReceipt},
		{sent, UndeliverableDeliveryState(UndeliverableLayerRejected), DeliveryOpSettleUndeliverable},
		{sent, UndeliverableDeliveryState(UndeliverableUnreadableByRecipient), DeliveryOpSettleUndeliverable},
		{sent, UndeliverableDeliveryState(UndeliverableNoSignedReceipt), DeliveryOpSettleUndeliverable},
		{UndeliverableDeliveryState(UndeliverableNoSignedReceipt), delivered, DeliveryOpLateSignedReceipt},
	}

	for _, from := range everyDeliveryState() {
		for _, to := range everyDeliveryState() {
			for _, op := range everyDeliveryOperation() {
				step := deliveryStep{from, to, op}
				want := slices.Contains(allowed, step)
				if got := DeliveryTransitionAllowed(from, to, op); got != want {
					t.Errorf("%s: allowed = %v, want %v", step, got, want)
				}
			}
		}
	}
}

// TestDeliveryTransitionForbiddenSteps names the refusals the table exists
// for, so a future row that reopens one of them fails with its reason.
func TestDeliveryTransitionForbiddenSteps(t *testing.T) {
	delivered := DeliveryStateOf(DeliveryStatusDelivered)
	seen := DeliveryStateOf(DeliveryStatusSeen)
	sent := DeliveryStateOf(DeliveryStatusSent)
	awaiting := DeliveryStateOf(DeliveryStatusAwaitingKey)

	for _, op := range everyDeliveryOperation() {
		for _, reason := range []UndeliverableReason{UndeliverableLayerRejected, UndeliverableUnreadableByRecipient, UndeliverablePendingOpenFailed, UndeliverableNoSignedReceipt} {
			terminal := UndeliverableDeliveryState(reason)
			// A late decrypt_failed only marks metadata: a confirmed
			// message never becomes undeliverable.
			if DeliveryTransitionAllowed(delivered, terminal, op) || DeliveryTransitionAllowed(seen, terminal, op) {
				t.Errorf("a confirmed message became %s by %s", terminal, op)
			}
			// The only exit from a terminal status is the late signed
			// receipt of no_signed_receipt, and only to delivered.
			for _, to := range everyDeliveryState() {
				exit := reason == UndeliverableNoSignedReceipt && to == delivered && op == DeliveryOpLateSignedReceipt
				if DeliveryTransitionAllowed(terminal, to, op) != exit {
					t.Errorf("%s -> %s by %s: allowed = %v", terminal, to, op, !exit)
				}
			}
		}
		// Nothing moves a row INTO awaiting_key: it is only ever inserted.
		for _, from := range everyDeliveryState() {
			if DeliveryTransitionAllowed(from, awaiting, op) {
				t.Errorf("%s -> awaiting_key by %s is allowed", from, op)
			}
		}
	}
	// awaiting_key is touched only by its own operations.
	if DeliveryTransitionAllowed(awaiting, sent, DeliveryOpReceipt) || DeliveryTransitionAllowed(awaiting, delivered, DeliveryOpReceipt) || DeliveryTransitionAllowed(awaiting, seen, DeliveryOpReceipt) {
		t.Error("a receipt moved an awaiting_key row")
	}
	// A refused signal: no_signed_receipt is a local verdict and never
	// stands for a pending message.
	if DeliveryTransitionAllowed(awaiting, UndeliverableDeliveryState(UndeliverableNoSignedReceipt), DeliveryOpSettleUndeliverable) {
		t.Error("an awaiting_key row became no_signed_receipt")
	}
	// No step back and no step in place.
	for _, state := range everyDeliveryState() {
		for _, op := range everyDeliveryOperation() {
			if DeliveryTransitionAllowed(state, state, op) {
				t.Errorf("%s -> itself by %s is allowed", state, op)
			}
		}
	}
	if DeliveryTransitionAllowed(seen, delivered, DeliveryOpReceipt) || DeliveryTransitionAllowed(delivered, sent, DeliveryOpReceipt) {
		t.Error("a receipt moved a status backwards")
	}
}

func TestDeliveryStatesThatAreNotStatesAreRefused(t *testing.T) {
	sent := DeliveryStateOf(DeliveryStatusSent)
	unnamed := DeliveryStateOf(DeliveryStatusUndeliverable) // a terminal status without its reason
	unknown := DeliveryStateOf(DeliveryStatus("queued"))
	for _, state := range []DeliveryState{{}, unnamed, unknown, UndeliverableDeliveryState(0)} {
		if state.Valid() {
			t.Fatalf("%s reports itself valid", state)
		}
		for _, op := range everyDeliveryOperation() {
			for _, other := range everyDeliveryState() {
				if DeliveryTransitionAllowed(state, other, op) || DeliveryTransitionAllowed(other, state, op) {
					t.Fatalf("%s took part in a step by %s", state, op)
				}
			}
		}
	}
	if _, named := unnamed.Reason(); named {
		t.Fatal("undeliverable without a reason reports one")
	}
	if reason, named := UndeliverableDeliveryState(UndeliverableLayerRejected).Reason(); !named || reason != UndeliverableLayerRejected {
		t.Fatalf("reason = %v, %v", reason, named)
	}
	if _, named := sent.Reason(); named {
		t.Fatal("sent reports a reason")
	}
}

// TestDeliveryTransitionSources is the table read the way a conditional
// UPDATE needs it: every state the target may replace by one operation.
func TestDeliveryTransitionSources(t *testing.T) {
	sent := DeliveryStateOf(DeliveryStatusSent)
	delivered := DeliveryStateOf(DeliveryStatusDelivered)
	seen := DeliveryStateOf(DeliveryStatusSeen)

	cases := []struct {
		to   DeliveryState
		op   DeliveryOperation
		want []DeliveryState
	}{
		{delivered, DeliveryOpReceipt, []DeliveryState{sent}},
		{seen, DeliveryOpReceipt, []DeliveryState{sent, delivered}},
		{sent, DeliveryOpReceipt, nil},
		{UndeliverableDeliveryState(UndeliverableLayerRejected), DeliveryOpReceipt, nil},
		{sent, DeliveryOpReplaceAwaitingKey, []DeliveryState{DeliveryStateOf(DeliveryStatusAwaitingKey)}},
		{delivered, DeliveryOpLateSignedReceipt, []DeliveryState{UndeliverableDeliveryState(UndeliverableNoSignedReceipt)}},
		{seen, DeliveryOpLateSignedReceipt, nil},
	}
	for _, tc := range cases {
		got := DeliveryTransitionSources(tc.to, tc.op)
		if !slices.Equal(got, tc.want) {
			t.Errorf("sources of %s by %s = %v, want %v", tc.to, tc.op, got, tc.want)
		}
	}
}

func TestRequireDeliveryTransition(t *testing.T) {
	sent := DeliveryStateOf(DeliveryStatusSent)
	if err := RequireDeliveryTransition(sent, UndeliverableDeliveryState(UndeliverableNoSignedReceipt), DeliveryOpSettleUndeliverable); err != nil {
		t.Fatalf("allowed step refused: %v", err)
	}
	err := RequireDeliveryTransition(DeliveryStateOf(DeliveryStatusSeen), UndeliverableDeliveryState(UndeliverableLayerRejected), DeliveryOpSettleUndeliverable)
	if !errors.Is(err, ErrDeliveryTransitionRefused) {
		t.Fatalf("forbidden step = %v, want ErrDeliveryTransitionRefused", err)
	}
}
