package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// target_proof_probe_test.go covers the registry of live questions whose
// answer must carry the target's proof over this very attempt: the
// signed-receipts capability question and the live question for a
// contact's record (docs/protocol/identity-lookup.md, target_proof). The
// authorizer checks an answer against the question of its label before it
// may claim a reverse slot, and checks only: the question stays registered
// and unanswered until the handler completes it.

// liveRecordQuestion is the request bytes of the live record question.
func liveRecordQuestion(t *testing.T) []byte {
	t.Helper()
	request, err := protocol.BuildGetIdentityPayload(protocol.GetIdentityPayload{V: domain.IdentityLookupSchemaVersion, TargetProof: true})
	if err != nil {
		t.Fatal(err)
	}
	return request
}

// liveRecordAnswer is owner's post_identity answer to request on label,
// with owner's proof over exactly that attempt.
func liveRecordAnswer(t *testing.T, owner *identity.Identity, label domain.PeerIdentity, request []byte, record protocol.SignedIdentityRecord) []byte {
	t.Helper()
	answer, err := protocol.BuildPostIdentityPayload(protocol.PostIdentityPayload{
		V: domain.IdentityLookupSchemaVersion, Record: record,
		TargetProof: protocol.SignTargetProof(owner, keyMaterialTestNetwork, label, request, record),
	})
	if err != nil {
		t.Fatal(err)
	}
	return answer
}

func liveRecordProbe(target domain.PeerIdentity, request []byte) targetProofProbe {
	return targetProofProbe{
		purpose: targetProofLayerRecord,
		target:  target,
		hash:    sha256.Sum256(request),
		admits:  admitsAnyRecord,
		answer:  make(chan []byte, 1),
	}
}

func TestTargetProofProbeOfALiveRecord(t *testing.T) {
	t.Parallel()
	owner := mustGenerateIdentity(t)
	target := domain.PeerIdentityFromWire(owner.Address)
	label := domain.PeerIdentity{7}
	request := liveRecordQuestion(t)
	record, _ := issueLayerTestRecord(t, owner, keyMaterialTestNetwork, 3)
	answer := liveRecordAnswer(t, owner, label, request, record)
	probe := liveRecordProbe(target, request)

	if !probe.verifies(keyMaterialTestNetwork, label, answer) {
		t.Fatal("the owner's exact answer was refused")
	}
	if probe.verifies(keyMaterialTestNetwork, domain.PeerIdentity{8}, answer) {
		t.Fatal("an answer was accepted for another attempt label")
	}
	stranger := mustGenerateIdentity(t)
	strangerRecord, _ := issueLayerTestRecord(t, stranger, keyMaterialTestNetwork, 3)
	if probe.verifies(keyMaterialTestNetwork, label, liveRecordAnswer(t, stranger, label, request, strangerRecord)) {
		t.Fatal("another identity's record was accepted as the target's")
	}
	unproven, err := protocol.BuildPostIdentityPayload(protocol.PostIdentityPayload{V: domain.IdentityLookupSchemaVersion, Record: record})
	if err != nil {
		t.Fatal(err)
	}
	if probe.verifies(keyMaterialTestNetwork, label, unproven) {
		t.Fatal("a record without the target's proof was accepted as a live answer")
	}
	receiptsQuestion, err := protocol.BuildGetIdentityPayload(protocol.GetIdentityPayload{
		V: domain.IdentityLookupSchemaVersion, TargetProof: true,
		Required: []string{domain.LookupRequirementSignedDirectReceipts},
	})
	if err != nil {
		t.Fatal(err)
	}
	if probe.verifies(keyMaterialTestNetwork, label, liveRecordAnswer(t, owner, label, receiptsQuestion, record)) {
		t.Fatal("a proof over another question was accepted")
	}
}

// postIdentityDelivery is a post_identity answer arriving at local, echoed
// to label.
func postIdentityDelivery(t *testing.T, local, label, subject domain.PeerIdentity, payload []byte) datagram.DeliveryContext {
	t.Helper()
	frame := protocol.DatagramFrame{
		Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeResponse, Class: domain.DatagramClassControl,
		Src: subject, Dst: label, TTL: datagram.ResponseTTL(), DType: domain.DTypePostIdentity, Payload: payload,
	}
	return keyMaterialDelivery(t, frame, local, domain.ConnID(41))
}

func TestPostIdentityAuthorizerChecksALiveRecordAnswerWithoutSideEffects(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, true)
	layer := svc.datagramLayer()
	if layer == nil {
		t.Fatal("the fixture has no datagram plane")
	}
	local := domain.PeerIdentityFromWire(svc.Address())
	owner := mustGenerateIdentity(t)
	target := domain.PeerIdentityFromWire(owner.Address)
	label := domain.PeerIdentity{9, 9}
	request := liveRecordQuestion(t)
	record, _ := issueLayerTestRecord(t, owner, keyMaterialTestNetwork, 4)
	probe := liveRecordProbe(target, request)
	if err := layer.relayReceiptProbes.register(label, probe); err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { layer.relayReceiptProbes.forget(label) })

	authorizer := &postIdentityAuthorizer{svc: svc}
	forged := liveRecordAnswer(t, owner, domain.PeerIdentity{1, 2, 3}, request, record)
	if decision := authorizer.Authorize(context.Background(), postIdentityDelivery(t, local, label, target, forged), forged); decision.Accepted() {
		t.Fatal("an answer proved over another attempt was authorized")
	}
	genuine := liveRecordAnswer(t, owner, label, request, record)
	if decision := authorizer.Authorize(context.Background(), postIdentityDelivery(t, local, label, target, genuine), genuine); !decision.Accepted() {
		t.Fatalf("the owner's answer was refused: %v", decision.Err())
	}
	// Checking is all the authorizer does: the question is still open and
	// nothing has been handed to the waiting caller.
	if _, open := layer.relayReceiptProbes.find(label); !open {
		t.Fatal("authorizing an answer closed the question")
	}
	if len(probe.answer) != 0 {
		t.Fatal("authorizing an answer handed it to the caller")
	}

	handler := &postIdentityHandler{svc: svc}
	if result := handler.Handle(context.Background(), postIdentityDelivery(t, local, label, target, genuine), genuine); result.Outcome() != datagram.HandlerAccepted {
		t.Fatalf("the handler did not take the answer: %v", result.Err())
	}
	select {
	case delivered := <-probe.answer:
		if string(delivered) != string(genuine) {
			t.Fatal("the caller received other bytes than the answer")
		}
	default:
		t.Fatal("the handler did not hand the answer to the caller")
	}
	if _, open := layer.relayReceiptProbes.find(label); open {
		t.Fatal("an answered question stayed open")
	}
}

func TestTargetProofProbesAreBoundedPerPurpose(t *testing.T) {
	t.Parallel()
	var probes targetProofProbes
	for i := range maxTargetProofProbes[targetProofLayerRecord] {
		if err := probes.register(domain.PeerIdentity{1, byte(i)}, targetProofProbe{purpose: targetProofLayerRecord}); err != nil {
			t.Fatalf("register %d: %v", i, err)
		}
	}
	if err := probes.register(domain.PeerIdentity{2}, targetProofProbe{purpose: targetProofLayerRecord}); !errors.Is(err, errTargetProofProbesBusy) {
		t.Fatalf("one probe over the cap = %v, want errTargetProofProbesBusy", err)
	}
	// Live record questions cannot starve the receipts capability question
	// of a message being sent.
	if err := probes.register(domain.PeerIdentity{3}, targetProofProbe{purpose: targetProofSignedReceipts}); err != nil {
		t.Fatalf("a receipts question beside full live record questions: %v", err)
	}
	if err := probes.register(domain.PeerIdentity{3}, targetProofProbe{purpose: targetProofSignedReceipts}); !errors.Is(err, errTargetProofProbesBusy) {
		t.Fatalf("a second question under one label = %v, want errTargetProofProbesBusy", err)
	}
}

// TestAskTargetProofWithoutTheDatagramPlane: no plane, no question, and
// the caller learns it at once instead of after the wait.
func TestAskTargetProofWithoutTheDatagramPlane(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, false)
	started := time.Now()
	_, err := svc.askTargetProof(context.Background(), targetProofQuestion{
		purpose: targetProofLayerRecord, target: domain.PeerIdentity{5}, admits: admitsAnyRecord, wait: time.Minute,
	})
	if !errors.Is(err, errTargetProofUnavailable) {
		t.Fatalf("askTargetProof = %v, want errTargetProofUnavailable", err)
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("a question without a plane waited for an answer")
	}
}
