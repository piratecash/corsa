package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// target_proof_probe.go is the registry of live questions this node asks a
// target directly: one get_identity whose answer counts only with the
// target's own proof over this very attempt (docs/protocol/identity-lookup.md,
// target_proof). A record any holder could have relayed says nothing about
// the target right now; a proof over a fresh label and the exact request
// bytes does. Two questions use it today: whether the recipient of a message
// signs its receipts, and what the contact's own node says its record is.
//
// Each question has its label, registered before the frame is queued — the
// answer may overtake the send's return. The post_identity authorizer checks
// an answer against the question of its label before the answer may claim a
// reverse slot, and only checks; the handler then hands the answer to the
// waiting caller and closes the question.
//
// Locking: mu is a leaf. Nothing but map operations runs under it; no
// domain mutex of Service is held around it or taken under it, and the
// question leaves through the pipeline after it is registered.

// targetProofPurpose is what a live question asks.
type targetProofPurpose uint8

const (
	// targetProofSignedReceipts — does the recipient sign its direct
	// receipts, under the box key the message will use.
	targetProofSignedReceipts targetProofPurpose = iota + 1
	// targetProofLayerRecord — what is the contact's record, from the
	// contact's own node.
	targetProofLayerRecord
)

// maxTargetProofProbes bounds the questions in flight, per purpose, so a
// burst of record questions can never refuse the receipts question of a
// message being sent.
var maxTargetProofProbes = map[targetProofPurpose]int{
	targetProofSignedReceipts: 16,
	targetProofLayerRecord:    16,
}

var (
	// errTargetProofUnavailable: no datagram plane, or the node is
	// stopping; no question was sent.
	errTargetProofUnavailable = errors.New("target proof: no datagram plane to ask through")
	// errTargetProofProbesBusy: the questions of the purpose are at their
	// cap, or the label is taken; no question was sent.
	errTargetProofProbesBusy = errors.New("target proof: too many questions in flight")
	// errTargetProofNotSent: the pipeline did not queue the question (no
	// route, quota).
	errTargetProofNotSent = errors.New("target proof: the question was not queued")
	// errTargetProofUnanswered: no proved answer within the wait.
	errTargetProofUnanswered = errors.New("target proof: no proved answer in time")
)

// relayReceiptProbes is the name under which the datagram layer holds the
// registry: the receipts question was its first user. The registry serves
// every live question.
type relayReceiptProbes = targetProofProbes

// targetProofProbe is one question in flight.
type targetProofProbe struct {
	network domain.NetworkID
	purpose targetProofPurpose
	target  domain.PeerIdentity
	// hash is SHA-256 of the exact request bytes: the proof binds the
	// answer to this question and no other.
	hash [sha256.Size]byte
	// admits is the purpose's own condition on the verified record.
	admits func(protocol.IdentityRecordBody) bool
	// answer receives the payload of the proved answer, once.
	answer chan []byte
}

// verifies reports whether payload answers the question asked under label:
// a record of the target, admitted by the purpose, with the target's proof
// over the label, the question and the record. It reads nothing but its
// arguments, which is what lets the authorizer call it.
func (p targetProofProbe) verifies(network domain.NetworkID, label domain.PeerIdentity, payload []byte) bool {
	answer, err := protocol.ParsePostIdentityPayload(payload)
	if err != nil || len(answer.TargetProof) == 0 {
		return false
	}
	body, err := protocol.VerifyIdentityRecord(answer.Record, network, p.target)
	return err == nil && p.admits != nil && p.admits(body) &&
		protocol.VerifyTargetProof(answer.TargetProof, body, network, label, p.hash, answer.Record) == nil
}

// admitsAnyRecord is the condition of a question about the record itself:
// any verified record of the target answers it.
func admitsAnyRecord(protocol.IdentityRecordBody) bool { return true }

// targetProofProbes is the registry, keyed by attempt label.
type targetProofProbes struct {
	mu      sync.Mutex
	pending map[domain.PeerIdentity]targetProofProbe
}

// register opens the question of label, within the cap of its purpose.
func (p *targetProofProbes) register(label domain.PeerIdentity, probe targetProofProbe) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, taken := p.pending[label]; taken || p.countLocked(probe.purpose) >= maxTargetProofProbes[probe.purpose] {
		return errTargetProofProbesBusy
	}
	if p.pending == nil {
		p.pending = make(map[domain.PeerIdentity]targetProofProbe)
	}
	p.pending[label] = probe
	return nil
}

// countLocked counts the open questions of purpose. Caller holds p.mu. The
// registry is bounded by the caps, so the walk is too.
func (p *targetProofProbes) countLocked(purpose targetProofPurpose) int {
	count := 0
	for _, probe := range p.pending {
		if probe.purpose == purpose {
			count++
		}
	}
	return count
}

// find returns the open question of label.
func (p *targetProofProbes) find(label domain.PeerIdentity) (targetProofProbe, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	probe, ok := p.pending[label]
	return probe, ok
}

// forget closes the question of label without an answer.
func (p *targetProofProbes) forget(label domain.PeerIdentity) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.pending, label)
}

// complete closes the question of label and hands a copy of payload to its
// caller. It reports whether label named an open question. The answer has
// passed the authorizer's check of the same bytes; the channel holds one
// answer, and a question is completed at most once, so the send never
// blocks.
func (p *targetProofProbes) complete(label domain.PeerIdentity, payload []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	probe, ok := p.pending[label]
	if !ok {
		return false
	}
	delete(p.pending, label)
	probe.answer <- bytes.Clone(payload)
	return true
}

// targetProofQuestion is what askTargetProof asks.
type targetProofQuestion struct {
	purpose  targetProofPurpose
	target   domain.PeerIdentity
	required []string
	admits   func(protocol.IdentityRecordBody) bool
	// wait bounds the wait for the answer.
	wait time.Duration
}

// targetProofAnswer is a proved answer and the moment it reached the
// caller, by the plane's clock.
type targetProofAnswer struct {
	payload    []byte
	answeredAt time.Time
}

// askTargetProof asks the target once over the current datagram route and
// returns its proved answer. It fails at once without a plane or a free
// slot, and after question.wait without an answer.
func (s *Service) askTargetProof(ctx context.Context, question targetProofQuestion) (targetProofAnswer, error) {
	layer := s.datagramLayer()
	if layer == nil || layer.pipeline == nil || s.runCtx.Err() != nil {
		return targetProofAnswer{}, errTargetProofUnavailable
	}
	if err := ctx.Err(); err != nil {
		return targetProofAnswer{}, err
	}
	requestCtx, cancel := context.WithTimeout(ctx, question.wait)
	defer cancel()
	var label domain.PeerIdentity
	if _, err := rand.Read(label[:]); err != nil {
		return targetProofAnswer{}, fmt.Errorf("%w: draw a label: %w", errTargetProofNotSent, err)
	}
	if label.IsZero() {
		return targetProofAnswer{}, errTargetProofNotSent
	}
	payload, err := protocol.BuildGetIdentityPayload(protocol.GetIdentityPayload{
		V: domain.IdentityLookupSchemaVersion, TargetProof: true, Required: question.required,
	})
	if err != nil {
		return targetProofAnswer{}, fmt.Errorf("target proof: build the question: %w", err)
	}
	network := s.endpointNetwork(question.target)
	probe := targetProofProbe{network: network,
		purpose: question.purpose,
		target:  question.target,
		hash:    sha256.Sum256(payload),
		admits:  question.admits,
		answer:  make(chan []byte, 1),
	}
	probes := &layer.relayReceiptProbes
	// Registered before the frame is queued: the answer can overtake the
	// send's return.
	if err := probes.register(label, probe); err != nil {
		return targetProofAnswer{}, err
	}
	defer probes.forget(label)

	frame := protocol.DatagramFrame{
		Version: network.DatagramVersion(), Mode: domain.DatagramModeRequest, Class: domain.DatagramClassControl,
		Src: label, Dst: question.target, TTL: domain.DatagramDefaultMaxHops, RoutePolicy: domain.RoutePolicyBest,
		DType: domain.DTypeGetIdentity, Payload: payload,
	}
	outcome := layer.pipeline.SendLocal(requestCtx, datagram.LocalSenderIdentityResolver, datagram.LocalSendOpts{
		Frame: frame, FirstHop: s.preferredFirstHops(), CancelRequestOnContextDone: true,
	})
	if outcome.Kind() != datagram.SendQueued {
		return targetProofAnswer{}, errTargetProofNotSent
	}
	select {
	case payload := <-probe.answer:
		if requestCtx.Err() != nil || s.runCtx.Err() != nil {
			return targetProofAnswer{}, errTargetProofUnanswered
		}
		return targetProofAnswer{payload: payload, answeredAt: layer.clock()}, nil
	case <-requestCtx.Done():
		if err := ctx.Err(); err != nil {
			return targetProofAnswer{}, err
		}
		return targetProofAnswer{}, errTargetProofUnanswered
	case <-s.runCtx.Done():
		return targetProofAnswer{}, errTargetProofUnavailable
	}
}

// postIdentityAuthorizer checks an answer to one of this node's live
// questions before it can claim a reverse slot. An answer under any other
// label passes through to its ordinary consumers, which keep their own
// admission.
type postIdentityAuthorizer struct{ svc *Service }

func (a *postIdentityAuthorizer) Authorize(_ context.Context, delivery datagram.DeliveryContext, payload []byte) datagram.AuthorizationDecision {
	layer := a.svc.datagramLayer()
	label, ok := delivery.Header().Label()
	if !ok || layer == nil {
		return datagram.Accept()
	}
	probe, ours := layer.relayReceiptProbes.find(label.Raw())
	network := probe.network
	if network == "" {
		network = layer.network
	}
	if ours && !probe.verifies(network, label.Raw(), payload) {
		return datagram.Reject(errors.New("identity lookup: target proof of a live question invalid"))
	}
	return datagram.Accept()
}
