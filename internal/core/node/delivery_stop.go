package node

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/logid"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// ---------------------------------------------------------------------------
// Stopping delivery at a terminal status.
//
// When the service settles one of this node's own DMs as undeliverable (the
// recipient rejected the layer, no signed receipt ever came), the message
// stays in the conversation and only its delivery ends. This file is the
// node's half of that: every place that could still put the envelope on the
// wire is emptied, as a withdrawal does, and nothing else happens.
//
// What it deliberately does NOT do, and why it is not CancelOutgoingDelivery:
//
//   - it asks the peer for nothing (no message_delete): the message was
//     not deleted, the user still sees it;
//   - it neither makes nor drops a never-emitted claim: the row keeps
//     whatever it durably claims about ever having gone out, and the claim
//     set mirrors the row (markedNeverEmitted);
//   - it takes no freeze and releases none: no deletion is classifying it.
// ---------------------------------------------------------------------------

// ErrInvalidStopDelivery is returned for a stop the node cannot perform: not
// a direct message, not this node's own, without an id, a recipient or a
// reason.
var ErrInvalidStopDelivery = errors.New("stop outgoing delivery: invalid request")

// StopOutgoingDeliveryResult reports what the stop found. Like a
// withdrawal's result it is informational: a message whose delivery already
// ended stops to an empty result, and that is a success.
type StopOutgoingDeliveryResult struct {
	// BacklogRemoved: the envelope was in the store-and-forward backlog.
	BacklogRemoved bool
	// RetryStopped: the sender-owned end-to-end retry was still scheduled.
	RetryStopped bool
	// OutboundCleared: the per-message delivery status entry was dropped.
	OutboundCleared bool
	// PendingFrames is how many queued per-peer frames carried the message.
	PendingFrames int
}

// Stopped reports whether the stop removed anything.
func (r StopOutgoingDeliveryResult) Stopped() bool {
	return r.BacklogRemoved || r.RetryStopped || r.OutboundCleared || r.PendingFrames > 0
}

// StopOutgoingDelivery ends the delivery of one of this node's own DMs at a
// terminal status: the backlog envelope, the sender-owned retry, the
// outbound status entry and every queued frame of it are dropped, and a
// backlog push built a moment ago is kept from handing it over. Calling it
// again is harmless and finds nothing.
//
// Same limit as a withdrawal: a dispatch already in flight is on the wire.
// (The node-level relay retry never holds an own message, so there is
// nothing of it to stop; an entry under the same unsigned id is a transit
// DM's and stays.)
//
// Locking: peerMu(R) → deliveryMu → gossipMu → statusMu, canonical order
// (docs/locking.md), one section so no retry tick sees the envelope gone
// while its retry entry is still scheduled. Events and the log line follow
// the release of every mutex.
func (s *Service) StopOutgoingDelivery(ctx context.Context, ref domain.MessageRef, reason domain.UndeliverableReason) (StopOutgoingDeliveryResult, error) {
	if err := ctx.Err(); err != nil {
		return StopOutgoingDeliveryResult{}, err
	}
	if err := s.validateStopDelivery(ref, reason); err != nil {
		return StopOutgoingDeliveryResult{}, err
	}
	messageID := protocol.MessageID(ref.ID)
	message := s.ownMessageIdentity(messageID, ref.Recipient)

	s.peerMu.RLock()
	s.deliveryMu.Lock()
	s.beginPendingQueueObservationLocked()
	s.gossipMu.Lock()

	result := s.stopOwnDeliveryLocked(message, time.Now().UTC())
	affected := s.clearPendingMessageLocked(message)
	aggregate := s.aggregateAfterPendingClearLocked(affected)

	s.gossipMu.Unlock()
	s.commitPendingQueueObservationLocked()
	s.deliveryMu.Unlock()
	s.peerMu.RUnlock()

	s.publishPendingCleared(affected, aggregate)
	log.Info().
		Str("message_id", logid.Of(ref.ID)).
		Str("recipient", logid.Of(ref.Recipient)).
		Str("reason", reason.String()).
		Bool("backlog_removed", result.BacklogRemoved).
		Bool("retry_stopped", result.RetryStopped).
		Bool("outbound_cleared", result.OutboundCleared).
		Int("pending_frames", result.PendingFrames).
		Msg("stop_outgoing_delivery")
	return result, nil
}

// validateStopDelivery refuses a stop this node must not perform. The
// authorship check is what keeps a stop from emptying the delivery of a
// transit envelope that happens to share the unsigned id.
func (s *Service) validateStopDelivery(ref domain.MessageRef, reason domain.UndeliverableReason) error {
	refusals := []struct {
		refused bool
		why     string
	}{
		{ref.Topic != "dm", "not a direct message"},
		{strings.TrimSpace(ref.ID) == "", "message id is required"},
		{strings.TrimSpace(ref.Recipient) == "", "recipient is required"},
		{ref.Sender != s.identity.Address, "message was not originated by this node"},
		{!reason.Valid(), "terminal reason is required"},
	}
	for _, refusal := range refusals {
		if refusal.refused {
			return fmt.Errorf("%w: %s", ErrInvalidStopDelivery, refusal.why)
		}
	}
	return nil
}

// stopOwnDeliveryLocked drops the backlog envelope, the sender-owned retry
// and the outbound entry of message, counts its queued frames (the caller
// clears them), and shadows it against a backlog push already built.
// Caller MUST hold s.deliveryMu.Lock and s.gossipMu.Lock, in that order.
func (s *Service) stopOwnDeliveryLocked(message messageIdentity, now time.Time) StopOutgoingDeliveryResult {
	var result StopOutgoingDeliveryResult
	result.BacklogRemoved = s.dropBacklogEnvelopeLocked(message.MessageID, message.Recipient)
	if entry, awaiting := s.awaitingDelivered[message]; awaiting && entry.Envelope.Recipient == message.Recipient {
		delete(s.awaitingDelivered, message)
		result.RetryStopped = true
		// The stopped message may have held the recipient's queue slot;
		// the rest of the conversation must not wait out its backoff.
		s.promoteQueueHeadLocked(message.Recipient, now)
	}
	if _, tracked := s.outbound[message]; tracked {
		delete(s.outbound, message)
		result.OutboundCleared = true
	}
	s.noteDeliveryCancelledLocked(message, now)
	result.PendingFrames = s.countPendingFramesLocked(message)
	return result
}
