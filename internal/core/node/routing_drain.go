// routing_drain.go hosts event-driven pending queue recovery: when a new
// or reconfirmed route appears (route learned, transit restored, backup
// exposed, TTL expiry with surviving backup), drainPendingForIdentities
// extracts matching send_message / push_message frames from the pending
// queue, attempts delivery via the routing table, and merges failed frames
// back into their original positions under the canonical
// peerMu → deliveryMu → statusMu order. The extract-attempt-return pattern
// and its retry / in-memory-consistency contract are specified in the
// "Event-driven pending queue drain" section of docs/routing.md. (Pending
// state is in-memory only — no disk persistence — so a crash/restart loses it
// and the sender retries end-to-end.)
//
// Companion files: announce-plane wire path in routing_announce.go,
// relay-plane forwarding in routing_relay.go, address↔identity resolution
// in routing_resolver.go, session-lifecycle routing hooks in
// routing_session.go, hop_ack route confirmation in routing_hop_ack.go.
// The per-file scope table is the durable record — see the
// "internal/core/node/" section of the file map in docs/routing.md.
package node

import (
	"context"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// recipientFromPendingFrame extracts the recipient from a queued frame.
// send_message uses flat Frame.Recipient; push_message keeps it in Item.
// Returns "" for frame types that are not identity-addressed.
func recipientFromPendingFrame(frame protocol.Frame) string {
	switch frame.Type {
	case "send_message":
		return frame.Recipient
	case "push_message":
		if frame.Item != nil {
			return frame.Item.Recipient
		}
		return ""
	default:
		return ""
	}
}

// frameDrainEligible reports whether a pending frame may be taken by the
// event-driven drain fast path right now. A frame whose NextDrainAt is in the
// future was stamped by a prior drain attempt that found no usable route; it
// is skipped here so a churn storm cannot re-extract and re-copy an unroutable
// frame on every event. The gate only rate-limits this optimization — the
// per-frame-type backstops still deliver once a route exists: send_message via
// the relay retry loop (retryRelayDeliveries), fire-and-forget push_message via
// the reconnect outbound flush (flushPendingPeerFrames) and the inbound pending
// flush (flushPendingFireAndForget). None of those backstops consult
// NextDrainAt, so gating the fast path never delays delivery beyond them.
func frameDrainEligible(item pendingFrame, now time.Time) bool {
	return !item.NextDrainAt.After(now)
}

// drainPendingForIdentities reserves matching frames while sending outside
// the locks. A send_message may use a newly learned relay route. A gossip
// push_message goes to its original peer. Receipts follow a separate hop
// chain and stay queued. Both drains settle through finishPendingAttempts.
//
// Called from servePeerSession (direct peer connect, inboxCh is actively
// read so Lock contention cannot cause overflow) and handleAnnounceRoutes
// (transit route learned) to minimize delivery latency.
func (s *Service) drainPendingForIdentities(identities map[domain.PeerIdentity]struct{}) {
	defer crashlog.DeferRecover()

	if len(identities) == 0 {
		return
	}

	// Bail out if the service is shutting down. Drain goroutines are
	// fire-and-forget; without this check they could run against a
	// half-torn-down Service (closed connections, cancelled contexts),
	// causing write-deadline timeouts that serialize on s.peerMu and stall
	// other goroutines sharing the same lock.
	select {
	case <-s.done:
		return
	default:
	}

	// Use one instant for both scans of the extraction predicate. Delivery
	// may block, so each handoff checks expiry again on a fresh clock.
	now := time.Now().UTC()

	matches := func(item pendingFrame) bool {
		recipient := recipientFromPendingFrame(item.Frame)
		if recipient == "" || !frameDrainEligible(item, now) {
			return false
		}
		_, ok := identities[domain.PeerIdentityFromWire(recipient)]
		return ok
	}

	// Most route changes match nothing. Keep that scan allocation-free.
	var batches map[domain.PeerAddress][]pendingAttempt
	s.deliveryMu.Lock()
	s.beginPendingQueueObservationLocked()
	for addr := range s.pending {
		if attempts := s.takePendingLocked(addr, matches); len(attempts) != 0 {
			if batches == nil {
				batches = make(map[domain.PeerAddress][]pendingAttempt)
			}
			batches[addr] = attempts
		}
	}
	s.commitPendingQueueObservationLocked()
	s.deliveryMu.Unlock()
	if len(batches) == 0 {
		return
	}
	defer s.finishPendingAttempts(batches, "drain delivery failed", true)

	for addr, attempts := range batches {
		for i := range attempts {
			select {
			case <-s.done:
				return
			default:
			}
			a := &attempts[i]
			item := a.item
			if s.pendingFrameExpired(item.Frame, item.QueuedAt, time.Now().UTC()) {
				a.result = pendingExpired
				continue
			}
			var delivered, attempted bool
			if item.Frame.Type == "push_message" {
				delivered = s.enqueuePeerFrame(addr, item.Frame)
			} else {
				delivered, attempted = s.drainSendMessage(s.runCtx, item.Frame, addr)
			}
			switch {
			case delivered:
				a.result = pendingSent
			case attempted:
				a.failedSend()
			default:
				// No usable route. Gate the next fast-path scan without
				// charging the retry budget or changing outbound state.
				a.item.NextDrainAt = now.Add(drainNoRouteBackoff)
			}
		}
	}
}

// drainSendMessage attempts to deliver a single send_message frame via the
// routing table. Uses sendTableRoutedRelayToAddress directly (not sendTableDirectedRelay)
// to get a definitive success/failure signal.
//
// Returns two booleans:
//   - delivered: true when the frame was durably handed off to a relay session.
//   - attempted: true when a real send was attempted (route existed, address
//     resolved). When attempted is false the caller should NOT increment the
//     retry counter — no network resources were consumed, the route simply
//     does not exist yet and a future routing event may provide one.
//
// On success the caller clears outbound state together with the other
// pending-queue changes for this drain cycle.
//
// ctx is the drain cycle's context (caller passes s.runCtx or a scoped
// drain timeout). Propagated into sendTableRoutedRelayToAddress so that an inbound
// next-hop with a stuck sync-flush wait does not pin the whole drain.
func (s *Service) drainSendMessage(ctx context.Context, frame protocol.Frame, originalPeer domain.PeerAddress) (delivered, attempted bool) {
	createdAt, err := time.Parse(time.RFC3339, strings.TrimSpace(frame.CreatedAt))
	if err != nil {
		// Parse error is a data problem, not a routing problem.
		// Treat as attempted — the frame is malformed and retries won't help.
		return false, true
	}
	envelope := protocol.Envelope{
		ID:         protocol.MessageID(frame.ID),
		Topic:      frame.Topic,
		Sender:     frame.Address,
		Recipient:  frame.Recipient,
		Flag:       protocol.MessageFlag(frame.Flag),
		TTLSeconds: frame.TTLSeconds,
		Payload:    []byte(frame.Body),
		CreatedAt:  createdAt,
	}

	decision := s.router.Route(envelope)
	if decision.RelayNextHop == nil {
		// No route — not a real delivery attempt, don't burn retry budget.
		return false, false
	}

	// Resolve the next-hop address. Use the validated address from the
	// routing decision when available, otherwise re-resolve.
	address := decision.RelayNextHopAddress
	if address == "" {
		address = s.resolveRouteNextHopAddress(*decision.RelayNextHop, decision.RelayNextHopHops)
	}
	if address == "" {
		// Route exists but address unresolvable — transient, don't burn retry budget.
		return false, false
	}

	// sendTableRoutedRelayToAddress returns true only when the frame is durably
	// enqueued in a session or persistent peer queue, with relayForwardState
	// stored. No silent gossip fallback — if this fails, the frame goes
	// back to pending for the normal retry loop.
	if !s.sendTableRoutedRelayToAddress(ctx, address, envelope, time.Now().UTC()).handled() {
		// Real send attempt failed — this is a genuine delivery failure.
		return false, true
	}

	log.Info().
		Str("id", frame.ID).
		Str("recipient", frame.Recipient).
		Str("next_hop", decision.RelayNextHop.String()).
		Str("original_peer", string(originalPeer)).
		Msg("pending_drained_via_new_route")
	return true, true
}
