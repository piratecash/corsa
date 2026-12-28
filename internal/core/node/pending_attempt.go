package node

import (
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// A pendingAttempt reserves a global slot while its frame is outside the
// visible queue. Only the sender changes the result. deliveryMu protects the
// reservation and the optional newer payload queued during that send.
type pendingAttempt struct {
	item        pendingFrame
	result      pendingResult
	replacement *protocol.Frame
}

type pendingResult uint8

const (
	pendingReturn pendingResult = iota // shutdown or no usable route
	pendingSent
	pendingExpired
	pendingFailed
	pendingRetry
)

func (a *pendingAttempt) failedSend() {
	a.item.Retries++
	a.result = pendingRetry
	if a.item.Retries >= maxPendingFrameRetries {
		a.result = pendingFailed
	}
}

// takePendingLocked transfers keys from visible slots to reservations in
// one deliveryMu transaction. Number slots lazily on the first extraction:
// later appends have order zero until the next extraction and always follow
// numbered slots. Two overlapping drains can then finish in either order.
func (s *Service) takePendingLocked(addr domain.PeerAddress, match func(pendingFrame) bool) []pendingAttempt {
	frames := s.pending[addr]
	count := len(frames)
	if match != nil {
		count = 0
		for i := range frames {
			if match(frames[i]) {
				count++
			}
		}
	}
	if count == 0 {
		return nil
	}
	if s.pendingReserved == nil {
		s.pendingReserved = make(map[pendingKey]*pendingAttempt)
	}
	attempts := make([]pendingAttempt, count)
	kept := frames[:0]
	n := 0
	for _, frame := range frames {
		if frame.order == 0 {
			s.pendingOrder++
			frame.order = s.pendingOrder
		}
		if match != nil && !match(frame) {
			kept = append(kept, frame)
			continue
		}
		key := pendingFrameKey(addr, frame.Frame)
		delete(s.pendingKeys, key)
		attempts[n].item = frame
		s.pendingReserved[key] = &attempts[n]
		n++
	}
	clear(frames[len(kept):])
	if len(kept) == 0 {
		delete(s.pending, addr)
	} else {
		s.pending[addr] = kept
	}
	s.stagePendingQueueObservationLocked(-int64(count))
	return attempts
}

// settlePendingLocked consumes only this batch's reservations. A withdrawal
// or address removal may have revoked one and even admitted a new attempt
// with the same key. Never resurrect it or overwrite the new outbound state.
func (s *Service) settlePendingLocked(addr domain.PeerAddress, attempts []pendingAttempt, retryReason string) {
	now := time.Now().UTC()
	current := s.pending[addr]
	var merged []pendingFrame
	returned := 0
	for i := range attempts {
		a := &attempts[i]
		item := a.item
		frame := item.Frame
		key := pendingFrameKey(addr, frame)
		if s.pendingReserved[key] != a {
			continue
		}
		delete(s.pendingReserved, key)
		if a.replacement != nil {
			// A coalesced update owns the existing slot and position. Its
			// payload did not participate in this delivery attempt.
			item.Frame = *a.replacement
		} else {
			switch a.result {
			case pendingSent:
				if frame.Type == "send_message" {
					s.clearOutboundQueuedLocked(s.ownMessageIdentity(protocol.MessageID(frame.ID), frame.Recipient))
				}
				continue
			case pendingExpired:
				s.markOutboundTerminalLocked(frame, "expired", "message delivery expired")
				continue
			case pendingFailed:
				s.markOutboundTerminalLocked(frame, "failed", "max retries exceeded")
				continue
			case pendingReturn, pendingRetry:
				// Charge the retry only if it can still be queued.
			}
		}
		// A later send in the batch can outlast an earlier frame's lifetime.
		if s.pendingFrameExpired(item.Frame, item.QueuedAt, now) {
			s.markOutboundTerminalLocked(item.Frame, "expired", "message delivery expired")
			continue
		}
		if a.replacement != nil {
			s.noteOutboundQueuedLocked(item.Frame, "")
		} else if a.result == pendingRetry {
			s.markOutboundRetryingLocked(frame, item.QueuedAt, item.Retries, retryReason)
		}
		// Moving a full key back consumes its existing global slot. Both
		// slices are ordered, even if a concurrent drain removed survivors.
		s.pendingKeys[key] = struct{}{}
		if merged == nil {
			merged = make([]pendingFrame, 0, len(current)+len(attempts)-i)
		}
		for len(current) > 0 && current[0].order != 0 && current[0].order < item.order {
			merged = append(merged, current[0])
			current = current[1:]
		}
		merged = append(merged, item)
		returned++
	}
	if returned != 0 {
		s.pending[addr] = append(merged, current...)
		s.stagePendingQueueObservationLocked(int64(returned))
		s.capPendingRingLocked(addr, s.pendingRingSize())
	}
}

// finishPendingAttempts commits all results and the final counts together.
// This also returns any unprocessed tail if shutdown interrupted a drain.
func (s *Service) finishPendingAttempts(batches map[domain.PeerAddress][]pendingAttempt, retryReason string, drain bool) {
	s.peerMu.Lock()
	s.deliveryMu.Lock()
	s.beginPendingQueueObservationLocked()
	deltas := make([]ebus.PeerPendingDelta, 0, len(batches))
	for addr, attempts := range batches {
		s.settlePendingLocked(addr, attempts, retryReason)
		deltas = append(deltas, ebus.PeerPendingDelta{Address: addr, Count: len(s.pending[addr])})
	}
	s.statusMu.Lock()
	s.refreshAggregatePendingLocked()
	snap := s.aggregateStatus
	s.statusMu.Unlock()
	drainDone := s.drainDone
	s.commitPendingQueueObservationLocked()
	s.deliveryMu.Unlock()
	s.peerMu.Unlock()
	for _, d := range deltas {
		s.emitPeerPendingChanged(d.Address, d.Count)
	}
	s.eventBus.Publish(ebus.TopicAggregateStatusChanged, snap)
	if drain && drainDone != nil {
		drainDone()
	}
}

func (s *Service) discardPendingAttemptsLocked(matches func(protocol.Frame) bool) {
	for key, attempt := range s.pendingReserved {
		if matches(attempt.item.Frame) {
			delete(s.pendingReserved, key)
		}
	}
}

func (s *Service) discardAddressAttemptsLocked(addr domain.PeerAddress) {
	for key, attempt := range s.pendingReserved {
		if key.Address == addr {
			delete(s.pendingReserved, key)
			s.releaseEvictedPendingLocked(addr, attempt.item.Frame, 0)
		}
	}
}

// sweepExpiredPending reclaims slots even when no session or new route ever
// appears. Extracted attempts check their own lifetime before send and on
// return. The observer counts only the visible slots actually removed here.
func (s *Service) sweepExpiredPending(now time.Time) {
	s.peerMu.RLock()
	s.deliveryMu.Lock()
	var deltas []ebus.PeerPendingDelta
	for addr, frames := range s.pending {
		n := 0
		for i := range frames {
			item := &frames[i]
			if !s.pendingFrameExpired(item.Frame, item.QueuedAt, now) {
				if i != n {
					frames[n] = *item
				}
				n++
				continue
			}
			if i == n && len(deltas) == 0 {
				s.beginPendingQueueObservationLocked()
			}
			delete(s.pendingKeys, pendingFrameKey(addr, item.Frame))
			s.markOutboundTerminalLocked(item.Frame, "expired", "message delivery expired")
		}
		if n == len(frames) {
			continue
		}
		clear(frames[n:])
		if n == 0 {
			delete(s.pending, addr)
		} else {
			s.pending[addr] = frames[:n]
		}
		s.stagePendingQueueObservationLocked(int64(n - len(frames)))
		deltas = append(deltas, ebus.PeerPendingDelta{Address: addr, Count: n})
	}
	if len(deltas) == 0 {
		s.deliveryMu.Unlock()
		s.peerMu.RUnlock()
		return
	}
	s.statusMu.Lock()
	s.refreshAggregatePendingLocked()
	snap := s.aggregateStatus
	s.statusMu.Unlock()
	s.commitPendingQueueObservationLocked()
	s.deliveryMu.Unlock()
	s.peerMu.RUnlock()
	for _, delta := range deltas {
		s.emitPeerPendingChanged(delta.Address, delta.Count)
	}
	s.eventBus.Publish(ebus.TopicAggregateStatusChanged, snap)
}
