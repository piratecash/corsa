package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// One fresh ticket per operation: key request, DM with receipt,
// contact operation or a
// bounded exchange of signed file commands.
type d4Message struct {
	Secret  [32]byte                `json:"secret"`
	Ticket  protocol.FindNodeAnswer `json:"ticket"`
	Message protocol.Frame          `json:"message"`
	// Older v33 endpoints ignore this hint and send the ACK separately.
	ReplySeen bool `json:"reply_seen,omitempty"`
}

func (s *Service) d4Eligible(e protocol.Envelope) bool {
	return s.dhtPrimary() && e.Topic == "dm" && e.Sender == s.identity.Address &&
		e.Recipient != s.identity.Address && !domain.PeerIdentityFromWire(e.Recipient).IsZero() && !directmsg.HasV2EnvelopePrefix(e.Payload)
}

// Check the actual escaped frame outside the outbox lock, before spending
// a lookup. Reserve space for the largest ticket and a 32-byte JSON array
// (three digits and a separator per byte), including the final newline.
func d4FrameFits(frame protocol.Frame) bool {
	const header = len(`{"secret":[],"ticket":,"message":}`) + 4*32 + protocol.MaxFindNodeFrameBytes
	encoded, err := json.Marshal(frame)
	return err == nil && len(encoded)+header < protocol.MaxFrameLine
}

// Check under d.mu before spending a shared lookup on an unusable ticket.
// The authoritative check after the lookup remains in d4Reserve.
func (d *d4Delivery) originAvailable(now time.Time) bool {
	busy := 0
	for _, path := range d.paths {
		if path.up == nil && path.down != nil && path.expires.After(now) {
			busy++
		}
	}
	return busy < d4PerUpstreamLimit
}

// Only lookup failures before a session opens qualify. The shared
// FIND_NODE budget can be spent on identity, keys and a receipt before
// the first reply. A usable mesh route needs no further lookup start.
func d4LookupAllowsMesh(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errD2Busy)
}

// Check only the oldest blocked row once per retry pass. This does no
// I/O and spends no starts. The actual lookup still enforces both limits.
func (s *Service) d4ReadyForRetry(recipient string) bool {
	if !s.dhtPrimary() || s.runCtx == nil {
		return false
	}
	d := s.localD2
	d.delivery.mu.Lock()
	idle := d.delivery.sending == (messageIdentity{}) && d.delivery.originAvailable(time.Now())
	d.delivery.mu.Unlock()
	d.mu.Lock()
	budget := d.hasBudget(time.Now(), nil)
	d.mu.Unlock()
	var zero domain.PeerIdentity
	return idle && (budget || s.recipientHasPath(recipient)) &&
		!s.d2Select(zero, domain.PeerIdentityFromWire(recipient), zero, true).id.IsZero()
}

// One local DM lookup at a time. A second dispatch for the same row
// joins the pending attempt. Other rows wait for the next available slot.
func (s *Service) startD4(due dueDispatch) bool {
	if s.runCtx == nil {
		return false
	}
	e := due.env
	d := &s.localD2.delivery
	id := messageIdentityOf(e)
	d.mu.Lock()
	if d.sending != (messageIdentity{}) {
		same := d.sending == id
		d.mu.Unlock()
		return same
	}
	if !d.originAvailable(time.Now()) {
		d.mu.Unlock()
		return false
	}
	d.sending = id
	d.mu.Unlock()
	release := func() { d.mu.Lock(); d.sending = messageIdentity{}; d.mu.Unlock() }
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer release()
		stage := "size"
		// Keep the durable never-emitted claim until a transport is ready.
		// Only the outbox may retry an attempt that reached the writer.
		park := true
		current := func() bool {
			s.deliveryMu.RLock()
			defer s.deliveryMu.RUnlock()
			pending := s.awaitingDelivered[id]
			return pending != nil && pending.ClaimedAt.Equal(due.claimedAt) && !s.deliveryFrozenLocked(id)
		}
		defer func() {
			log.Debug().Str("stage", stage).Msg("dht_dm_primary")
			if park && s.runCtx.Err() == nil && current() {
				s.holdDeliveryRetry(due, s.deliveryNow(), holdUnreachable, emissionClaimRollback{})
			}
		}()
		if !current() {
			park = false
			return
		}
		message := ownDMFrame(e)
		if !d4FrameFits(message) {
			return
		}
		if s.tryDMDatagram(s.runCtx, due) {
			stage = "datagram"
			park = false
			return
		}
		stage = "lookup"
		result, first, secret, err := s.lookupD2(s.runCtx, domain.PeerIdentityFromWire(e.Recipient), true, 2, func() bool {
			return s.recipientHasPath(e.Recipient)
		})
		if err != nil {
			// A v33 relay can have a mesh route but no closer XOR hop.
			if d4LookupAllowsMesh(err) && s.runCtx.Err() == nil && current() && s.recipientHasPath(e.Recipient) {
				park = false
				stage = "mesh"
				s.dht.fallbacks.Add(1)
				s.emitMeshDueDelivery(due, s.deliveryNow())
				return
			}
			due.waitingD4 = errors.Is(err, errD2NoNeighbor) || errors.Is(err, errD2Busy)
			return
		}
		stage = "session"
		p := &d4Path{request: result.Request, down: first.core}
		if !s.d4Reserve(p) {
			due.waitingD4 = true
			return
		}
		s.d4Session(s.runCtx, p, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
			stage = "admission"
			packet, err := json.Marshal(d4Message{Secret: secret, Ticket: result.Answer, Message: message})
			if err != nil || len(packet) >= protocol.MaxFrameLine || peer.Identity.String() != e.Recipient {
				return
			}
			// Lookup and TLS may outlive a cancellation or a receipt.
			// Claim only here, immediately before sending the DM.
			if !current() || ctx.Err() != nil {
				return
			}
			park = false
			dispatched := s.deliveryNow()
			if cleared, _, _ := s.claimEnvelopeForDispatch(e, due.claimedAt, dispatched); !cleared {
				return
			}
			stage = "write"
			if _, err = conn.Write(append(packet, '\n')); err != nil {
				return
			}
			s.confirmEnvelopeVia(e, dispatched, dmViaDHT)
			stage = "receipt"
			raw, err := bufio.NewReaderSize(conn, 4096).ReadSlice('\n')
			var frame protocol.ReceiptFrame
			if err != nil || json.Unmarshal(raw, &frame) != nil {
				return
			}
			receipt, err := receiptFromReceiptFrame(frame)
			if err != nil || receipt.Status != protocol.ReceiptStatusDelivered || receipt.MessageID != e.ID ||
				receipt.Sender != e.Recipient || receipt.Recipient != e.Sender || receipt.Signature == "" {
				return
			}
			if s.storePeerDeliveryReceipt(ctx, receipt, nil).stored {
				stage = "delivered"
			}
		})
	}) {
		release()
		return false
	}
	return true
}

func (s *Service) d4Accept(p *d4Path) {
	s.d4Session(s.runCtx, p, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
		raw, err := bufio.NewReaderSize(conn, protocol.MaxFrameLine).ReadSlice('\n')
		var packet d4Message
		if err != nil || json.Unmarshal(raw, &packet) != nil || d4Challenge(packet.Secret) != p.request.Challenge {
			return
		}
		// Only the ID is rewritten at each hop. The signed target and
		// challenge must be those of this exact, single-use incoming lookup.
		packet.Ticket.ID = p.request.ID
		if packet.Ticket.Mainnet != p.request.Mainnet || protocol.VerifyFindNodeAnswer(packet.Ticket, p.request, networkName) != nil {
			return
		}
		frame := packet.Message
		if frame.Type == d4FileOpen {
			s.d4FileSession(conn, peer.Identity, false, nil)
			return
		}
		if frame.Type == d4GetKeys {
			s.d4AnswerKeys(conn)
			return
		}
		if frame.Type == d4Presence {
			s.answerD4Presence(conn, peer.Identity, frame)
			return
		}
		if frame.Type == d4Reactions {
			s.acceptD4Reaction(ctx, conn, p, peer, frame.Body)
			return
		}
		control := frame.Type == "send_control_message" && frame.Topic == protocol.TopicControlDM
		if (!control && (frame.Type != "send_message" || frame.Topic != "dm")) || frame.Address != peer.Identity.String() || frame.Recipient != s.identity.Address ||
			directmsg.HasV2EnvelopePrefix([]byte(frame.Body)) {
			return
		}
		msg, err := incomingMessageFromFrame(frame)
		if err != nil {
			return
		}
		msg.SenderPubKey, msg.SenderBoxKey, msg.SenderBoxSig = peer.Intro.PubKey, peer.Intro.BoxKey, peer.Intro.BoxSig
		msg.ViaIdentity = peer.Identity
		if control {
			if packet.ReplySeen {
				reply := make(chan protocol.DeliveryReceipt, 1)
				msg.d4Receipt = reply
				if ok, _, code := s.storeIncomingMessage(ctx, msg, true); !ok || code != "" {
					return
				}
				select {
				case ack := <-reply:
					_ = json.NewEncoder(conn).Encode(receiptFrame(ack))
				case <-ctx.Done():
				}
				return
			}
			// An opted-out node silently drops ordinary controls with the
			// same result as a duplicate. Only acknowledge accepted receipts
			// there. Enabled inboxes can acknowledge readable duplicates.
			if ok, _, code := s.storeIncomingMessage(ctx, msg, true); code == "" && (ok || !s.dropsInboundDM(msg)) {
				_ = json.NewEncoder(conn).Encode(true)
			}
			return
		}
		reply := make(chan protocol.DeliveryReceipt, 1)
		msg.d4Receipt = reply
		if _, _, code := s.storeIncomingMessage(ctx, msg, true); code != "" {
			return
		}
		select {
		case <-ctx.Done():
		case receipt := <-reply:
			_ = json.NewEncoder(conn).Encode(receiptFrame(receipt))
		}
	})
}

// Called only by the normal delivery/duplicate branches, never merely
// because storeIncomingMessage returned without an error.
func (s *Service) d4Reply(ctx context.Context, msg incomingMessage) {
	receipt := deliveredReceiptFor(s.identity.Address, msg)
	receipt.NegotiatedSignature = true
	if signed, ok := s.prepareOwnDeliveryReceipt(ctx, receipt, true); ok {
		// If we already queued this delivered receipt as a datagram, the
		// author's D4 retry is evidence that the first reply went missing.
		s.noteReceiptRetry(signed)
		msg.d4Receipt <- signed
	}
}

// Do not consume a shared FIND_NODE start for a contact operation while
// all local circuits are busy. The final reservation is still authoritative.
func (s *Service) d4CanOpen() bool {
	if !s.dhtPrimary() || s.runCtx == nil {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.originAvailable(time.Now())
}

func (s *Service) d4Contact(parent context.Context, target domain.PeerIdentity, frame protocol.Frame) (bool, []byte) {
	if !s.d4CanOpen() {
		return false, nil
	}
	wrote, reply, _ := s.d4Exchange(parent, target, frame, false, nil)
	return wrote, reply
}

// The caller owns any alternative transport. A nil readiness check
// gives D4 its entire lookup deadline.
func (s *Service) d4Exchange(parent context.Context, target domain.PeerIdentity, frame protocol.Frame, replySeen bool, meshReady func() bool) (wrote bool, reply []byte, lookupErr error) {
	if !s.dhtPrimary() || s.runCtx == nil || target.IsZero() || s.isSelfIdentity(target) || !d4FrameFits(frame) {
		return
	}
	timeout := d4Lifetime
	if frame.Type == d4Reactions {
		// Deleting a message waits for pending reaction sends to finish.
		// Bound that wait even if the remote endpoint never acknowledges.
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	stop := context.AfterFunc(s.runCtx, cancel)
	defer stop()
	capability := d4Contacts
	attempts := 2
	switch frame.Type {
	case d4Presence:
		attempts = 1
	case d4Reactions:
		capability = d4Reactions
	case "send_control_message":
	default:
		return
	}
	result, first, secret, err := s.lookupD2(ctx, target, true, attempts, meshReady)
	if err != nil {
		return false, nil, err
	}
	path := &d4Path{request: result.Request, down: first.core}
	if !s.d4Reserve(path) {
		return
	}
	s.d4Session(ctx, path, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
		if ctx.Err() != nil || peer.Identity != target || !slices.Contains(peer.Intro.Capabilities, capability) {
			return
		}
		if frame.Type == d4Presence && !s.contactForPresence(target) {
			return
		}
		packet, err := json.Marshal(d4Message{Secret: secret, Ticket: result.Answer, Message: frame, ReplySeen: replySeen})
		if err != nil || len(packet) >= protocol.MaxFrameLine {
			return
		}
		wrote = true
		if _, err = conn.Write(append(packet, '\n')); err != nil {
			return
		}
		raw, err := bufio.NewReaderSize(conn, protocol.MaxFrameLine).ReadSlice('\n')
		if err == nil && ctx.Err() == nil {
			reply = raw
		}
	})
	return
}
