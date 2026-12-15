package node

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// One fresh ticket per operation: key request, DM with receipt or a
// bounded exchange of signed file commands.
type d4Message struct {
	Secret  [32]byte                `json:"secret"`
	Ticket  protocol.FindNodeAnswer `json:"ticket"`
	Message protocol.Frame          `json:"message"`
}

func (s *Service) d4Eligible(e protocol.Envelope) bool {
	return s.localD2 != nil && s.localD2.xorRelay && len(e.Payload) < protocol.MaxFrameLine && e.Topic == "dm" && e.Sender == s.identity.Address &&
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

// Even a route with a live next hop may refuse the frame at dispatch.
// Continue that dispatch only when no other live writer has taken it.
func (s *Service) d4AfterRefusal(e protocol.Envelope, dispatched time.Time, relay relaySendOutcome, gossip int) {
	if !s.d4Eligible(e) || gossip != 0 || (relay != relaySendRefused && relay != relaySendQueuedLocally) {
		return
	}
	s.deliveryMu.RLock()
	entry := s.awaitingDelivered[messageIdentityOf(e)]
	var claimed time.Time
	ok := entry != nil && entry.LastEmittedAt.Before(dispatched)
	if ok {
		claimed = entry.ClaimedAt
	}
	s.deliveryMu.RUnlock()
	if ok {
		s.startD4(e, claimed, dispatched)
	}
}

func (s *Service) startD4(e protocol.Envelope, claimed, dispatched time.Time) {
	if !s.d4Eligible(e) {
		return
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	if d.sending {
		d.mu.Unlock()
		return
	}
	d.sending = true
	d.mu.Unlock()
	release := func() { d.mu.Lock(); d.sending = false; d.mu.Unlock() }
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer release()
		stage := "size"
		defer func() { log.Debug().Str("stage", stage).Msg("dht_dm_fallback") }()
		message := ownDMFrame(e)
		if !d4FrameFits(message) {
			return
		}
		stage = "lookup"
		result, first, secret, err := s.lookupD2(s.runCtx, domain.PeerIdentityFromWire(e.Recipient), true)
		if err != nil {
			return
		}
		stage = "session"
		p := &d4Path{request: result.Request, down: first.core}
		if !s.d4Reserve(p) {
			return
		}
		s.d4Session(s.runCtx, p, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
			stage = "admission"
			packet, err := json.Marshal(d4Message{Secret: secret, Ticket: result.Answer, Message: message})
			if err != nil || len(packet) >= protocol.MaxFrameLine || peer.Identity.String() != e.Recipient {
				return
			}
			// Lookup and TLS may outlive a cancellation, a receipt or a mesh
			// reconnect. Claim only here, immediately before sending the DM.
			s.deliveryMu.RLock()
			pending := s.awaitingDelivered[messageIdentityOf(e)]
			live := pending != nil && pending.ClaimedAt.Equal(claimed)
			s.deliveryMu.RUnlock()
			if !live || ctx.Err() != nil {
				return
			}
			now := s.deliveryNow()
			if dispatched.IsZero() {
				if cleared, _, _ := s.claimEnvelopeForDispatch(e, claimed, now); !cleared {
					return
				}
				dispatched = now
			} else if !s.clearedToWrite(deliveryDispatchRef{Envelope: e, DispatchedAt: dispatched}, now) {
				return
			}
			stage = "write"
			if _, err = conn.Write(append(packet, '\n')); err != nil {
				return
			}
			s.confirmEnvelopeOnWire(e, dispatched)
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
	}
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
		if packet.Ticket.Mainnet != p.request.Mainnet || protocol.VerifyFindNodeAnswer(packet.Ticket, p.request, packet.Ticket.SigningNetwork()) != nil {
			return
		}
		frame := packet.Message
		if frame.Type == d4FileOpen {
			s.d4FileSession(conn, peer.Identity, false)
			return
		}
		if frame.Type == d4GetKeys {
			s.d4AnswerKeys(conn)
			return
		}
		if frame.Type != "send_message" || frame.Topic != "dm" || frame.Address != peer.Identity.String() || frame.Recipient != s.identity.Address ||
			directmsg.HasV2EnvelopePrefix([]byte(frame.Body)) {
			return
		}
		msg, err := incomingMessageFromFrame(frame)
		if err != nil {
			return
		}
		msg.SenderPubKey, msg.SenderBoxKey, msg.SenderBoxSig = peer.Intro.PubKey, peer.Intro.BoxKey, peer.Intro.BoxSig
		msg.ViaIdentity = peer.Identity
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
		msg.d4Receipt <- signed
	}
}
