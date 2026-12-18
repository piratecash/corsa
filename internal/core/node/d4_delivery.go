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
}

func (m d4Message) withMessage(frame protocol.Frame) d4Message { m.Message = frame; return m }

func (s *Service) d4Eligible(e protocol.Envelope) bool {
	return s.dhtPrimary() && len(e.Payload) < protocol.MaxFrameLine && e.Topic == "dm" && e.Sender == s.identity.Address &&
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

// Check only the oldest blocked row once per retry pass. This does no
// I/O and spends no starts. The actual lookup still enforces both limits.
func (s *Service) d4ReadyForRetry(recipient string) bool {
	if !s.dhtPrimary() || s.runCtx == nil {
		return false
	}
	d := s.localD2
	d.delivery.mu.Lock()
	idle := d.delivery.sending == (messageIdentity{})
	d.delivery.mu.Unlock()
	d.mu.Lock()
	budget := d.hasBudget(time.Now(), nil)
	d.mu.Unlock()
	var zero domain.PeerIdentity
	return idle && budget && !s.d2Select(zero, domain.PeerIdentityFromWire(recipient), zero, true).id.IsZero()
}

// One local DM lookup at a time. A second dispatch for the same row
// joins the pending attempt. Other rows may immediately use mesh.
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
	d.sending = id
	d.mu.Unlock()
	release := func() { d.mu.Lock(); d.sending = messageIdentity{}; d.mu.Unlock() }
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer release()
		stage := "size"
		// Before claiming a write we may safely try a fresh mesh route.
		// Once a write might have happened only the outbox may retry it.
		fallback := true
		current := func() bool {
			s.deliveryMu.RLock()
			defer s.deliveryMu.RUnlock()
			pending := s.awaitingDelivered[id]
			return pending != nil && pending.ClaimedAt.Equal(due.claimedAt) && !s.deliveryFrozenLocked(id)
		}
		defer func() {
			log.Debug().Str("stage", stage).Msg("dht_dm_primary")
			if fallback && s.runCtx.Err() == nil && current() {
				s.dht.fallbacks.Add(1)
				s.emitMeshDueDelivery(due, s.deliveryNow())
			}
		}()
		if !current() {
			fallback = false
			return
		}
		message := ownDMFrame(e)
		if !d4FrameFits(message) {
			return
		}
		stage = "lookup"
		err := s.dialD4(s.runCtx, domain.PeerIdentityFromWire(e.Recipient), 2, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer, ticket d4Message) {
			stage = "admission"
			packet, err := json.Marshal(ticket.withMessage(message))
			if err != nil || len(packet) >= protocol.MaxFrameLine || peer.Identity.String() != e.Recipient {
				return
			}
			// Lookup and TLS may outlive a cancellation, a receipt or a mesh
			// reconnect. Claim only here, immediately before sending the DM.
			if !current() || ctx.Err() != nil {
				return
			}
			fallback = false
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
		if err != nil {
			due.waitingD4 = errors.Is(err, errD2NoNeighbor) || errors.Is(err, errD2Busy)
		}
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
		if err != nil || json.Unmarshal(raw, &packet) != nil || challengeForNetwork(domain.PeerNetwork(peer.Intro.Version), packet.Secret) != p.request.Challenge {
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
			s.d4AnswerKeys(conn, domain.PeerNetwork(peer.Intro.Version))
			return
		}
		if frame.Type == d4Presence {
			s.answerD4Presence(conn, peer.Identity, frame, domain.PeerNetwork(peer.Intro.Version))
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
			// Control DMs belong to the application. No chat row,
			// delivery receipt or sender-owned data retry is created.
			if _, _, code := s.storeIncomingMessage(ctx, msg, true); code == "" {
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
		msg.d4Receipt <- signed
	}
}

// One operation on a fresh, authenticated D4 path. Once a write might have
// reached the target the caller must not send a parallel copy via mesh.
func (s *Service) d4Contact(parent context.Context, target domain.PeerIdentity, frame protocol.Frame, bind func(domain.NetworkID) (string, bool)) (wrote bool, reply []byte) {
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
	_ = s.dialD4(ctx, target, attempts, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer, ticket d4Message) {
		if ctx.Err() != nil || peer.Identity != target || !slices.Contains(peer.Intro.Capabilities, capability) {
			return
		}
		if frame.Type == d4Presence && !s.contactForPresence(target) {
			return
		}
		// The endpoint may have upgraded since a background probe or
		// datagram was prepared. Bind it before the first write.
		if bind != nil {
			body, ok := bind(domain.PeerNetwork(peer.Intro.Version))
			if !ok {
				return
			}
			frame.Body = body
		}
		packet, err := json.Marshal(ticket.withMessage(frame))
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
