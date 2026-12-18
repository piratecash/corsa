package node

import (
	"context"
	"encoding/json"
	"io"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

const (
	d4Contacts  = "overlay_contact_v1"
	d4Presence  = "contact_presence_v1"
	d4Reactions = "contact_reactions_v1"
)

// The control sender owns its retries. Keep its RPC off the lookup path,
// and never create a chat row or a pending delivered receipt for a command.
func (s *Service) startD4Control(e protocol.Envelope) bool {
	if !s.dhtPrimary() || s.runCtx == nil || e.Sender != s.Address() || directmsg.HasV2EnvelopePrefix(e.Payload) {
		return false
	}
	target := domain.PeerIdentityFromWire(e.Recipient)
	if target.IsZero() || s.isSelfIdentity(target) {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	if d.controlSending {
		d.mu.Unlock()
		return false
	}
	d.controlSending = true
	d.mu.Unlock()
	release := func() { d.mu.Lock(); d.controlSending = false; d.mu.Unlock() }
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer release()
		frame := ownDMFrame(e)
		frame.Type = "send_control_message"
		wrote, _ := s.d4Contact(s.runCtx, target, frame, nil)
		if !wrote && s.runCtx.Err() == nil {
			s.dispatchEnvelopeRetry(e, s.deliveryNow())
		}
	}) {
		release()
		return false
	}
	return true
}

// Only the signed local dm_control datagram is permitted here. Verify the
// source against TLS and the destination before entering the normal replay,
// signature, expiry, authorization and reaction-merge pipeline.
func (s *Service) acceptD4Reaction(ctx context.Context, conn io.Writer, p *d4Path, peer sessionv2.Peer, line string) {
	layer := s.datagramLayer()
	proof, ok := peer.Proof()
	if !ok || layer == nil || layer.pipeline == nil || exceedsDatagramFrameLine(line) {
		return
	}
	frame, err := protocol.ParseDatagramFrameLine(line)
	if err != nil || frame.Version != domain.PeerNetwork(peer.Intro.Version).DatagramVersion() || frame.Mode != domain.DatagramModeRouted || frame.DType != domain.DTypeDMControl || frame.Class != domain.DatagramClassControl || frame.Src != peer.Identity || frame.Dst != layer.localID {
		return
	}
	key := datagram.ProvenIdentityKey(proof)
	if !layer.admission.Admit(key, wireLineBudget(line)) {
		return
	}
	result := layer.pipeline.HandleInbound(ctx, datagram.InboundOpts{
		Line: []byte(line), Peer: peer.Identity, Channel: datagram.NetworkChannel(p.up.ConnID()), BudgetKey: key,
	})
	if result.Outcome() == datagram.InboundDelivered {
		_ = json.NewEncoder(conn).Encode(true)
	}
}
