package node

import (
	"context"
	"fmt"

	"github.com/piratecash/corsa/internal/core/blocklist"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/dmcontrol"
	"github.com/piratecash/corsa/internal/core/domain"
)

// Only a runtime with a router can settle a durable deletion intent. The
// handler receives the signed author and a validated command body, never
// an address supplied by the relay or the body.
type deleteControlStore interface {
	ApplyDeleteCommand(context.Context, domain.PeerIdentity, domain.DMCommand, []byte) (bool, error)
}

// TryDeleteDatagram hands one attempt to the control plane. Only (false,
// nil) permits an immediate send on the original transport. The router
// continues to own the durable intent and its retry schedule.
func (s *Service) TryDeleteDatagram(ctx context.Context, peer domain.PeerIdentity, cmd domain.DMCommand, payload string) (bool, error) {
	if !cmd.IsDelete() {
		return false, fmt.Errorf("dm_control: expected a delete command")
	}
	return s.tryControlDatagram(ctx, peer, domain.DTypeDMControl, cmd, payload, "")
}

// TryDecryptFailedDatagram takes the contact key resolved by the recovery
// job after a fresh recovery grant. The caller retains the retry schedule.
func (s *Service) TryDecryptFailedDatagram(ctx context.Context, peer domain.PeerIdentity, payload, boxKey string) (bool, error) {
	return s.tryControlDatagram(ctx, peer, domain.DTypeDMRecovery, domain.DMCommandDecryptFailed, payload, boxKey)
}

// The selection key distinguishes command families locally. They all
// travel in an identical, padded dm_control frame.
func (s *Service) tryControlDatagram(ctx context.Context, peer domain.PeerIdentity, selection domain.DType, cmd domain.DMCommand, payload, boxKey string) (bool, error) {
	if s.userBlocks.Contains(peer) {
		return false, blocklist.ErrBlocked
	}
	command := domain.DMControlCommand(cmd)
	if !s.preferDatagram(peer, selection) || s.dmControl.refuses(peer, command) {
		return false, nil
	}
	layer := s.datagramLayer()
	if layer == nil {
		return false, nil
	}
	plain, err := dmcontrol.Encode(dmcontrol.Payload{
		Version: domain.DMControlSchemaVersion, Command: command,
		Conversation: domain.ConversationDirect, Data: []byte(payload),
	})
	if err != nil {
		return false, err
	}
	// Use a contact key as the normal control DM does. Leave on-demand
	// resolution and import to that path when no key is available yet.
	if !cmd.IsRecovery() {
		boxKey, _ = s.peerBoxKeyBase64(peer)
	}
	if boxKey == "" {
		return false, nil
	}
	frame, err := s.dmControl.buildFrame(layer, peer, boxKey, plain)
	if err != nil {
		s.datagramFallback(selection, datagram.SendFailed)
		return false, err
	}
	// A fast ACK may arrive before SendLocal returns. Arm before handoff
	// and never re-arm a request already acknowledged by the router.
	request := cmd == domain.DMCommandMessageDelete || cmd == domain.DMCommandConversationDelete
	if request {
		s.noteDatagramAttempt(peer, selection, string(cmd), payload)
	}
	outcome := sendControlFrame(ctx, layer, frame)
	if request && outcome.Kind() != datagram.SendQueued {
		s.takeDatagramAttempt(peer, selection, string(cmd), payload)
	}
	s.noteDatagramRefusal(peer, selection, outcome)
	if s.datagramFallback(selection, outcome.Kind()) {
		return false, nil
	}
	if outcome.Kind() != datagram.SendQueued {
		return false, fmt.Errorf("dm_control: command handoff %s", outcome.String())
	}
	s.dmControl.noteSpokeTo(peer, command)
	return true, nil
}
