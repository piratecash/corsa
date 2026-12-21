package node

import (
	"context"
	"fmt"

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
	command := domain.DMControlCommand(cmd)
	if !s.preferDatagram(peer, domain.DTypeDMControl) || s.dmControl.refuses(peer, command) {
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
	boxKey, ok := s.peerBoxKeyBase64(peer)
	if !ok {
		return false, nil
	}
	frame, err := s.dmControl.buildFrame(layer, peer, boxKey, plain)
	if err != nil {
		s.datagramFallback(domain.DTypeDMControl, datagram.SendFailed)
		return false, err
	}
	outcome := sendControlFrame(ctx, layer, frame)
	if s.datagramFallback(domain.DTypeDMControl, outcome.Kind()) {
		return false, nil
	}
	if outcome.Kind() != datagram.SendQueued {
		return false, fmt.Errorf("dm_control: deletion handoff %s", outcome.String())
	}
	s.dmControl.noteSpokeTo(peer)
	return true, nil
}
