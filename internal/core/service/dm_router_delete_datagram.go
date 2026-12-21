package service

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/piratecash/corsa/internal/core/domain"
)

var errDeleteRouterUnavailable = errors.New("delete command: router or store unavailable")

// sendDeletion uses datagrams only on an explicitly selected first
// attempt or in response to a datagram from an explicitly selected peer.
// Subsequent attempts follow the original path, so loss past the local
// queue cannot strand an intent even if the peer's declaration was stale.
func (r *DMRouter) sendDeletion(ctx context.Context, peer domain.PeerIdentity, cmd domain.DMCommand, payload string, allowDatagram bool) error {
	if node := r.client.localNode; allowDatagram && node != nil {
		if queued, err := node.TryDeleteDatagram(ctx, peer, cmd, payload); queued || err != nil {
			return err
		}
	}
	if node := r.client.localNode; !allowDatagram && node != nil &&
		(cmd == domain.DMCommandMessageDelete || cmd == domain.DMCommandConversationDelete) {
		node.NoteDeleteDatagramRetry(peer, cmd, payload)
	}
	_, err := r.client.SendControlMessage(ctx, peer, cmd, payload)
	return err
}

// ApplyDeleteCommand runs only after the node verifies the signature,
// opens the pair-bound ciphertext and validates the direct command.
// A storage error releases the replay reservation. An ACK send failure
// does not undo a commit. The origin still owns its scheduled request.
func (a *ReactionControlAdapter) ApplyDeleteCommand(ctx context.Context, peer domain.PeerIdentity, cmd domain.DMCommand, data []byte) (bool, error) {
	r := a.deleteRouter.Load()
	if r == nil || !r.beginOp() {
		return false, errDeleteRouterUnavailable
	}
	defer r.endOp()
	if peer.IsZero() || peer == r.client.Address() {
		return false, nil
	}
	switch cmd {
	case domain.DMCommandMessageDeleteAck:
		var ack domain.MessageDeleteAckPayload
		if json.Unmarshal(data, &ack) != nil || !ack.Valid() {
			return false, nil
		}
		return r.settleMessageDeleteAck(peer, ack)
	case domain.DMCommandConversationDeleteAck:
		var ack domain.ConversationDeleteAckPayload
		if json.Unmarshal(data, &ack) != nil || !ack.Valid() {
			return false, nil
		}
		return r.settleConversationDeleteAck(peer, ack)
	case domain.DMCommandMessageDelete:
		var req domain.MessageDeletePayload
		if json.Unmarshal(data, &req) != nil || !req.Valid() {
			return false, nil
		}
		if !r.hasDeletedMessage(peer, req.TargetID) {
			if known, err := a.HasConversationWith(ctx, peer); !known || err != nil {
				return false, err
			}
		}
		status := r.applyInboundDelete(peer, req.TargetID)
		r.replyMessageDeleteAck(peer, req.TargetID, status, true)
		if status.IsTransient() {
			return false, errDeleteRouterUnavailable
		}
	case domain.DMCommandConversationDelete:
		var req domain.ConversationDeletePayload
		if json.Unmarshal(data, &req) != nil || !req.Valid() {
			return false, nil
		}
		// The last row may be gone. Admit only the exact retry in that case.
		known, err := a.HasConversationWith(ctx, peer)
		if err != nil {
			return false, err
		}
		if !known {
			store := r.client.chatlog.Store()
			if store == nil {
				return false, errDeleteRouterUnavailable
			}
			if applied, err := store.HasAppliedConversationDelete(ctx, peer, req.RequestID); !applied || err != nil {
				return false, err
			}
		}
		status := r.applyInboundConversationDelete(peer, req.RequestID)
		r.replyConversationDeleteAck(peer, req.RequestID, status, true)
		if status.IsTransient() {
			return false, errDeleteRouterUnavailable
		}
	default:
		return false, nil
	}
	return true, nil
}

// An exact tombstone permits answering a duplicate even after the last
// row is gone. An ID alone or another conversation is never sufficient.
func (r *DMRouter) hasDeletedMessage(peer domain.PeerIdentity, target domain.MessageID) bool {
	ref := domain.MessageRef{Topic: "dm", ID: string(target), Sender: peer.String(), Recipient: r.client.Address().String()}
	if _, _, exact := r.wipeTombstones.RefusesRef(ref, r.now()); exact {
		return true
	}
	ref.Sender, ref.Recipient = ref.Recipient, ref.Sender
	_, _, exact := r.wipeTombstones.RefusesRef(ref, r.now())
	return exact
}
