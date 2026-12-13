package node

import (
	"context"
	"strings"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// own_dm_replacement.go is the node's door for a pending direct message that
// has just been sealed: the message waited for its recipient's layer key in
// a row of its own (awaiting_key), and its envelope now replaces that row in
// place — docs/protocol/layered-encryption.md §20.
//
// It is a separate door from send_message because the store must be told
// which write it is doing. An ordinary send inserts; a replacement inserts
// NEVER, so a message deleted while it waited cannot come back as a new row
// and be sent after all. That answer, StoreDiscarded, ends the call before
// anything is marked, kept, sent or announced.

// SubmitOwnReplacement stores and sends the sealed envelope of one of this
// node's own pending direct messages, in the send_message frame form, and
// answers the way send_message does. The row's composition time stays the
// envelope's CreatedAt, however long the message waited.
//
// Only a dm-v1 direct message this identity authored to a contact is
// accepted; anything else is ErrCodeInvalidSendMessage before the store is
// asked. A replacement whose row is gone answers ErrCodeStoreDiscarded.
func (s *Service) SubmitOwnReplacement(ctx context.Context, frame protocol.Frame) protocol.Frame {
	if !s.isOwnReplacementFrame(frame) {
		return protocol.Frame{Type: "error", Code: protocol.ErrCodeInvalidSendMessage}
	}
	msg, err := incomingMessageFromFrame(frame)
	if err != nil {
		return protocol.Frame{Type: "error", Code: protocol.ErrCodeInvalidSendMessage}
	}
	msg.origin = messageOriginLocalReplacement

	stored, count, errCode := s.storeIncomingMessage(ctx, msg, true)
	if errCode != "" {
		return protocol.Frame{Type: "error", Code: errCode}
	}
	reply := protocol.Frame{Type: "message_stored", Topic: msg.Topic, Count: count, ID: string(msg.ID), Status: s.storedMessageStatus(admissionRef(msg))}
	if !stored {
		reply.Type = "message_known"
	}
	return reply
}

// isOwnReplacementFrame reports whether frame can be the sealed envelope of
// one of this identity's pending messages. A pending message is always a
// data DM to a contact: control DMs and broadcasts are never held for a
// key, and a dm-v2 envelope has its own local outbox.
func (s *Service) isOwnReplacementFrame(frame protocol.Frame) bool {
	self := s.identity.Address
	recipient := strings.TrimSpace(frame.Recipient)
	refusals := []bool{
		frame.Type != "send_message",
		strings.TrimSpace(frame.Topic) != "dm",
		strings.TrimSpace(frame.Address) != self,
		recipient == "" || recipient == "*" || recipient == self,
		strings.HasPrefix(strings.TrimSpace(frame.Body), directmsg.V2EnvelopePrefix),
	}
	for _, refused := range refusals {
		if refused {
			return false
		}
	}
	return true
}
