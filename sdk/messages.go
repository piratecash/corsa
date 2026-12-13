package sdk

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// DirectMessage is the SDK-safe view of a decrypted direct message.
type DirectMessage struct {
	ID            string     `json:"id"`
	Sender        string     `json:"sender"`
	Recipient     string     `json:"recipient"`
	Body          string     `json:"body"`
	ReplyTo       string     `json:"reply_to,omitempty"`
	Command       string     `json:"command,omitempty"`
	CommandData   string     `json:"command_data,omitempty"`
	Timestamp     time.Time  `json:"timestamp"`
	ReceiptStatus string     `json:"receipt_status,omitempty"`
	DeliveredAt   *time.Time `json:"delivered_at,omitempty"`
	// Protection is set on the result of SendDirectMessage only:
	// SendProtectionQueued when the message was sealed and handed on for
	// delivery, SendProtectionAwaitingKey when it is stored and sent once
	// the recipient's post-quantum layer key is known. A received message
	// carries none.
	Protection *SendProtectionOutcome `json:"protection,omitempty"`
}

// SendProtectionOutcome is what SendDirectMessage did with the message.
type SendProtectionOutcome = domain.SendProtectionOutcome

const (
	// SendProtectionQueued — sealed and handed on for delivery.
	SendProtectionQueued = domain.SendProtectionQueued
	// SendProtectionAwaitingKey — stored, and sent by the runtime once the
	// recipient's post-quantum layer key is known.
	SendProtectionAwaitingKey = domain.SendProtectionAwaitingKey
)

func fromInternalMessage(msg *service.DirectMessage) DirectMessage {
	return DirectMessage{
		ID:            msg.ID,
		Sender:        msg.Sender.String(),
		Recipient:     msg.Recipient.String(),
		Body:          msg.Body,
		ReplyTo:       string(msg.ReplyTo),
		Command:       string(msg.Command),
		CommandData:   msg.CommandData,
		Timestamp:     msg.Timestamp,
		ReceiptStatus: msg.ReceiptStatus,
		DeliveredAt:   msg.DeliveredAt.Ptr(),
		Protection:    sendOutcomeOf(msg),
	}
}

// SubscribeDirectMessages streams decrypted incoming direct messages.
//
// The stream holds an operation slot for as long as it runs: its goroutine
// decrypts through the chatlog, so a Close must wait for it rather than pull
// the database out from under it. A closed runtime returns a stream that is
// already finished.
func (r *Runtime) SubscribeDirectMessages(ctx context.Context) <-chan DirectMessage {
	out := make(chan DirectMessage, 16)
	if !r.beginOperation() {
		close(out)
		return out
	}

	streamCtx, stopStream := r.streamContext(ctx)

	events, cancel := r.client.SubscribeLocalChanges()

	go func() {
		defer r.endOperation()
		defer stopStream()
		defer cancel()
		defer close(out)

		for {
			select {
			case <-streamCtx.Done():
				return
			case event, ok := <-events:
				if !ok {
					return
				}
				msg := r.client.DecryptIncomingMessage(streamCtx, event)
				if msg == nil || msg.Sender.String() == r.Address() {
					continue
				}

				select {
				case out <- fromInternalMessage(msg):
				case <-streamCtx.Done():
					return
				}
			}
		}
	}()

	return out
}

// sendOutcomeOf is the outcome of an own send, nil for any other message.
func sendOutcomeOf(msg *service.DirectMessage) *SendProtectionOutcome {
	outcome, known := msg.SendOutcome.Get()
	if !known {
		return nil
	}
	return &outcome
}

// SendDirectMessage sends a direct message using the same delivery stack as
// the desktop client. It never waits for the recipient's post-quantum layer
// key: a message that cannot be sealed under the layer yet is stored and
// returned with Protection SendProtectionAwaitingKey, and the runtime sends
// it — in order, before anything written to the same recipient after it —
// once the key is known.
func (r *Runtime) SendDirectMessage(ctx context.Context, to, body string) (*DirectMessage, error) {
	// Validate the recipient at the public SDK boundary (mirrors the RPC
	// layer): a malformed/uppercase/non-40-hex address must surface a clear
	// address error rather than silently decoding to the zero identity and
	// failing later with a generic "recipient required" message.
	if !r.beginOperation() {
		return nil, errClosed
	}
	defer r.endOperation()

	recipient, err := domain.ParsePeerIdentity(strings.TrimSpace(to))
	if err != nil {
		return nil, fmt.Errorf("invalid recipient address %q: %w", to, err)
	}
	if recipient.IsZero() {
		return nil, fmt.Errorf("invalid recipient address: must not be empty or the zero identity")
	}
	// Merged with the runtime's own context, exactly like a command: a caller
	// passing one that never ends must not be able to keep a send running
	// past the shutdown's operation drain.
	sendCtx, release := r.commandContext(ctx)
	defer release()

	// Operation cleanup cancels sendCtx even on success. Optional accepted R
	// residence retains the caller's original cancellation/deadline instead;
	// the original Node lifetime is checked independently by its owner.
	msg, err := r.client.SendDirectMessageWithOwnDMResidence(sendCtx, ctx, recipient, domain.OutgoingDM{
		Body: body,
	})
	if err != nil {
		return nil, err
	}
	result := fromInternalMessage(msg)
	return &result, nil
}
