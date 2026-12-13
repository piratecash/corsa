package rpc_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
	rpcmocks "github.com/piratecash/corsa/internal/core/rpc/mocks"
	"github.com/piratecash/corsa/internal/core/service"
)

// send_dm_answer_test.go runs the answer of sendDm through the whole loop —
// the handler encodes it, the authenticated loopback server ships it,
// rpc.Client decodes it — and the raw frame commands through the contact
// layer requirement.

// Both outcomes come back as the router answered them, with the message's
// id; "pending" stays for the clients that read nothing else.
func TestSendDMAnswerRoundTripsThroughTheClient(t *testing.T) {
	recipient, err := domain.ParsePeerIdentity(validTo)
	if err != nil {
		t.Fatal(err)
	}
	for _, outcome := range []domain.SendProtectionOutcome{domain.SendProtectionQueued, domain.SendProtectionAwaitingKey} {
		t.Run(outcome.String(), func(t *testing.T) {
			queued := service.QueuedMessage{
				ID:         domain.MessageID("6f1c1d4e-2b8a-4c55-9d1e-3a7b9c0d1e2f"),
				CreatedAt:  time.Date(2026, time.December, 13, 9, 0, 0, 0, time.UTC),
				Protection: outcome,
			}
			dmRouter := rpcmocks.NewMockDMRouterProvider(t)
			dmRouter.On("Snapshot").Return(service.RouterSnapshot{}).Maybe()
			dmRouter.EXPECT().SendMessage(mock.Anything, recipient, domain.OutgoingDM{Body: "hello"}).Return(queued, nil).Once()
			table := rpc.NewCommandTable()
			rpc.RegisterMessageCommands(table, newDefaultNodeProvider(t), dmRouter, nil)
			cfg := config.RPC{Host: "127.0.0.1", Port: freeLoopbackPort(t), Username: "u", Password: "p"}
			startServer(t, cfg, table)

			answer, err := rpc.NewClient(cfg).SendDM(recipient, "hello", "")
			if err != nil {
				t.Fatalf("SendDM: %v", err)
			}
			if answer.Status != "pending" || answer.To != validTo || answer.ID != queued.ID || answer.Protection != outcome || answer.Message == "" {
				t.Fatalf("decoded %+v; want pending, %s, %s, %s", answer, validTo, queued.ID, outcome)
			}
		})
	}
}

// The wire form of the answer: the fields an older client reads are where
// they were, and the two new ones carry the id and the outcome's text.
func TestSendDMAnswerWireFields(t *testing.T) {
	dmRouter := rpcmocks.NewMockDMRouterProvider(t)
	dmRouter.On("Snapshot").Return(service.RouterSnapshot{}).Maybe()
	held := queuedForTest
	held.Protection = domain.SendProtectionAwaitingKey
	dmRouter.EXPECT().SendMessage(mock.Anything, mock.Anything, mock.Anything).Return(held, nil).Once()
	server := setupTestServerWithDMRouter(t, newDefaultNodeProvider(t), nil, dmRouter)

	code, result := postJSON(t, server, "/rpc/v1/message/send_dm", map[string]interface{}{"to": validTo, "body": "hello"})

	expectStatusCode(t, code, 200)
	expectField(t, result, "status", "pending")
	expectField(t, result, "to", validTo)
	expectField(t, result, "id", string(held.ID))
	expectField(t, result, "protection", "awaiting_key")
}

// A send the router could not carry out is mapped by the error's type: a
// barrier that lifts by itself is a 503, a message the send cannot carry a
// 400, any other failure a 500 — not a 400 that blames the request.
func TestSendDMRefusalIsMappedByType(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code int
	}{
		{"wipe in flight", service.ErrConversationDeleteInflight, 503},
		{"router shutting down", service.ErrRouterShuttingDown, 503},
		{"reply target gone", fmt.Errorf("reply_to: %w", service.ErrReplyToNotFound), 400},
		{"recipient keys unknown", service.ErrRecipientKeysUnknown, 400},
		{"store fault", fmt.Errorf("chatlog: disk I/O error"), 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dmRouter := rpcmocks.NewMockDMRouterProvider(t)
			dmRouter.On("Snapshot").Return(service.RouterSnapshot{}).Maybe()
			dmRouter.EXPECT().SendMessage(mock.Anything, mock.Anything, mock.Anything).Return(service.QueuedMessage{}, tc.err).Once()
			server := setupTestServerWithDMRouter(t, newDefaultNodeProvider(t), nil, dmRouter)

			code, result := postJSON(t, server, "/rpc/v1/message/send_dm", map[string]interface{}{"to": validTo, "body": "hello"})

			expectStatusCode(t, code, tc.code)
			expectFieldExists(t, result, "error")
		})
	}
}

// A raw dm frame the router refuses — an own classic envelope to a contact
// the post-quantum layer is required for — is answered with a validation
// error and never reaches the node, through either raw command.
func TestRawDirectMessageRefusedByTheRequirementIsNotStored(t *testing.T) {
	for _, pad := range []string{"", " \t"} {
		for _, command := range []string{"sendMessage", "importMessage"} {
			t.Run(command, func(t *testing.T) {
				node := rpcmocks.NewMockNodeProvider(t)
				dmRouter := rpcmocks.NewMockDMRouterProvider(t)
				dmRouter.On("Snapshot").Return(service.RouterSnapshot{}).Maybe()
				want := domain.MessageRef{Topic: "dm", ID: string(queuedForTest.ID), Sender: "self-address", Recipient: validTo}
				dmRouter.EXPECT().AdmitRawDirectMessage(mock.Anything, want, "classic-envelope").
					Return(fmt.Errorf("%w: message is classic", service.ErrClassicRefusedForRequiredLayer)).Once()
				server := setupTestServerWithDMRouter(t, node, nil, dmRouter)

				code, result := postJSON(t, server, "/rpc/v1/exec", map[string]interface{}{
					"command": command,
					"args": map[string]interface{}{
						"topic": "dm" + pad, "id": want.ID + pad, "address": pad + want.Sender, "recipient": want.Recipient + pad, "body": pad + "classic-envelope",
					},
				})

				expectStatusCode(t, code, 400)
				expectFieldExists(t, result, "error")
				node.AssertNotCalled(t, "HandleLocalFrame", mock.Anything)
			})
		}
	}

}

// A raw frame of another topic is not the requirement's: it is not asked,
// and the frame reaches the node.
func TestRawFrameOfAnotherTopicIsNotAsked(t *testing.T) {
	node := newNodeProviderWithHandler(t, func(frame protocol.Frame) protocol.Frame {
		return protocol.Frame{Type: "message_stored", Topic: frame.Topic, ID: frame.ID}
	})
	dmRouter := rpcmocks.NewMockDMRouterProvider(t)
	dmRouter.On("Snapshot").Return(service.RouterSnapshot{}).Maybe()
	server := setupTestServerWithDMRouter(t, node, nil, dmRouter)

	code, _ := postJSON(t, server, "/rpc/v1/exec", map[string]interface{}{
		"command": "sendMessage",
		"args":    map[string]interface{}{"topic": "global", "id": string(queuedForTest.ID), "address": "self-address", "body": "hello"},
	})

	expectStatusCode(t, code, 200)
	dmRouter.AssertNotCalled(t, "AdmitRawDirectMessage", mock.Anything, mock.Anything, mock.Anything)
}
