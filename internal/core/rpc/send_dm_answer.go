package rpc

import (
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// send_dm_answer.go is the answer of sendDm, encoded by the handler and
// decoded by Client.SendDM from the one type: a field added on one side
// only is a field the other side never sees.

// sendDMStatusPending is the status sendDm has always answered with: the
// message was accepted, delivery is asynchronous. It stays for clients that
// read nothing else; Protection says what "pending" means for this message.
const sendDMStatusPending = "pending"

// errSendDMAnswerIncomplete marks an answer of sendDm without the message's
// id or its outcome: a client must not read a zero outcome as one.
var errSendDMAnswerIncomplete = errors.New("rpc: sendDm answer without id or protection")

// SendDMAnswer is what sendDm answers.
type SendDMAnswer struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	To      string `json:"to"`
	// ID is the message's id: the one its receipts and deletion use.
	ID domain.MessageID `json:"id"`
	// Protection is queued when the message was sealed and handed on for
	// delivery, awaiting_key when it is held until the recipient's
	// post-quantum layer key is known.
	Protection domain.SendProtectionOutcome `json:"protection"`
}

// complete reports whether the answer names its message and its outcome.
func (a SendDMAnswer) complete() error {
	if !a.ID.IsValid() || !a.Protection.Valid() {
		return fmt.Errorf("%w: id %q, protection %s", errSendDMAnswerIncomplete, a.ID, a.Protection)
	}
	return nil
}

// SendDM runs sendDm: it sends body to `to`, quoting replyTo when it is not
// empty, and returns the message's id and its outcome.
func (c *Client) SendDM(to domain.PeerIdentity, body string, replyTo domain.MessageID) (SendDMAnswer, error) {
	args := map[string]interface{}{"to": to.String(), "body": body}
	if replyTo != "" {
		args["reply_to"] = string(replyTo)
	}
	var answer SendDMAnswer
	if err := c.execInto("sendDm", args, &answer); err != nil {
		return SendDMAnswer{}, err
	}
	if err := answer.complete(); err != nil {
		return SendDMAnswer{}, err
	}
	return answer, nil
}
