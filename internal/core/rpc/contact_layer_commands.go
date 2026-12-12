package rpc

import (
	"context"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_commands.go is the operator's hand on the user's mark
// "classic until it has keys" (docs/rpc/message.md): with it set, a message
// to a contact nothing is known about is sealed classic at once instead of
// being held until the contact's post-quantum layer is resolved. Both
// commands are TransportLoopbackOnly: the mark lowers the protection of
// every later message to the contact, so only the machine's own,
// authenticated caller may set it.

// ContactClassicMarkDTO is the contact's mark after the command.
type ContactClassicMarkDTO struct {
	Identity         domain.PeerIdentity `json:"identity"`
	ClassicUntilKeys bool                `json:"classic_until_keys"`
}

// RegisterContactLayerCommands registers the commands over the mark. A nil
// provider registers them unavailable, with the same transport policy.
func RegisterContactLayerCommands(table *CommandTable, provider ContactLayerMarkProvider) {
	mark := CommandInfo{
		Name:        "markContactClassicUntilKeys",
		Description: "Send to one contact without the post-quantum layer until its keys are known; refused when the layer is required",
		Category:    "message",
		Usage:       "identity=<40 lowercase hex>",
		Transport:   TransportLoopbackOnly,
	}
	clear := CommandInfo{
		Name:        "clearContactClassicUntilKeys",
		Description: "Take back the classic-until-keys mark of one contact; its messages are held again until its layer is resolved",
		Category:    "message",
		Usage:       "identity=<40 lowercase hex>",
		Transport:   TransportLoopbackOnly,
	}
	if provider == nil {
		table.RegisterUnavailable(mark)
		table.RegisterUnavailable(clear)
		return
	}
	table.Register(mark, contactClassicMarkHandler(provider.MarkContactClassicUntilKeys, true))
	table.Register(clear, contactClassicMarkHandler(provider.ClearContactClassicUntilKeys, false))
}

// contactClassicMarkHandler runs change on the one contact the request names
// and answers with the mark change leaves.
func contactClassicMarkHandler(change func(context.Context, domain.PeerIdentity) error, marked bool) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		peer, err := contactLayerIdentityArg(req.Args)
		if err != nil {
			return validationError(err)
		}
		if err := change(requestContext(req), peer); err != nil {
			return contactClassicMarkFailure(err)
		}
		return jsonResponse(ContactClassicMarkDTO{Identity: peer, ClassicUntilKeys: marked})
	}
}

var errContactLayerIdentityRequired = errors.New("identity is required")

func contactLayerIdentityArg(args map[string]interface{}) (domain.PeerIdentity, error) {
	text, err := optionalStringArg(args, "identity")
	if err != nil {
		return domain.PeerIdentity{}, err
	}
	if text == nil {
		return domain.PeerIdentity{}, errContactLayerIdentityRequired
	}
	peer, err := domain.ParsePeerIdentity(*text)
	if err != nil {
		return domain.PeerIdentity{}, fmt.Errorf("identity: %w", err)
	}
	if peer.IsZero() {
		return domain.PeerIdentity{}, errContactLayerIdentityRequired
	}
	return peer, nil
}

func contactClassicMarkFailure(err error) CommandResponse {
	switch {
	case errors.Is(err, domain.ErrContactLayerMarkUnavailable):
		return unavailableError(err)
	case errors.Is(err, domain.ErrContactLayerRequired), errors.Is(err, domain.ErrInvalidContactLayerRequirement):
		return validationError(err)
	default:
		return internalError(err)
	}
}
