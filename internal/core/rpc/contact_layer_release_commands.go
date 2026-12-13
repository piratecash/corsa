package rpc

import (
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_release_commands.go is the author's release of a contact's
// post-quantum requirement (docs/rpc/message.md), in two steps: the preview
// shows what the release acts on and names that state with a token, and
// the confirmation releases only the state the token names. The release
// lets later messages to the contact go without the layer, so the
// operator's commands are TransportLoopbackOnly and need the listener's
// authentication; the window has its own surface, TransportInProcessOnly,
// that no HTTP caller reaches.

// ContactLayerReleasePreviewDTO is the state a release would act on.
type ContactLayerReleasePreviewDTO struct {
	Identity      domain.PeerIdentity      `json:"identity"`
	RequiredSince domain.IdentityRecordSeq `json:"required_since"`
	KeyVerified   bool                     `json:"key_verified"`
	KeyConflicts  uint32                   `json:"key_conflicts"`
	ConfirmToken  domain.LayerReleaseToken `json:"confirm_token"`
}

// ContactLayerReleaseResultDTO is the contact after a confirmed release.
type ContactLayerReleaseResultDTO struct {
	Identity domain.PeerIdentity `json:"identity"`
	Released bool                `json:"released"`
}

// RegisterContactLayerReleaseCommands registers both surfaces. A nil
// provider registers them unavailable, with the same transport policies.
func RegisterContactLayerReleaseCommands(table *CommandTable, provider ContactLayerReleaseProvider) {
	for _, surface := range []struct {
		suffix string
		policy TransportPolicy
	}{
		{"", TransportLoopbackOnly}, {"UI", TransportInProcessOnly},
	} {
		preview := CommandInfo{
			Name:        "previewContactLayerRelease" + surface.suffix,
			Description: "Preview the release of one contact's post-quantum requirement; changes nothing",
			Category:    "message",
			Usage:       "identity=<40 lowercase hex>",
			Transport:   surface.policy,
		}
		confirm := CommandInfo{
			Name:        "confirmContactLayerRelease" + surface.suffix,
			Description: "Release one contact's post-quantum requirement as previewed; refused when its state changed since",
			Category:    "message",
			Usage:       "identity=<40 lowercase hex> confirm=<preview token>",
			Transport:   surface.policy,
		}
		if provider == nil {
			table.RegisterUnavailable(preview)
			table.RegisterUnavailable(confirm)
			continue
		}
		table.Register(preview, previewContactLayerReleaseHandler(provider))
		table.Register(confirm, confirmContactLayerReleaseHandler(provider))
	}
}

func previewContactLayerReleaseHandler(provider ContactLayerReleaseProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		peer, err := contactLayerIdentityArg(req.Args)
		if err != nil {
			return validationError(err)
		}
		preview, err := provider.PreviewContactLayerRelease(requestContext(req), peer)
		if err != nil {
			return contactLayerReleaseFailure(err)
		}
		return jsonResponse(ContactLayerReleasePreviewDTO{
			Identity: preview.Peer, RequiredSince: preview.RequiredSince, KeyVerified: preview.KeyVerified,
			KeyConflicts: preview.KeyConflicts, ConfirmToken: preview.Token,
		})
	}
}

func confirmContactLayerReleaseHandler(provider ContactLayerReleaseProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		peer, err := contactLayerIdentityArg(req.Args)
		if err != nil {
			return validationError(err)
		}
		token, err := contactLayerReleaseTokenArg(req.Args)
		if err != nil {
			return validationError(err)
		}
		if err := provider.ConfirmContactLayerRelease(requestContext(req), peer, token); err != nil {
			return contactLayerReleaseFailure(err)
		}
		return jsonResponse(ContactLayerReleaseResultDTO{Identity: peer, Released: true})
	}
}

var errContactLayerReleaseTokenRequired = errors.New("confirm is required")

func contactLayerReleaseTokenArg(args map[string]interface{}) (domain.LayerReleaseToken, error) {
	text, err := optionalStringArg(args, "confirm")
	if err != nil {
		return "", err
	}
	if text == nil {
		return "", errContactLayerReleaseTokenRequired
	}
	token, err := domain.ParseLayerReleaseToken(*text)
	if err != nil {
		return "", fmt.Errorf("confirm: %w", err)
	}
	return token, nil
}

func contactLayerReleaseFailure(err error) CommandResponse {
	switch {
	case errors.Is(err, domain.ErrContactLayerMarkUnavailable):
		return unavailableError(err)
	case errors.Is(err, domain.ErrLayerReleasePreviewStale), errors.Is(err, domain.ErrContactLayerNotRequired),
		errors.Is(err, domain.ErrInvalidContactLayerRequirement):
		return validationError(err)
	default:
		return internalError(err)
	}
}
