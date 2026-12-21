package rpc

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/piratecash/corsa/internal/core/domain"
)

type datagramSupportProvider interface {
	ExplainDatagramSupport(domain.PeerIdentity) (json.RawMessage, error)
}

func registerDatagramSupport(t *CommandTable, provider datagramSupportProvider) {
	info := CommandInfo{
		Name: "explainDatagramSupport", Category: "datagram", Transport: TransportLoopbackOnly,
		Usage:       "<identity>",
		Description: "Explain local datagram selection and destination support per family without contacting the peer.",
	}
	if provider == nil {
		t.RegisterUnavailable(info)
		return
	}
	t.Register(info, func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		raw, _ := req.Args["identity"].(string)
		peer, err := domain.ParsePeerIdentity(strings.TrimSpace(raw))
		if err != nil || peer.IsZero() {
			return validationError(errors.New("expected one valid non-zero peer identity"))
		}
		data, err := provider.ExplainDatagramSupport(peer)
		if errors.Is(err, domain.ErrDatagramStateUnavailable) {
			return unavailableError(domain.ErrDatagramStateUnavailable)
		}
		if err != nil {
			return validationError(err)
		}
		return CommandResponse{Data: data}
	})
}
