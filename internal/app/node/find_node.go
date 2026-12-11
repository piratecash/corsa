package node

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
)

// findNode returns the exact challenge and signed answer accepted by this initiator.
func registerFindNode(table *rpc.CommandTable, service *node.Service) {
	table.Register(rpc.CommandInfo{
		Name: "findNode", Category: "network", Transport: rpc.TransportLoopbackOnly,
		Description: "Look up a target identity through XOR neighbors and verify its signed answer",
		Usage:       `findNode {"target":"<40-character lowercase hex identity>"}`,
	}, func(req rpc.CommandRequest) rpc.CommandResponse {
		raw, _ := req.Args["target"].(string)
		target, err := domain.ParsePeerIdentity(raw)
		if err != nil || target.IsZero() || raw == service.Address() {
			return rpc.CommandResponse{ErrorKind: rpc.ErrValidation, Error: errors.New("target must be the 40-character lowercase hex identity of another node")}
		}
		ctx := req.Ctx
		if ctx == nil {
			ctx = context.Background()
		}
		result, err := service.LookupLocalD2(ctx, target)
		if err != nil {
			return rpc.CommandResponse{ErrorKind: rpc.ErrUnavailable, Error: err}
		}
		request, err := protocol.MarshalFindNodeRequest(result.Request)
		if err != nil {
			return rpc.CommandResponse{ErrorKind: rpc.ErrInternal, Error: err}
		}
		answer, err := protocol.MarshalFindNodeAnswer(result.Answer)
		if err != nil {
			return rpc.CommandResponse{ErrorKind: rpc.ErrInternal, Error: err}
		}
		data, err := json.Marshal(map[string]json.RawMessage{"request": request, "answer": answer})
		if err != nil {
			return rpc.CommandResponse{ErrorKind: rpc.ErrInternal, Error: err}
		}
		return rpc.CommandResponse{Data: data}
	})
}
