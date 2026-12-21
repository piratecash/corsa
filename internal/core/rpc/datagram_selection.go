package rpc

import (
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/domain"
)

type datagramChoiceProvider interface {
	SetDatagramPeers(domain.DType, ...domain.PeerIdentity) error
}

// A write surface separate from the transport-independent diagnostics.
// Missing input must never clear a working selection.
func registerDatagramPreferences(t *CommandTable, provider datagramChoiceProvider) {
	info := CommandInfo{
		Name: "setDatagramPeers", Category: "datagram", Transport: TransportLoopbackOnly,
		Usage:       "<file_transfer|delivery_receipt|dm_control|dm_recovery|dm> <identity[,identity...]|off>",
		Description: "Replace this process's preferred datagram destinations for files, receipts, deletions, recovery notices or direct messages. Use off to clear one list.",
	}
	if provider == nil {
		t.RegisterUnavailable(info)
		return
	}
	t.Register(info, func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		raw, _ := req.Args["peers"].(string)
		dtype, _ := req.Args["dtype"].(string)
		raw = strings.TrimSpace(raw)
		dtype = strings.TrimSpace(dtype)
		if raw == "" || dtype == "" {
			return validationError(fmt.Errorf("expected %s", info.Usage))
		}
		var peers []domain.PeerIdentity
		if raw != "off" {
			for name := range strings.SplitSeq(raw, ",") {
				peer, err := domain.ParsePeerIdentity(strings.TrimSpace(name))
				if err != nil || peer.IsZero() {
					return validationError(fmt.Errorf("invalid datagram peer at position %d", len(peers)+1))
				}
				peers = append(peers, peer)
			}
		}
		if err := provider.SetDatagramPeers(domain.DType(dtype), peers...); err != nil {
			return validationError(err)
		}
		return jsonResponse(map[string]any{"dtype": dtype, "selected_peers": len(peers)})
	})
}
