package rpc_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/rpc"
	"github.com/stretchr/testify/require"
)

func TestExplainDatagramSupportLocalRPC(t *testing.T) {
	const peer = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	id, err := identity.Generate()
	require.NoError(t, err)
	for _, enabled := range []bool{false, true} {
		cfg := configtest.WithTempDataDirs(t, config.Node{ListenerSet: true, EnableDatagramV1: enabled})
		service := node.NewService(cfg, id, nil)
		t.Cleanup(service.WaitBackground)
		table := rpc.NewCommandTable()
		rpc.RegisterAllCommands(table, service, nil, nil, nil)
		if enabled {
			req, err := rpc.ParseConsoleInput("setDatagramPeers dm " + peer)
			require.NoError(t, err)
			require.NoError(t, table.Execute(req).Error)
		}

		// Pin the entire response, including the absence of identities, keys
		// and endpoints. An unknown destination is still a valid diagnostic.
		families := make(map[string]any)
		for _, name := range []string{"dm", "dm_control", "dm_recovery", "file_transfer", "delivery_receipt"} {
			selected := enabled && name == "dm"
			reason := "not_selected"
			if !enabled {
				reason = "disabled"
			} else if selected {
				reason = "unconfirmed"
			}
			families[name] = map[string]any{
				"selected": selected, "confirmed": false, "source": "none", "age_seconds": nil,
				"fresh": false, "prefer_datagram": false, "fallback_reason": reason,
			}
		}
		want, err := json.Marshal(map[string]any{"enabled": enabled, "families": families})
		require.NoError(t, err)
		for _, name := range []string{"explainDatagramSupport", "explain_datagram_support"} {
			policy, ok := table.TransportPolicyFor(name)
			require.True(t, ok)
			require.Equal(t, rpc.TransportLoopbackOnly, policy)
			req, err := rpc.ParseConsoleInput(name + " " + peer)
			require.NoError(t, err)
			require.Equal(t, "explainDatagramSupport", req.Name)
			require.Equal(t, peer, req.Args["identity"])
			req.Name = name // corsa-cli passes the original spelling over /exec
			got := table.Execute(req)
			require.NoError(t, got.Error)
			require.JSONEq(t, string(want), string(got.Data))

			for _, input := range []string{name, name + " " + peer + " extra"} {
				_, err := rpc.ParseConsoleInput(input)
				require.Error(t, err)
			}
			for _, arg := range []any{nil, 123, "", "invalid", strings.Repeat("0", 40), id.Address} {
				got := table.Execute(rpc.CommandRequest{Name: name, Args: map[string]any{"identity": arg}})
				require.Error(t, got.Error)
				require.Equal(t, rpc.ErrValidation, got.ErrorKind)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			req.Ctx = ctx
			require.Error(t, table.Execute(req).Error)
		}
	}
}
