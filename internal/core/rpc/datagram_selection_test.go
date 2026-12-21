package rpc_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/rpc"
)

func TestDatagramSelectionLocalRPC(t *testing.T) {
	id, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	cfg := configtest.WithTempDataDirs(t, config.Node{ListenerSet: true, EnableDatagramV1: true})
	s := node.NewService(cfg, id, nil)
	t.Cleanup(s.WaitBackground)
	table := rpc.NewCommandTable()
	rpc.RegisterAllCommands(table, s, nil, nil, nil)
	for _, cmd := range []string{"setDatagramPeers", "set_datagram_peers"} {
		if policy, ok := table.TransportPolicyFor(cmd); !ok || policy != rpc.TransportLoopbackOnly {
			t.Fatal("unprotected selection", cmd)
		}
	}
	run := func(command string, valid bool) {
		t.Helper()
		req, err := rpc.ParseConsoleInput(command)
		if err == nil {
			err = table.Execute(req).Error
		}
		if (err == nil) != valid {
			t.Fatalf("%s: %v", command, err)
		}
	}
	const a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	run("setDatagramPeers dm_control "+a+","+b, true)
	run("set_datagram_peers file_transfer "+b, true)
	run("setDatagramPeers delivery_receipt "+a, true)
	for _, bad := range []string{"dm_control", "dm_control " + id.Address, "dm_control " + b + "," + b, "dm_control " + a + ",", "dm_control off extra", "get_identity " + a, "dm_control " + a + ",invalid"} {
		run("setDatagramPeers "+bad, false)
	}
	run("setDatagramPeers file_transfer off", true)
	run("setDatagramPeers dm_recovery "+b, true)
	run("setDatagramPeers dm_recovery off", true)
	run("setDatagramPeers dm_recovery "+a, true)
	run("setDatagramPeers dm "+a+","+b, true)
	run("set_datagram_peers dm off", true)
	run("setDatagramPeers dm "+b, true)
	resp := table.Execute(rpc.CommandRequest{Name: "fetchDatagramSummary"})
	if resp.Error != nil {
		t.Fatal(resp.Error)
	}
	var summary struct {
		Choices map[string]struct {
			Selected int `json:"selected_peers"`
		} `json:"transport_selection"`
	}
	if err := json.Unmarshal(resp.Data, &summary); err != nil {
		t.Fatal(err)
	}
	if len(summary.Choices) != 5 || summary.Choices["dm"].Selected != 1 || summary.Choices["dm_recovery"].Selected != 1 || summary.Choices["dm_control"].Selected != 2 || summary.Choices["file_transfer"].Selected != 0 || summary.Choices["delivery_receipt"].Selected != 1 {
		t.Fatal(summary)
	}
	if strings.Contains(string(resp.Data), a) || strings.Contains(string(resp.Data), b) {
		t.Fatal("selections leaked into diagnostics")
	}
}
