package desktop

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
)

func TestDesktopDHTRole(t *testing.T) {
	for _, tc := range []struct {
		name, role                 string
		kind                       config.NodeType
		mobile, reject, xor, light bool
	}{
		{name: "default", kind: config.NodeTypeFull, xor: true},
		{name: "client default", kind: config.NodeTypeClient, light: true},
		{name: "client off", role: "off", kind: config.NodeTypeClient, reject: true},
		{name: "android default", kind: config.NodeTypeClient, mobile: true, light: true},
		{name: "off", role: "off", kind: config.NodeTypeFull, reject: true},
		{name: "responder", role: "responder", kind: config.NodeTypeFull, reject: true},
		{name: "explicit", role: " XOR ", kind: config.NodeTypeFull, xor: true},
		{name: "client", role: "xor", kind: config.NodeTypeClient, reject: true},
		{name: "android", role: "xor", kind: config.NodeTypeClient, mobile: true, light: true},
		{name: "invalid", role: "invalid", kind: config.NodeTypeFull, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CORSA_D1_ROLE", tc.role)
			t.Setenv("CORSA_ACCEPT_DM", "0") // headless setting only
			create, err := desktopNodeFromEnvironment(tc.kind, tc.mobile)
			if (err != nil) != tc.reject {
				t.Fatalf("role selection: %v", err)
			}
			if tc.reject {
				return
			}
			cfg := configtest.WithTempDataDirs(t, config.Node{Type: tc.kind, ListenAddress: "127.0.0.1:0", EnableDatagramV1: tc.light})
			cfg.TrustStorePath = filepath.Join(cfg.ChatLogDir, "trust.json")
			cfg.SecureSessionStorePath = filepath.Join(cfg.ChatLogDir, "pins.json")
			id, err := identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
			svc, err := create(cfg, id, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(svc.WaitBackground)
			if err := svc.StartupRefusal(); err != nil {
				t.Fatal(err)
			}
			if tc.role == "" && tc.xor {
				// Reopen the profile with its installed inbound journal. Both
				// launches must keep the default XOR role and pass preflight.
				svc.WaitBackground()
				raw, err := os.ReadFile(cfg.SecureSessionStorePath)
				if err != nil {
					t.Fatal(err)
				}
				var pins struct {
					Quota string `json:"inbound_pin_quota"`
				}
				if err := json.Unmarshal(raw, &pins); err != nil || pins.Quota == "" || svc.DHTStats().Role != "xor" {
					t.Fatalf("first launch did not install the XOR journal: %v", err)
				}
				svc, err = create(cfg, id, nil)
				if err != nil {
					t.Fatalf("reopen profile: %v", err)
				}
				t.Cleanup(svc.WaitBackground)
				if err := svc.StartupRefusal(); err != nil {
					t.Fatal(err)
				}
			}
			table := rpc.NewCommandTable()
			rpc.RegisterAllCommands(table, svc, nil, nil, nil)
			if tc.light {
				checkLightDatagramConsole(t, newTestConsoleModal(table))
			}
			request, err := rpc.ParseConsoleInput("getDHTStats")
			if err != nil || request.Name != "getDHTStats" {
				t.Fatalf("console parsed %+v: %v", request, err)
			}
			reply := table.Execute(request)
			var stats domain.DHTStats
			if reply.Error != nil || json.Unmarshal(reply.Data, &stats) != nil || stats.Role == "" ||
				(stats.Role == "xor") != tc.xor || (stats.Role == "light") != tc.light {
				t.Fatalf("getDHTStats: %s (%v)", reply.Data, reply.Error)
			}
			w := svc.HandleLocalFrame(protocol.Frame{Type: "hello", Version: config.ProtocolVersion})
			if w.Type != "welcome" || !slices.Contains(svc.Services(), "messages") ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayResponderV1)) != tc.xor ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayXORRelayV1)) != tc.xor ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayDMV1)) != (tc.xor || tc.light) ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayFindNodeV1)) != (tc.xor || tc.light) {
				t.Fatalf("services %v, capabilities %v", svc.Services(), w.Capabilities)
			}
		})
	}
}

// Android has no HTTP server. The built-in console must show the available
// commands and let a user opt in and return to the default on a live table.
func checkLightDatagramConsole(t *testing.T, modal *consoleModal) {
	t.Helper()
	run := func(input string) string {
		t.Helper()
		out, err := modal.executeCommand(t.Context(), input)
		if err != nil {
			t.Fatalf("%s: %v", input, err)
		}
		return out
	}
	help := run("help")
	for _, name := range []string{"setDatagramPeers", "explainDatagramSupport", "fetchDatagramSummary", "datagramReachable", "explainDatagramRoute", "getDatagramRuntimeState"} {
		if !strings.Contains(help, name) {
			t.Errorf("%s missing from console help", name)
		}
	}
	const peer = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, choice := range []string{"", peer, "off"} {
		if choice != "" {
			run("setDatagramPeers dm " + choice)
		}
		var report struct {
			Enabled  bool
			Families map[string]struct{ Selected bool }
		}
		if err := json.Unmarshal([]byte(run("explainDatagramSupport "+peer)), &report); err != nil {
			t.Fatal(err)
		}
		if dm, ok := report.Families["dm"]; !ok || !report.Enabled || dm.Selected != (choice == peer) {
			t.Fatalf("DM selection after %q: %+v", choice, report)
		}
	}
}
