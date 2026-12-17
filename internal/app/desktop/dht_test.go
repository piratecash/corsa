package desktop

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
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
		name, role                            string
		kind                                  config.NodeType
		mobile, reject, responder, xor, light bool
	}{
		{name: "default", kind: config.NodeTypeFull, responder: true, xor: true},
		{name: "client default", kind: config.NodeTypeClient, light: true},
		{name: "client off", role: "off", kind: config.NodeTypeClient},
		{name: "android default", kind: config.NodeTypeClient, mobile: true, light: true},
		{name: "off", role: "off", kind: config.NodeTypeFull},
		{name: "responder", role: "responder", kind: config.NodeTypeFull, responder: true},
		{name: "fallback", role: " XOR ", kind: config.NodeTypeFull, responder: true, xor: true},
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
			cfg := configtest.WithTempDataDirs(t, config.Node{Type: tc.kind, ListenAddress: "127.0.0.1:0"})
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
			request, err := rpc.ParseConsoleInput("getDHTStats")
			if err != nil || request.Name != "getDHTStats" {
				t.Fatalf("console parsed %+v: %v", request, err)
			}
			reply := table.Execute(request)
			var stats domain.DHTStats
			if reply.Error != nil || json.Unmarshal(reply.Data, &stats) != nil || stats.Role == "" ||
				(stats.Role == "xor") != tc.xor || (stats.Role == "light") != tc.light || (stats.Role == "off") != (!tc.responder && !tc.light) {
				t.Fatalf("getDHTStats: %s (%v)", reply.Data, reply.Error)
			}
			w := svc.HandleLocalFrame(protocol.Frame{Type: "hello", Version: config.ProtocolVersion})
			if w.Type != "welcome" || !slices.Contains(svc.Services(), "messages") ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayResponderV1)) != tc.responder ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayXORRelayV1)) != tc.xor ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayDMV1)) != (tc.xor || tc.light) ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayFindNodeV1)) != (tc.responder || tc.light) {
				t.Fatalf("services %v, capabilities %v", svc.Services(), w.Capabilities)
			}
		})
	}
}
