package desktop

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/config/configtest"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestDesktopDHTRole(t *testing.T) {
	for _, tc := range []struct {
		name, role                     string
		kind                           config.NodeType
		mobile, reject, responder, xor bool
	}{
		{name: "default", kind: config.NodeTypeFull},
		{name: "off", role: "off", kind: config.NodeTypeFull},
		{name: "responder", role: "responder", kind: config.NodeTypeFull, responder: true},
		{name: "fallback", role: " XOR ", kind: config.NodeTypeFull, responder: true, xor: true},
		{name: "client", role: "xor", kind: config.NodeTypeClient, reject: true},
		{name: "android", role: "xor", kind: config.NodeTypeClient, mobile: true},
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
			w := svc.HandleLocalFrame(protocol.Frame{Type: "hello", Version: config.ProtocolVersion})
			if w.Type != "welcome" || !slices.Contains(svc.Services(), "messages") ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayResponderV1)) != tc.responder ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayXORRelayV1)) != tc.xor ||
				slices.Contains(w.Capabilities, string(domain.CapOverlayDMV1)) != tc.xor {
				t.Fatalf("services %v, capabilities %v", svc.Services(), w.Capabilities)
			}
		})
	}
}
