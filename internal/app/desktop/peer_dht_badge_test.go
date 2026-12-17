package desktop

import (
	"image"
	"testing"

	"gioui.org/io/input"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"github.com/piratecash/corsa/internal/core/service"
)

func TestPeerDHTBadgeFollowsLiveDeclaration(t *testing.T) {
	w := newConsoleModalTestWindow(t)
	c := newConsoleModal(w)
	for _, tc := range []struct {
		name                  string
		connected, advertised bool
		version               string
		want                  bool
	}{
		{"xor relay", true, true, "3.0.76", true},
		{"ordinary peer on same build", true, false, "3.0.76", false},
		{"disconnected relay", false, true, "3.0.76", false},
		{"relay without version", true, true, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := service.PeerHealth{Connected: tc.connected, DHTRelay: tc.advertised, ClientVersion: tc.version, ProtocolVersion: 32}
			var router input.Router
			gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: image.Pt(500, 100)}}
			c.layoutPeerVersion(gtx, peer, &peerCardSelectables{})
			router.Frame(gtx.Ops)
			found := false
			for _, n := range router.AppendSemantics(nil) {
				if n.Desc.Label == "dht" {
					found = true
				}
			}
			if found != tc.want {
				t.Fatalf("dht badge visible = %v, want %v", found, tc.want)
			}
		})
	}
}
