package desktop

import (
	"image"
	"strings"
	"testing"
	"time"

	"gioui.org/f32"
	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/io/pointer"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/paint"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/contactlink"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

func TestChatHeaderKeepsIDAtRightEdgeAndOpensContactModal(t *testing.T) {
	const address = "ae47201ce461599cbb1562eb159fcee0075fdcdd"
	peer := domain.PeerIdentityFromWire(address)
	for _, tc := range []struct {
		name      string
		width     int
		compact   bool
		shortened bool
	}{
		{"phone", 320, true, true},
		{"narrow desktop pane", 420, false, true},
		{"desktop screenshot", 519, false, false},
		{"wide single pane", 586, true, false},
		{"wide desktop pane", 660, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newIdentityLayoutTestWindow(t)
			w.prefs = &Preferences{}
			w.snap.ActivePeer = peer
			var router input.Router
			now := time.Now()
			frame := func() layout.Dimensions {
				gtx := layout.Context{
					Ops:         new(op.Ops),
					Source:      router.Source(),
					Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
					Constraints: layout.Constraints{Max: image.Pt(tc.width, 720)},
					Now:         now,
				}
				now = now.Add(time.Millisecond * 16)
				w.resetConversationStateOnPeerChange()
				w.handleActions(gtx)
				header := w.layoutDesktopChatHeader
				if tc.compact {
					header = func(gtx layout.Context) layout.Dimensions { return w.layoutChatHeader(gtx, true) }
				}
				dims := header(gtx)
				if w.identityPanelVisible {
					w.layoutIdentityPanelOverlay(gtx)
				}
				router.Frame(gtx.Ops)
				return dims
			}
			idButton := func() input.SemanticDesc {
				t.Helper()
				want := w.t("chat.show_contact")
				for _, node := range router.AppendSemantics(nil) {
					if node.Desc.Description == want {
						return node.Desc
					}
				}
				t.Fatalf("cannot find %q control", want)
				return input.SemanticDesc{}
			}
			w.prefs.SetAlias(peer, "PC")
			// A route alone must not make the header show a contact
			// online when the sidebar has no proof.
			w.snap.NodeStatus.ReachableIDs = map[domain.PeerIdentity]bool{peer: true}
			w.snap.NodeStatus.Presence = domain.PresenceSet{}
			short := frame()
			checkPresence := func() {
				t.Helper()
				want := w.contactPresenceDescription(now, w.snap.NodeStatus, peer, false)
				for _, node := range router.AppendSemantics(nil) {
					if node.Desc.Description == want {
						return
					}
				}
				t.Fatalf("header missing sidebar presence %q", want)
			}
			checkPresence()
			w.snap.NodeStatus.ReachableIDs = nil
			w.snap.NodeStatus.Presence[peer] = domain.OnlinePresence(domain.PresenceSourceProof)
			frame()
			checkPresence()
			button := idButton()
			wantLabel := "ID: " + address
			if button.Bounds.Max.X != tc.width || button.Label != wantLabel {
				t.Fatalf("ID button = %q at %v, want %q at the right edge (%d)", button.Label, button.Bounds, wantLabel, tc.width)
			}
			inset, divider := 4, 1
			if tc.compact {
				inset, divider = 0, 0
			}
			if button.Bounds.Min.Y != inset || short.Size.Y-button.Bounds.Max.Y-divider != 4 {
				t.Fatalf("ID button at %v must share the first row in header %v", button.Bounds, short.Size)
			}
			if (button.Bounds.Dx() < 200) != tc.shortened || button.Bounds.Dx() <= 44 || button.Bounds.Dy() != 44 {
				t.Fatalf("unexpected ID size %v, compact ID %t", button.Bounds.Size(), tc.shortened)
			}
			var pq image.Rectangle
			for _, node := range router.AppendSemantics(nil) {
				if strings.HasPrefix(node.Desc.Description, "PQ · ") {
					pq = node.Desc.Bounds
				}
			}
			if pq.Dx() < 44 || pq.Max.X+1 != button.Bounds.Min.X || pq.Min.Y != button.Bounds.Min.Y || pq.Max.Y != button.Bounds.Max.Y {
				t.Fatalf("PQ %v and ID %v must be separated by one divider", pq, button.Bounds)
			}
			if tc.compact {
				var backBounds image.Rectangle
				for _, node := range router.AppendSemantics(nil) {
					if node.Desc.Description == w.t("chat.back") {
						backBounds = node.Desc.Bounds
						break
					}
				}
				if backBounds.Size() != image.Pt(44, 44) || backBounds.Max.X > pq.Min.X || backBounds.Min.Y != button.Bounds.Min.Y {
					t.Fatalf("Back %v must be square and on the same row as ID %v", backBounds, button.Bounds)
				}
			}

			w.prefs.SetAlias(peer, strings.Repeat("VeryLongContactName", 12))
			long := frame()
			if long.Size != short.Size || idButton().Bounds != button.Bounds {
				t.Fatalf("long alias changed the header size or ID position")
			}

			tap := func() {
				center := button.Bounds.Min.Add(button.Bounds.Size().Div(2))
				pos := f32.Pt(float32(center.X), float32(center.Y))
				source := pointer.Mouse
				if tc.compact {
					source = pointer.Touch
				}
				router.Queue(pointer.Event{Kind: pointer.Press, Source: source, Buttons: pointer.ButtonPrimary, Position: pos})
				frame()
				router.Queue(pointer.Event{Kind: pointer.Release, Source: source, Position: pos})
				frame()
			}
			tap()
			if !w.identityPanelVisible || w.identityPanelAddress() != peer || w.identityPanelContactLink != "" {
				t.Fatal("click did not open the peer's address-only card")
			}
			if !router.Source().Focused(&w.identityPanelClose) {
				t.Fatal("the contact modal did not take keyboard focus")
			}
			router.Queue(key.Event{Name: key.NameEscape, State: key.Press})
			frame()
			if w.identityPanelVisible {
				t.Fatal("Escape did not close the contact modal")
			}
			frame()
			tap()
			if !w.identityPanelVisible {
				t.Fatal("click did not reopen the contact modal")
			}
			w.snap.ActivePeer = domain.PeerIdentityFromWire("df47201ce461599cbb1562eb159fcee0075fdcdd")
			frame()
			if w.identityPanelVisible || !w.identityPanelPeer.IsZero() {
				t.Fatal("the previous peer's card remained open after switching chats")
			}
			if idButton().Bounds != button.Bounds {
				t.Fatal("changing the address moved the ID button")
			}
		})
	}
}

func TestPeerContactModalCopiesTheCredentialItShows(t *testing.T) {
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	peer := domain.PeerIdentityFromWire(owner.Address)
	link, err := contactlink.Build(owner, domain.NetworkID("testnet"))
	if err != nil {
		t.Fatal(err)
	}
	for _, withKeys := range []bool{false, true} {
		w := newIdentityLayoutTestWindow(t)
		w.snap.ActivePeer = peer
		candidate := ""
		if withKeys {
			candidate = link
		}
		payload, qr, err := peerIdentityPanelPayload(peer, candidate)
		if err != nil || payload != candidate || qr.Src.Size().X == 0 {
			t.Fatalf("credential and QR did not match the selected state (keys=%t): %v", withKeys, err)
		}
		w.showIdentityPanel(&w.chatIdentityButton, peer, payload, qr)
		var router input.Router
		frame := func() {
			gtx := layout.Context{
				Ops:         new(op.Ops),
				Source:      router.Source(),
				Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
				Constraints: layout.Exact(image.Pt(390, 720)),
			}
			w.handleActions(gtx)
			w.layoutIdentityPanelOverlay(gtx)
			router.Frame(gtx.Ops)
		}
		frame()
		var shareRendered bool
		var copyIconRendered bool
		for _, node := range router.AppendSemantics(nil) {
			if node.Desc.Label == w.t("chat.copy_contact_link") {
				shareRendered = true
			}
			if node.Desc.Description == w.t("chat.copy_id") && node.Desc.Bounds.Size() == image.Pt(44, 44) {
				copyIconRendered = true
			}
		}
		if shareRendered != withKeys || copyIconRendered != withKeys {
			t.Fatalf("keys=%t: copy-link action visible=%t, inline copy button visible=%t", withKeys, shareRendered, copyIconRendered)
		}

		w.copyIdentityButton.Click()
		frame()
		if _, got, ok := router.WriteClipboard(); !ok || string(got) != owner.Address {
			t.Fatal("copy ID did not write the peer's address")
		}
		if withKeys {
			w.shareContactButton.Click()
			frame()
			if _, got, ok := router.WriteClipboard(); !ok || string(got) != link {
				t.Fatal("copy link did not write the verified contact link")
			}
		}
	}
}

func TestContactQRUsesWholePixelsPerModule(t *testing.T) {
	// A 252-byte contact uses version 12, plus four white modules per edge.
	const modules = 65 + 2*4
	qr, err := contactLinkQRImage(strings.Repeat("x", 252))
	if err != nil {
		t.Fatal(err)
	}
	if qr.Src.Size() != image.Pt(modules, modules) || qr.Src.Filter != paint.FilterNearest {
		t.Fatal("expected one unfiltered texel per module including the quiet zone")
	}
	w := newIdentityLayoutTestWindow(t)
	w.openIdentityPanel("", qr)
	for _, tc := range []struct {
		density float32
		bounds  image.Point
		pixels  int
	}{
		{1, image.Pt(378, 310), 4},
		{1, image.Pt(256, 310), 3},
		{1.25, image.Pt(450, 302), 4},
		{2, image.Pt(756, 620), 8},
	} {
		gtx := layout.Context{
			Ops: new(op.Ops), Metric: unit.Metric{PxPerDp: tc.density, PxPerSp: tc.density},
			Constraints: layout.Constraints{Max: tc.bounds},
		}
		side := modules * tc.pixels
		if got := w.layoutIdentityQR(gtx, 292).Size; got != image.Pt(side, side) {
			t.Errorf("bounds %v at %gx: QR size %v, want %d px per module", tc.bounds, tc.density, got, tc.pixels)
		}
	}
}

func TestContactPanelMainnetQRAndClipboard(t *testing.T) {
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	peer := domain.PeerIdentityFromWire(owner.Address)
	current, err := contactlink.Build(owner, domain.MainnetID)
	if err != nil {
		t.Fatal(err)
	}
	w := newIdentityLayoutTestWindow(t)
	_, qr, err := peerIdentityPanelPayload(peer, current)
	if err != nil {
		t.Fatal(err)
	}
	w.showIdentityPanel(&w.chatIdentityButton, peer, current, qr)
	var router input.Router
	frame := func() {
		gtx := layout.Context{
			Ops: new(op.Ops), Source: router.Source(),
			Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
			Constraints: layout.Exact(image.Pt(390, 720)),
		}
		w.handleActions(gtx)
		w.layoutIdentityPanelOverlay(gtx)
		router.Frame(gtx.Ops)
	}
	frame()
	w.shareContactButton.Click()
	frame()
	if _, got, ok := router.WriteClipboard(); !ok || string(got) != current || w.identityPanelQRImage.Src != qr.Src {
		t.Fatal("clipboard and QR must use the current mainnet contact")
	}
	w.updatePeerContactLink(peer, "")
	if w.identityPanelContactLink != "" {
		t.Fatal("lost credential remained available")
	}
	w.updatePeerContactLink(peer, current)
	w.closeIdentityPanel()
	w.openIdentityPanel(current, qr)
	if w.identityPanelContactLink != current {
		t.Fatal("own card did not default to mainnet on reopen")
	}
}

func TestChatHeaderIDKeepsBothEnds(t *testing.T) {
	const address = "ae47201ce461599cbb1562eb159fcee0075fdcdd"
	w := newIdentityLayoutTestWindow(t)
	for _, tc := range []struct {
		width int
		scale float32
		want  string
	}{
		{320, 1, address},
		{110, 1, "ae47201c…5fdcdd"},
		{62, 1, "ae47…dcdd"},
		{62, 1.3, "ae4…cdd"},
	} {
		gtx := layout.Context{Ops: new(op.Ops), Metric: unit.Metric{PxPerDp: 1, PxPerSp: tc.scale},
			Constraints: layout.Constraints{Max: image.Pt(tc.width, 44)}}
		label := w.chatHeaderIDLabel(gtx, address)
		if label.Text != tc.want || label.MaxLines != 1 {
			t.Errorf("width %d scale %.1f: ID %q, want %q", tc.width, tc.scale, label.Text, tc.want)
		}
	}
}
