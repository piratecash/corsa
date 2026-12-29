package desktop

import (
	"image"
	"testing"
	"time"

	"gioui.org/app"
	"gioui.org/io/input"
	"gioui.org/io/key"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget"
	"github.com/piratecash/corsa/internal/core/domain"
)

func TestIOSKeyboardInsetAndBack(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	e := app.FrameEvent{Size: image.Pt(1179, 2556), Metric: unit.Metric{PxPerDp: 3, PxPerSp: 3}, Insets: app.Insets{Top: 59, Bottom: 34}, Now: time.Now()}
	check := func(keyboard, height int) {
		t.Helper()
		f := w.applyKeyboardInset(e, keyboard)
		gtx := newWindowContext(new(op.Ops), f)
		if f.Size != e.Size || gtx.Constraints.Max != image.Pt(1179, height*3) {
			t.Fatalf("keyboard %d: surface %v, content %v", keyboard, f.Size, gtx.Constraints.Max)
		}
	}
	check(0, 759)
	check(336, 457)
	check(336, 457)
	if isMobile {
		w.focusComposerPending, w.composerKeyboardPending = true, true
		w.backToContactList(layout.Context{Now: e.Now, Ops: new(op.Ops)})
		if w.focusComposerPending || w.composerKeyboardPending {
			t.Fatal("back left keyboard pending")
		}
		check(336, 759)
	}
	check(-1, 759)
	check(0, 759)
	check(336, 457)
}

func TestMobileIdentitySearchKeepsContactRows(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	w := chatLayoutWindow(t)
	w.client = newBlockedChatTestWindow(t).client
	w.snap.ActivePeer = domain.PeerIdentity{}
	w.paneCompact = true
	var rt input.Router
	ops := new(op.Ops)
	e := app.FrameEvent{Size: image.Pt(440, 956), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Insets: app.Insets{Top: 60, Bottom: 34}, Now: time.Now()}
	frame := func(height int, focus bool) image.Rectangle {
		e.Now = e.Now.Add(time.Second / 60)
		e.Source = rt.Source()
		gtx := newWindowContext(ops, w.applyKeyboardInset(e, height))
		if !w.identityPanelVisible {
			w.identityPanelFocus.restoreOnClose(gtx, &w.myIdentityButton)
		}
		if focus {
			gtx.Execute(key.FocusCmd{Tag: &w.identitySearchEditor})
		}
		bg := gtx
		if w.identityPanelVisible {
			bg = gtx.Disabled()
		}
		w.layoutMain(bg)
		if w.identityPanelVisible {
			w.layoutIdentityPanelOverlay(gtx)
		}
		rt.Frame(ops)
		for _, node := range rt.AppendSemantics(nil) {
			if node.Desc.Description == w.t("context.menu_button_contact") {
				return node.Desc.Bounds
			}
		}
		return image.Rectangle{}
	}
	first := frame(0, false)
	if first.Empty() {
		t.Fatal("missing contact")
	}
	w.openIdentityPanel("", widget.Image{})
	frame(0, false)
	w.closeIdentityPanel()
	frame(0, false)
	for _, height := range []int{0, 320, 320, -1, 0} {
		if got := frame(height, height == 0); got != first {
			t.Fatalf("first row moved with keyboard %d: %v vs %v", height, got, first)
		}
	}
}
