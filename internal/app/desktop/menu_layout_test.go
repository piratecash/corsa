package desktop

import (
	"image"
	"testing"
	"time"

	"gioui.org/f32"
	"gioui.org/io/input"
	"gioui.org/io/pointer"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"

	"github.com/piratecash/corsa/internal/core/service"
)

func TestPQFirstOpen(t *testing.T) {
	w := newBlockedChatTestWindow(t)
	w.pq.ensure()
	peer := w.snap.ActivePeer
	w.contextMenuPeer = peer
	w.pq.reading[peer] = true
	gtx := layout.Context{Now: time.Now(), Ops: new(op.Ops)}
	w.peerMenuWaitUntil = gtx.Now.Add(120 * time.Millisecond)
	if !w.waitForPeerMenu(gtx) {
		t.Fatal("first frame should wait for the pending PQ rows")
	}
	w.pq.views[peer] = service.ContactProtectionView{KeyVerified: true}
	if w.waitForPeerMenu(gtx) {
		t.Fatal("a cached view should draw immediately")
	}
	delete(w.pq.views, peer)
	gtx.Now = w.peerMenuWaitUntil
	if w.waitForPeerMenu(gtx) {
		t.Fatal("lookup stalled past the UI deadline")
	}
}

func TestMobileContactMenu(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	w := newBlockedChatTestWindow(t)
	w.contextMenuPeer = w.snap.ActivePeer
	w.pq.ensure()
	w.pq.views[w.contextMenuPeer] = service.ContactProtectionView{KeyVerified: true}
	w.ctxMenuList.Axis = layout.Vertical
	for _, lang := range supportedLanguages {
		w.language = lang.Code
		gtx := layout.Context{Ops: new(op.Ops), Metric: unit.Metric{PxPerDp: 3, PxPerSp: 3}}
		for _, height := range []int{360, 850} {
			top := mobileHeaderMenuTop(gtx, gtx.Dp(unit.Dp(height)))
			if top != gtx.Dp(60) {
				t.Fatalf("menu moved to %d", top)
			}
			width := msgOverlayWidth(gtx, gtx.Dp(316), gtx.Dp(320))
			gtx.Constraints = layout.Constraints{Min: image.Pt(width, 0), Max: image.Pt(width, height*3-top)}
			dims := w.contextMenuCard(gtx)
			if dims.Size.X != width || dims.Size.Y > gtx.Constraints.Max.Y {
				t.Fatalf("%s: card %v outside viewport", lang.Code, dims.Size)
			}
			items := w.peerMenuItems()
			if len(items) < 6 || items[0] != &w.ctxMenuReport || items[1] != &w.ctxMenuAlias {
				t.Fatal("the report flag must precede the action list")
			}
			if len(w.ctxMenuScroll.rows) != len(items) {
				t.Fatal("focus list and menu differ")
			}
			rows := w.ctxMenuScroll.rows
			last := len(rows) - 1
			if rows[last-2].tag != &w.ctxMenuBlock || rows[last-1].tag != &w.ctxMenuDelete || rows[last].tag != &w.ctxMenuClearChat {
				t.Fatal("block and delete actions are out of order")
			}
			gap := func(i int) int { return rows[i].top - rows[i-1].bot }
			if gap(last-2) <= gap(last) || gap(last-1) <= gap(last) || gap(last) > gtx.Dp(2) {
				t.Fatal("only the block action should have dividers on both sides")
			}
			for i, row := range w.ctxMenuScroll.rows {
				if row.tag != items[i] || row.bot-row.top < gtx.Dp(48) {
					t.Fatalf("%s: row %d has wrong focus order or size %d", lang.Code, i, row.bot-row.top)
				}
			}
		}
	}
}

func TestMobileReportFlag(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	w := newBlockedChatTestWindow(t)
	w.contextMenuPeer = w.snap.ActivePeer
	w.prefs.SetAlias(w.contextMenuPeer, "Long contact name that wraps onto another line")
	var router input.Router
	gtx := layout.Context{Ops: new(op.Ops), Source: router.Source(), Now: time.Now(),
		Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: image.Pt(290, 300)}}
	w.peerMenuHeader(gtx)
	router.Frame(gtx.Ops)
	var flag image.Rectangle
	for _, node := range router.AppendSemantics(nil) {
		if node.Desc.Description == w.t("report.action") {
			flag = node.Desc.Bounds
		}
	}
	if flag.Size() != image.Pt(44, 44) || flag.Max.X != 290-6 {
		t.Fatalf("unexpected report button bounds %v", flag)
	}
	at := f32.Pt(float32(flag.Min.X+22), float32(flag.Min.Y+22))
	router.Queue(pointer.Event{Source: pointer.Touch, Kind: pointer.Press, Position: at},
		pointer.Event{Source: pointer.Touch, Kind: pointer.Release, Position: at})
	gtx.Source = router.Source()
	if !w.ctxMenuReport.Clicked(gtx) {
		t.Fatal("tapping the flag did not trigger report")
	}
}

func TestMobileContactDotsEdges(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	real := newBlockedChatTestWindow(t)
	for _, pt := range []image.Point{{301, 1}, {358, 1}, {301, 54}, {358, 54}, {330, 28}, {298, 28}} {
		h := newContactRowHarness(t, real.snap.ActivePeer)
		h.w.client, h.w.prefs = real.client, real.prefs
		h.w.paneCompact = true
		h.w.iosKeyboard = 310
		h.frame()
		h.tap(pt)
		menu := pt.X >= 300
		if (h.w.contextMenuPeer == h.peer) != menu || (h.w.router.ActivePeer() == h.peer) == menu {
			t.Fatalf("tap %v: menu=%v chat=%v", pt, h.w.contextMenuPeer, h.w.router.ActivePeer())
		}
		if menu && (h.w.focusComposerPending || !h.w.waitForPeerMenu(layout.Context{Now: h.now, Ops: new(op.Ops)})) {
			t.Fatal("dots must dismiss search and wait for keyboardDidHide")
		}
	}
}

func TestMobileShieldRepeatOpen(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	w := chatLayoutWindow(t)
	w.client = newBlockedChatTestWindow(t).client
	w.ctxMenuList.Axis = layout.Vertical
	var rt input.Router
	gtx := layout.Context{Now: time.Now(), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Ops: new(op.Ops)}
	frame := func(keyboard int, elapsed time.Duration) image.Rectangle {
		gtx.Reset()
		gtx.Now = gtx.Now.Add(elapsed)
		gtx.Source = rt.Source()
		w.iosKeyboard = keyboard
		gtx.Constraints = layout.Constraints{Max: image.Pt(393, 760-max(0, keyboard))}
		if w.contextMenuPeer.IsZero() {
			w.layoutChatHeader(gtx, true)
		} else {
			w.layoutContextMenuOverlay(gtx)
		}
		rt.Frame(gtx.Ops)
		for _, node := range rt.AppendSemantics(nil) {
			if node.Desc.Description == w.t("report.action") {
				return node.Desc.Bounds
			}
		}
		return image.Rectangle{}
	}
	for i := 0; i < 3; i++ {
		frame(320, time.Millisecond)
		w.chatProtectionButton.Click()
		frame(320, time.Millisecond)
		if w.contextMenuPeer != w.snap.ActivePeer {
			t.Fatal("shield did not open the menu")
		}
		if !frame(320, 16*time.Millisecond).Empty() || !frame(-1, 180*time.Millisecond).Empty() {
			t.Fatal("menu shown before keyboardDidHide")
		}
		first := frame(0, 100*time.Millisecond)
		if first.Empty() || frame(0, 16*time.Millisecond) != first {
			t.Fatal("menu moved after opening")
		}
		w.closePeerMenu()
	}
	frame(0, time.Millisecond)
	w.chatProtectionButton.Click()
	frame(0, time.Millisecond)
	if frame(0, time.Millisecond).Empty() {
		t.Fatal("hidden keyboard introduced a delay")
	}
}

func TestMobileReportConfirmation(t *testing.T) {
	if !isMobile {
		t.Skip("mobile layout")
	}
	w := newBlockedChatTestWindow(t)
	peer := w.snap.ActivePeer
	w.ctxMenuList.Axis = layout.Vertical
	w.openPeerMenu(peer, image.Pt(102, 80), &w.chatProtectionButton)
	var rt input.Router
	var opened []string
	browse := func(url string) { opened = append(opened, url) }
	for _, confirm := range []bool{false, true} {
		gtx := layout.Context{Now: time.Now(), Ops: new(op.Ops), Source: rt.Source(), Metric: unit.Metric{PxPerDp: 1, PxPerSp: 1}, Constraints: layout.Constraints{Max: image.Pt(390, 765)}}
		w.ctxMenuReport.Click()
		w.handleContextMenuActions(gtx)
		if w.reportConfirm == nil {
			t.Fatal("missing confirmation")
		}
		w.layoutContextMenuOverlay(gtx)
		rt.Frame(gtx.Ops)
		if googlePlayBuild {
			if w.reportConfirm.form == nil {
				t.Fatal("missing in-app report form")
			}
			if !rt.Source().Focused(&w.reportConfirm.form.reason) {
				t.Fatal("opening report did not focus the description")
			}
			w.reportConfirm.cancel.Click()
			w.handleReportConfirmation(gtx, browse)
			if w.reportConfirm != nil || len(opened) != 0 {
				t.Fatal("cancel should leave the form without opening a browser")
			}
			return
		}
		label := w.t("pq.cancel")
		if confirm {
			label = w.t("report.open")
		}
		var rect image.Rectangle
		for _, node := range rt.AppendSemantics(nil) {
			if node.Desc.Description == label {
				rect = node.Desc.Bounds
			}
		}
		if rect.Empty() {
			t.Fatalf("missing action %q", label)
		}
		center := rect.Min.Add(rect.Size().Div(2))
		pt := f32.Pt(float32(center.X), float32(center.Y))
		rt.Queue(pointer.Event{Source: pointer.Touch, Kind: pointer.Press, Position: pt}, pointer.Event{Source: pointer.Touch, Kind: pointer.Release, Position: pt})
		gtx.Source = rt.Source()
		w.handleReportConfirmation(gtx, browse)
		if w.reportConfirm != nil {
			t.Fatalf("tap on %q did not close dialog", label)
		}
		if !confirm && (len(opened) != 0 || w.contextMenuPeer != peer) {
			t.Fatal("cancel must keep the menu without opening the website")
		}
	}
	if len(opened) != 1 || opened[0] != reportUserURL(w.language, peer) || !w.contextMenuPeer.IsZero() {
		t.Fatalf("unexpected report outcome: %v", opened)
	}
}
