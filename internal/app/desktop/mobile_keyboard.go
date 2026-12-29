package desktop

import (
	"image"
	"time"

	"gioui.org/app"
	"gioui.org/io/key"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget"

	"github.com/piratecash/corsa/internal/core/domain"
)

// Installed by open_ios.go. The native controller keeps the drawable full size
// and reports the docked keyboard overlap in points, -1 while hiding, 0 when hidden.
var iosKeyboardState = func() int { return 0 }

func (w *Window) applyKeyboardInset(e app.FrameEvent, state int) app.FrameEvent {
	w.iosKeyboard = state
	if state <= 0 {
		w.returningToList = false
		return e
	}
	// The first list frame can precede UIKit's willHide notification.
	if w.returningToList && e.Now.Before(w.keyboardDismissUntil) {
		return e
	}
	w.returningToList = false
	// iOS points map to Gio dp. The keyboard already covers the home indicator.
	bottom := min(unit.Dp(state), max(0, e.Metric.PxToDp(e.Size.Y)-e.Insets.Top))
	e.Insets.Bottom = max(e.Insets.Bottom, bottom)
	return e
}

func (w *Window) dismissEditorKeyboard(gtx layout.Context) {
	w.keyboardDismissUntil = time.Time{}
	if w.iosKeyboard != 0 {
		// Bound the wait if UIKit interrupts a transition without didHide.
		w.keyboardDismissUntil = gtx.Now.Add(750 * time.Millisecond)
	}
	w.touchKbd.cancelPendingShow()
	w.focusComposerPending, w.composerKeyboardPending = false, false
	gtx.Execute(key.FocusCmd{})
	gtx.Execute(key.SoftKeyboardCmd{Show: false})
}

func (w *Window) backToContactList(gtx layout.Context) {
	if isMobile {
		w.dismissEditorKeyboard(gtx)
		w.returningToList = w.iosKeyboard > 0
		gtx.Execute(op.InvalidateCmd{})
	}
	w.router.DeselectPeer()
}

func (w *Window) openPeerMenuFrom(gtx layout.Context, peer domain.PeerIdentity, pos image.Point, trigger *widget.Clickable) {
	w.openPeerMenu(peer, pos, trigger)
	if !isMobile {
		return
	}
	w.peerMenuWaitUntil = gtx.Now.Add(120 * time.Millisecond)
	w.dismissEditorKeyboard(gtx)
	gtx.Execute(op.InvalidateCmd{})
}

func (w *Window) waitingForKeyboardHide(gtx layout.Context) bool {
	if !w.keyboardDismissUntil.IsZero() {
		if gtx.Now.Before(w.keyboardDismissUntil) && w.iosKeyboard != 0 {
			gtx.Execute(op.InvalidateCmd{At: w.keyboardDismissUntil})
			return true
		}
		w.keyboardDismissUntil = time.Time{}
	}
	return false
}

// A cached protection view must not bypass keyboard dismissal on a repeat visit.
func (w *Window) waitForPeerMenu(gtx layout.Context) bool {
	if w.waitingForKeyboardHide(gtx) {
		return true
	}
	peer := w.contextMenuPeer
	if !w.pq.reading[peer] || w.contactProtectionView(peer) != nil || !gtx.Now.Before(w.peerMenuWaitUntil) {
		return false
	}
	gtx.Execute(op.InvalidateCmd{At: w.peerMenuWaitUntil})
	return true
}
