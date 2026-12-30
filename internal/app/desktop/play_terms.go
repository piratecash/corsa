package desktop

import (
	"gioui.org/io/event"
	"gioui.org/layout"
	"gioui.org/op/paint"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
)

// Independent of the app release. Change only when the rules require renewed consent.
const playTermsVersion = "1"

type playTermsDialog struct {
	resume                   func(layout.Context)
	focus                    menuFocusState
	list                     widget.List
	ack, send, cancel, close widget.Clickable
	checked                  bool
	saveFailed               bool
}

func (w *Window) needsPlayTerms() bool {
	return w.googlePlay && (w.prefs == nil || w.prefs.AcceptedPlayTerms != playTermsVersion)
}

// Keep the first action only, even if Send and Enter arrive in the same frame.
func (w *Window) promptPlayTerms(resume func(layout.Context)) {
	if w.playTerms != nil {
		return
	}
	d := &playTermsDialog{resume: resume}
	d.list.Axis = layout.Vertical
	d.focus.open(nil)
	w.playTerms = d
	w.invalidate()
}

func (w *Window) promptComposerTerms() {
	// A deep link, a contact removal or a pending file pick can change the
	// composer even when the controls behind the dialog are disabled.
	peer, recipient := w.snap.ActivePeer, w.recipientEditor.Text()
	body, file, reply := w.messageEditor.Text(), w.attachedFile, w.replyToMsg
	epoch := w.peerForgetEpoch[peer]
	w.promptPlayTerms(func(gtx layout.Context) {
		if w.snap.ActivePeer != peer || w.peerForgetEpoch[peer] != epoch ||
			w.recipientEditor.Text() != recipient || w.messageEditor.Text() != body ||
			w.attachedFile != file || w.replyToMsg != reply {
			return
		}
		w.triggerSend(gtx)
	})
}

func (w *Window) dismissPlayTerms() {
	w.playTerms = nil
	w.invalidate()
}

func (w *Window) handlePlayTerms(gtx layout.Context, d *playTermsDialog) {
	// Focus Cancel first so holding Enter to send cannot accept the terms.
	items := []event.Tag{&d.cancel, &d.ack}
	if d.checked {
		items = append(items, &d.send)
	}
	if d.focus.drive(gtx, append(items, &d.close), menuNavKeys{Tab: true, Arrows: true}) ||
		d.cancel.Clicked(gtx) || d.close.Clicked(gtx) {
		w.dismissPlayTerms()
		return
	}
	wasChecked := d.checked
	for d.ack.Clicked(gtx) {
		d.checked = !d.checked
	}
	// A click queued while disabled must never submit on the frame that
	// checks the box, even for simultaneous touches.
	if !d.send.Clicked(gtx) || !wasChecked || !d.checked {
		return
	}
	if !w.savePlayTerms() {
		d.saveFailed = true
		d.list.Position = layout.Position{}
		w.invalidate()
		return
	}
	w.dismissPlayTerms()
	d.resume(gtx)
}

func (w *Window) savePlayTerms() bool {
	if w.prefs == nil || w.prefs.path == "" {
		return false
	}
	next := *w.prefs
	next.AcceptedPlayTerms = playTermsVersion
	if err := next.Save(); err != nil {
		return false
	}
	w.prefs.AcceptedPlayTerms = playTermsVersion
	return true
}

func (w *Window) layoutPlayTerms(gtx layout.Context) layout.Dimensions {
	d := w.playTerms
	if d == nil {
		return layout.Dimensions{}
	}
	return w.kit().Modal(gtx, ui.Modal{
		Title: w.t("terms.title"), CloseHint: w.t("pq.cancel"), Close: &d.close,
		DismissTag: d, Dismiss: w.dismissPlayTerms,
		CornerRadius: ui.ModalCardRadiusDp, Sizing: ui.ModalSizingContent,
		Content: func(gtx layout.Context) layout.Dimensions {
			body := w.t("terms.body")
			if d.saveFailed {
				body = w.t("terms.error") + "\n\n" + body
			}
			label := material.Body1(w.theme, body)
			label.Color = contextMenuItemColor()
			return material.List(w.theme, &d.list).Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
				return label.Layout(gtx)
			})
		},
		Footer: w.layoutPlayTermsFooter,
	})
}

// Keep consent and both actions reachable while the rules scroll on small screens.
func (w *Window) layoutPlayTermsFooter(gtx layout.Context) layout.Dimensions {
	d := w.playTerms
	ack := func(gtx layout.Context) layout.Dimensions {
		gtx.Constraints.Min.Y = gtx.Dp(44)
		return w.kit().Checkbox(gtx, &d.ack, ui.Checkbox{
			Label: w.t("terms.accept"), Checked: d.checked, Check: w.checkIcon,
		})
	}
	send := func(gtx layout.Context) layout.Dimensions {
		if !d.checked {
			gtx = gtx.Disabled()
			defer paint.PushOpacity(gtx.Ops, ui.DimmedAlpha).Pop()
		}
		return w.kit().ModalActionButton(gtx, &d.send, nil, w.t("terms.send"), d.checked)
	}
	cancel := func(gtx layout.Context) layout.Dimensions {
		return w.kit().ModalActionButton(gtx, &d.cancel, nil, w.t("pq.cancel"), false)
	}
	return w.kit().ModalActionFooter(gtx, func(gtx layout.Context) layout.Dimensions {
		column := layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(6)}
		if gtx.Constraints.Max.X >= gtx.Dp(330) {
			return column.Layout(gtx, layout.Rigid(ack), layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return layout.Flex{Gap: gtx.Dp(8)}.Layout(gtx, layout.Flexed(1, cancel), layout.Flexed(1, send))
			}))
		}
		return column.Layout(gtx, layout.Rigid(ack), layout.Rigid(send), layout.Rigid(cancel))
	})
}
