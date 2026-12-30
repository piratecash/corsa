package desktop

import (
	"image"
	"image/color"

	"gioui.org/font"
	"gioui.org/io/event"
	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/text"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
	"github.com/piratecash/corsa/internal/core/domain"
)

// Only the reported contact's public ID goes in the fragment. The support
// page prepares an editable draft locally, before the user chooses to send.
func reportUserURL(language string, peer domain.PeerIdentity) string {
	const support = "https://corsa.chat/support/"
	path := support
	switch language {
	case "ru", "es", "fr":
		path += language + ".html"
	}
	return path + "#report=" + peer.String()
}

func (w *Window) peerMenuReportTag() event.Tag {
	if !isMobile || w.contextMenuPeer.IsZero() || w.client == nil || w.contextMenuPeer == w.client.Address() {
		return nil
	}
	return &w.ctxMenuReport
}

// The flag belongs only to the actions view, never to the editor or confirmations.
func (w *Window) peerMenuHeader(gtx layout.Context) layout.Dimensions {
	details := func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
			layout.Rigid(w.contextMenuHeader), layout.Rigid(w.peerMenuProtectionLines))
	}
	if w.peerMenuReportTag() == nil {
		return details(gtx)
	}
	return layout.Flex{Alignment: layout.Middle}.Layout(gtx,
		layout.Flexed(1, details),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Top: 6, Bottom: 6, Right: 6}.Layout(gtx, w.reportButton)
		}))
}

func (w *Window) reportButton(gtx layout.Context) layout.Dimensions {
	side := min(gtx.Dp(44), gtx.Constraints.Max.X, gtx.Constraints.Max.Y)
	gtx.Constraints = layout.Exact(image.Pt(side, side))
	button := material.ButtonLayoutStyle{
		Button: &w.ctxMenuReport, CornerRadius: 22,
		Background: color.NRGBA{R: 41, G: 53, B: 70, A: 255},
	}
	return button.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		semantic.DescriptionOp(w.t("report.action")).Add(gtx.Ops)
		return menuFlag.layout(gtx, 22, contextMenuItemColor())
	})
}

// Keep the target and both buttons local to one prompt. An activation left
// over from a previous prompt must never open the form for another contact.
type reportConfirmation struct {
	peer           domain.PeerIdentity
	form           *reportForm
	open, cancel   widget.Clickable
	backdrop, card int
	list           layout.List
	focus          menuFocusState
}

func (w *Window) clearReport() {
	if d := w.reportConfirm; d != nil && d.form != nil {
		d.form.stop()
	}
	w.reportConfirm = nil
}

func (w *Window) handleReportConfirmation(gtx layout.Context, openURL func(string)) {
	d := w.reportConfirm
	if d.peer != w.contextMenuPeer || w.peerMenuReportTag() == nil {
		w.clearReport()
		w.peerMenuFocus.reopen()
		w.invalidate()
		return
	}
	if googlePlayBuild && d.form != nil {
		w.handleReportForm(gtx, d)
		return
	}
	if d.cancel.Clicked(gtx) {
		w.escapePeerMenu()
		return
	}
	if d.open.Clicked(gtx) {
		w.closePeerMenu()
		w.invalidate()
		openURL(reportUserURL(w.language, d.peer))
	}
}

func (w *Window) layoutReportConfirmation(gtx layout.Context) layout.Dimensions {
	d := w.reportConfirm
	if googlePlayBuild && d.form != nil {
		return w.layoutReportForm(gtx, d)
	}
	if d.focus.drive(gtx, []event.Tag{&d.cancel, &d.open}, menuNavKeys{Arrows: true, Tab: true}) {
		w.escapePeerMenu()
		return layout.Dimensions{}
	}
	ui.Fill(gtx, color.NRGBA{R: 5, G: 11, B: 19, A: 160})
	w.kit().MenuPopupBackdrop(gtx, &d.backdrop, ui.MenuPopupScrimNone, w.escapePeerMenu)
	if w.reportConfirm == nil {
		return layout.Dimensions{}
	}
	gtx.Constraints.Min = gtx.Constraints.Max
	return layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		width := min(gtx.Dp(306), max(0, gtx.Constraints.Max.X-gtx.Dp(24)))
		gtx.Constraints.Min.X, gtx.Constraints.Max.X = width, width
		record := op.Record(gtx.Ops)
		dims := ui.Filled(gtx, color.NRGBA{R: 28, G: 36, B: 48, A: 255}, 22, func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Top: 10, Bottom: 9, Left: 14, Right: 14}.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return d.list.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
					return w.reportConfirmationRows(gtx, d)
				})
			})
		})
		card := record.Stop()
		ui.SwallowPresses(gtx, &d.card, dims.Size)
		card.Add(gtx.Ops)
		return dims
	})
}

func (w *Window) reportConfirmationRows(gtx layout.Context, d *reportConfirmation) layout.Dimensions {
	title := material.Label(w.theme, 19, w.t("report.title"))
	title.Alignment, title.Font.Weight = text.Middle, font.SemiBold
	body := material.Label(w.theme, 15, w.t("report.body"))
	body.Alignment, body.Color = text.Middle, color.NRGBA{R: 167, G: 186, B: 210, A: 255}
	action := func(btn *widget.Clickable, label string) layout.FlexChild {
		return layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			fill := color.NRGBA{}
			if btn.Pressed() || btn.Hovered() || gtx.Focused(btn) {
				fill = color.NRGBA{R: 149, G: 198, B: 255, A: 19}
			}
			return w.kit().Chip(gtx, btn, fill, 12, func(gtx layout.Context) layout.Dimensions {
				semantic.DescriptionOp(label).Add(gtx.Ops)
				gtx.Constraints.Min = image.Pt(gtx.Constraints.Max.X, gtx.Dp(48))
				return layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
					line := material.Label(w.theme, 17, label)
					line.Alignment, line.Color = text.Middle, color.NRGBA{R: 149, G: 198, B: 255, A: 255}
					if btn == &d.open {
						line.Font.Weight = font.SemiBold
						return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(4)}.Layout(gtx,
							layout.Rigid(line.Layout),
							layout.Rigid(func(gtx layout.Context) layout.Dimensions {
								return menuExternal.layout(gtx, 17, line.Color)
							}))
					}
					return line.Layout(gtx)
				})
			})
		})
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return layout.UniformInset(10).Layout(gtx, title.Layout)
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return layout.Inset{Left: 6, Right: 6, Bottom: 15}.Layout(gtx, body.Layout)
		}),
		layout.Rigid(w.contextMenuSeparator),
		action(&d.open, w.t("report.open")),
		layout.Rigid(w.contextMenuSeparator),
		action(&d.cancel, w.t("pq.cancel")))
}
