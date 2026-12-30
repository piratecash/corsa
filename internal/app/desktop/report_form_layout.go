package desktop

import (
	"fmt"
	"image"
	"image/color"

	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/paint"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
)

func (w *Window) layoutReportForm(gtx layout.Context, d *reportConfirmation) layout.Dimensions {
	closeForm := func() {
		w.closePeerMenu()
		w.invalidate()
	}
	return w.kit().Modal(gtx, ui.Modal{
		Title: w.t("report.action"), CloseHint: w.t("report.close"), Close: &d.form.close,
		DismissTag: &d.backdrop, Dismiss: closeForm, Compact: w.isCompactLayout(gtx),
		CornerRadius: ui.ModalCardRadiusDp, Sizing: ui.ModalSizingContent,
		Content: func(gtx layout.Context) layout.Dimensions {
			return layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(12)}.Layout(gtx,
				layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
					return d.list.Layout(gtx, 1, func(gtx layout.Context, _ int) layout.Dimensions {
						return w.reportContent(gtx, d)
					})
				}),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return w.reportActions(gtx, d)
				}))
		},
	})
}

func (w *Window) reportContent(gtx layout.Context, d *reportConfirmation) layout.Dimensions {
	f := d.form
	column := layout.Flex{Axis: layout.Vertical, Gap: gtx.Dp(12)}
	if f.sent {
		return material.Body1(w.theme, w.t(f.status)).Layout(gtx)
	}
	var rows []layout.FlexChild
	if f.status != "" {
		label := material.Body2(w.theme, w.t(f.status))
		if f.pending == nil {
			label.Color = pqWaitingColor()
		}
		rows = append(rows, layout.Rigid(label.Layout))
	}
	if f.verifying {
		if f.challenge != nil {
			rows = append(rows,
				layout.Rigid(func(gtx layout.Context) layout.Dimensions {
					return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(12)}.Layout(gtx,
						layout.Rigid(func(gtx layout.Context) layout.Dimensions {
							gtx.Constraints = layout.Exact(image.Pt(gtx.Dp(64), gtx.Dp(64)))
							return widget.Image{Src: f.sample, Fit: widget.Contain}.Layout(gtx)
						}),
						layout.Flexed(1, material.Body2(w.theme, w.t("report.hint")).Layout))
				}),
				layout.Rigid(func(gtx layout.Context) layout.Dimensions { return w.reportBoard(gtx, f) }))
		}
		if f.pending == nil {
			rows = append(rows, layout.Rigid(func(gtx layout.Context) layout.Dimensions {
				return w.kit().ModalActionButton(gtx, &f.refresh, nil, w.t("report.refresh"), f.challenge == nil)
			}))
		}
		return column.Layout(gtx, rows...)
	}

	peer := material.Caption(w.theme, "ID  "+d.peer.String())
	peer.Color = contextMenuItemColor()
	privacy := material.Body2(w.theme, w.t("report.privacy"))
	privacy.Color = contextMenuItemColor()
	rows = append(rows,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions { return peer.Layout(leftToRight(gtx)) }),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.reportEditor(gtx, &f.reason, "report.reason")
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			count := reportLength(f.reason.Text())
			label := material.Caption(w.theme, fmt.Sprintf("%d / %d", count, reportReasonLimit))
			if !validReportReason(f.reason.Text()) && count <= reportReasonLimit {
				label.Text = w.t("report.minimum")
				return label.Layout(gtx)
			}
			if count > reportReasonLimit {
				label.Color = pqWaitingColor()
			}
			return label.Layout(leftToRight(gtx))
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return w.reportEditor(gtx, &f.email, "report.email")
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			key := "report.attach"
			if f.attachment != nil {
				key = "report.remove"
			}
			if f.picking != nil {
				gtx = gtx.Disabled()
			}
			return w.kit().ModalActionButton(gtx, &f.attach, nil, w.t(key), false)
		}),
		layout.Rigid(privacy.Layout))
	return column.Layout(gtx, rows...)
}

func (w *Window) reportEditor(gtx layout.Context, editor *widget.Editor, hint string) layout.Dimensions {
	if editor.SingleLine {
		gtx = leftToRight(gtx)
		gtx.Constraints.Min.Y = gtx.Dp(46)
	} else {
		gtx.Constraints.Min.Y, gtx.Constraints.Max.Y = gtx.Dp(100), gtx.Dp(140)
	}
	gtx.Constraints.Min.X = gtx.Constraints.Max.X
	return ui.Filled(gtx, color.NRGBA{R: 15, G: 23, B: 34, A: 255}, 10, func(gtx layout.Context) layout.Dimensions {
		return layout.UniformInset(12).Layout(gtx, material.Editor(w.theme, editor, w.t(hint)).Layout)
	})
}

func (w *Window) reportActions(gtx layout.Context, d *reportConfirmation) layout.Dimensions {
	f := d.form
	if f.sent {
		return w.kit().ModalActionButton(gtx, &d.cancel, nil, w.t("report.close"), true)
	}
	back, next, action := "pq.cancel", "report.next", &d.open
	enabled := f.canAdvance()
	if f.verifying {
		back, next, action = "chat.back", "terms.send", &f.send
		enabled = f.challenge != nil && f.selected != (reportTiles{})
	}
	buttons := func(gtx layout.Context) layout.Dimensions {
		return layout.Flex{Gap: gtx.Dp(8)}.Layout(gtx,
			layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
				return w.kit().ModalActionButton(gtx, &d.cancel, nil, w.t(back), false)
			}),
			layout.Flexed(1, func(gtx layout.Context) layout.Dimensions {
				if !enabled {
					gtx = gtx.Disabled()
					defer paint.PushOpacity(gtx.Ops, ui.DimmedAlpha).Pop()
				}
				return w.kit().ModalActionButton(gtx, action, nil, w.t(next), enabled)
			}))
	}
	if f.challenge == nil || !f.offerBlock {
		return buttons(gtx)
	}
	return layout.Flex{Axis: layout.Vertical}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			gtx.Constraints.Min.Y = gtx.Dp(44)
			return w.kit().Checkbox(gtx, &f.blockToggle, ui.Checkbox{
				Label: w.t("report.block"), Checked: f.block, Check: w.checkIcon,
			})
		}),
		layout.Rigid(buttons))
}

// The API numbers tiles left to right, including in an Arabic interface.
// Draw the supplied grid once and overlay twelve independent hit areas.
func (w *Window) reportBoard(gtx layout.Context, f *reportForm) layout.Dimensions {
	gtx = leftToRight(gtx)
	side := min(gtx.Constraints.Max.X/reportColumns, gtx.Dp(96))
	if side <= 0 {
		return layout.Dimensions{}
	}
	size := image.Pt(reportColumns*side, reportRows*side)
	gtx.Constraints = layout.Exact(size)
	widget.Image{Src: f.grid, Fit: widget.Fill}.Layout(gtx)
	gtx.Constraints = layout.Exact(image.Pt(side, side))
	for i := range f.tiles {
		offset := op.Offset(image.Pt(i%reportColumns*side, i/reportColumns*side)).Push(gtx.Ops)
		f.tiles[i].Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			semantic.CheckBox.Add(gtx.Ops)
			semantic.LabelOp(w.t("report.tile", i+1)).Add(gtx.Ops)
			semantic.SelectedOp(f.selected[i]).Add(gtx.Ops)
			border := widget.Border{Width: 1, Color: color.NRGBA{A: 100}}
			if f.selected[i] {
				border.Width, border.Color = 4, color.NRGBA{R: 20, G: 126, B: 255, A: 255}
				ui.Fill(gtx, color.NRGBA{R: 20, G: 126, B: 255, A: 50})
			}
			return border.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				return layout.Dimensions{Size: gtx.Constraints.Max}
			})
		})
		offset.Pop()
	}
	return layout.Dimensions{Size: size}
}
