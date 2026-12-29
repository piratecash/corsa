package desktop

import (
	"image"
	"image/color"

	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/widget"
	"gioui.org/widget/material"

	"github.com/piratecash/corsa/internal/app/desktop/ui"
)

// The PQ trigger lives in the header, not at an arbitrary pointer position.
// Keep the top edge fixed while protection rows arrive or the keyboard hides.
// A short viewport scrolls the card instead of flipping it over the trigger.
func mobileHeaderMenuTop(gtx layout.Context, available int) int {
	top := gtx.Dp(windowPadYDp + 2*chatHeaderInset + ui.SquareIconButtonSideDp + 4)
	return min(top, max(0, available-gtx.Dp(menuMinUsableDp)))
}

func (w *Window) peerAction(gtx layout.Context, btn *widget.Clickable, text string, fg color.NRGBA, glyph menuGlyph) layout.Dimensions {
	if !isMobile {
		return w.contextMenuItem(gtx, btn, text, fg)
	}
	return w.contextMenuItemWithIcon(gtx, btn, text, fg, func(gtx layout.Context) layout.Dimensions {
		return glyph.layout(gtx, 23, fg)
	})
}

func (w *Window) menuRowContent(gtx layout.Context, text string, fg color.NRGBA, icon layout.Widget) layout.Dimensions {
	label := material.Body2(w.theme, text)
	label.Color = fg
	if isMobile {
		label.TextSize = 17
	}
	inset := layout.Inset{Top: 8, Bottom: 8, Left: 12, Right: 12}
	return inset.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
		content := func(gtx layout.Context) layout.Dimensions {
			if icon == nil {
				return inkAlignedLabel(gtx, label)
			}
			title := layout.Flexed(1, func(gtx layout.Context) layout.Dimensions { return inkAlignedLabel(gtx, label) })
			if isMobile {
				return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(14)}.Layout(gtx, layout.Rigid(icon), title)
			}
			return layout.Flex{Alignment: layout.Middle, Gap: gtx.Dp(8)}.Layout(gtx, title, layout.Rigid(icon))
		}
		if isMobile {
			// Gio insets constrain the maximum, but do not subtract padding
			// from the minimum. Budget the vertical padding exactly once.
			minHeight := gtx.Dp(50) - gtx.Dp(inset.Top) - gtx.Dp(inset.Bottom)
			gtx.Constraints.Min.Y = min(gtx.Constraints.Max.Y, max(gtx.Constraints.Min.Y, minHeight))
			return layout.Center.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
				gtx.Constraints.Min.X = gtx.Constraints.Max.X
				return content(gtx)
			})
		}
		return content(gtx)
	})
}

// Give the last 60 dp of the entire row to the menu, including the space
// beside the preview. A finger slipping off the button cannot click the chat.
func (w *Window) contactRowButtons(gtx layout.Context, chat, menu *widget.Clickable, bg color.NRGBA, content layout.Widget) layout.Dimensions {
	if !isMobile {
		return w.kit().Chip(gtx, chat, bg, 9, content)
	}
	return ui.Filled(gtx, bg, 9, func(gtx layout.Context) layout.Dimensions {
		width := min(gtx.Dp(60), gtx.Constraints.Max.X)
		body := gtx
		body.Constraints.Max.X -= width
		body.Constraints.Min.X = body.Constraints.Max.X
		// The content inset adds four points above and below both lines.
		body.Constraints.Min.Y = min(body.Constraints.Max.Y, max(body.Constraints.Min.Y-body.Dp(8), body.Dp(48)))
		row := chat.Layout(body, func(gtx layout.Context) layout.Dimensions {
			semantic.Button.Add(gtx.Ops)
			return content(gtx)
		})
		defer op.Offset(image.Pt(row.Size.X, 0)).Push(gtx.Ops).Pop()
		gtx.Constraints = layout.Exact(image.Pt(width, row.Size.Y))
		dims := menu.Layout(gtx, func(gtx layout.Context) layout.Dimensions {
			semantic.Button.Add(gtx.Ops)
			semantic.DescriptionOp(w.t("context.menu_button_contact")).Add(gtx.Ops)
			center := gtx.Constraints.Max.Div(2)
			if menu.Pressed() || menu.Hovered() || gtx.Focused(menu) {
				r := min(gtx.Dp(21), center.X, center.Y)
				paint.FillShape(gtx.Ops, color.NRGBA{R: 46, G: 63, B: 82, A: 255},
					clip.Ellipse(image.Rect(-r, -r, r, r).Add(center)).Op(gtx.Ops))
			}
			r := gtx.Dp(2)
			for i := -1; i <= 1; i++ {
				dot := image.Rect(-r, -r, r, r).Add(center).Add(image.Pt(i*gtx.Dp(8), 0))
				paint.FillShape(gtx.Ops, color.NRGBA{R: 177, G: 197, B: 220, A: 255}, clip.Ellipse(dot).Op(gtx.Ops))
			}
			return layout.Dimensions{Size: gtx.Constraints.Max}
		})
		w.recordMenuButtonRect(menu, gtx, dims)
		row.Size.X += width
		return row
	})
}
