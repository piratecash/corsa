package desktop

import (
	"image"
	"math"

	"gioui.org/io/system"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/text"
	"gioui.org/widget/material"
	"golang.org/x/image/math/fixed"
)

// ink_alignment.go puts the first ink of a menu row on the row's start edge
// rather than the first pixel of its box. A glyph is drawn some way into its
// advance — its side bearing — and an icon some way into its grid, and each
// by a different amount, so rows whose boxes share an edge still read as a
// ragged margin. The menu's rows are short and stacked, which is exactly
// where a pixel or two of drift is seen.

// leadingInkPx is how far label's first glyph starts its ink from the start
// of its box, in pixels, rounded down so the ink never moves past the edge.
// Zero for an empty label or a first glyph that draws nothing.
func leadingInkPx(gtx layout.Context, label material.LabelStyle) int {
	if label.Text == "" || label.Shaper == nil {
		return 0
	}
	label.Shaper.LayoutString(text.Parameters{
		Font:     label.Font,
		PxPerEm:  fixed.I(gtx.Sp(label.TextSize)),
		MaxLines: 1,
		MaxWidth: math.MaxInt32 / 4,
		Locale:   gtx.Locale,
	}, label.Text)
	glyph, ok := label.Shaper.NextGlyph()
	if !ok || glyph.Bounds.Empty() {
		return 0
	}
	return max(0, (glyph.X + glyph.Bounds.Min.X).Floor())
}

// inkAligned lays content out moved toward the start edge by inset pixels,
// and gives it inset more room, so a line that fitted in the box before
// still fits once it starts earlier. Left to right only: the inset is
// measured from a left edge, and a right-to-left row's first ink is at its
// other end.
func inkAligned(gtx layout.Context, inset int, content layout.Widget) layout.Dimensions {
	if inset <= 0 || gtx.Locale.Direction.Progression() != system.FromOrigin {
		return content(gtx)
	}
	gtx.Constraints.Max.X += inset
	shift := op.Offset(image.Pt(-inset, 0)).Push(gtx.Ops)
	dims := content(gtx)
	shift.Pop()
	dims.Size.X = max(gtx.Constraints.Min.X, dims.Size.X-inset)
	return dims
}

// inkAlignedLabel is label with its first ink on the start edge.
func inkAlignedLabel(gtx layout.Context, label material.LabelStyle) layout.Dimensions {
	return inkAligned(gtx, leadingInkPx(gtx, label), label.Layout)
}
