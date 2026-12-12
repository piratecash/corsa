package ui

import (
	"image"
	"image/color"
	"strconv"

	"gioui.org/f32"
	"gioui.org/io/semantic"
	"gioui.org/layout"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/unit"
	"gioui.org/widget/material"
)

// protection_mark.go is the mark of a message protected by more than one
// encryption layer: an icon and the exact number of layers, in one colour
// that says where the layer list came from. See screens `9a`–`9c` of
// docs/design/CHANGES-pq-protection-mark.md.
//
// What the mark says is decided by the caller. This file draws a count and
// an origin; it does not know what a layer profile is.

// protectionMarkIconDp is the icon's side. It is not taller than a Caption
// line, so the mark never makes the status line grow.
const protectionMarkIconDp = unit.Dp(14)

// ProtectionOrigin is where a message's layer list came from. It starts at
// one so the zero value is not an origin.
type ProtectionOrigin uint8

const (
	// ProtectionBuiltin is a profile from the protocol's own registry.
	ProtectionBuiltin ProtectionOrigin = iota + 1
	// ProtectionCustom is a profile the user put together.
	ProtectionCustom
)

// ProtectionMarkColor is the colour of the mark for origin, and false for a
// value that is not an origin.
//
// Its own tokens rather than a shared purple: the same value elsewhere in
// the window means something else, and changing one must not change the
// other.
func ProtectionMarkColor(origin ProtectionOrigin) (color.NRGBA, bool) {
	switch origin {
	case ProtectionBuiltin:
		return color.NRGBA{R: 0xb4, G: 0x82, B: 0xff, A: 255}, true
	case ProtectionCustom:
		return color.NRGBA{R: 0x40, G: 0xc4, B: 0xc8, A: 255}, true
	default:
		return color.NRGBA{}, false
	}
}

// ProtectionMark is one mark: how many layers, from where, and the sentence
// a screen reader reads for it — the same one the tooltip and the message
// menu show.
type ProtectionMark struct {
	Layers      int
	Origin      ProtectionOrigin
	Description string
}

// ProtectionMark draws the icon and the number beside it, left to right.
// Two layers get the Material layers icon, three and more the three-leaf
// one: a reader tells "more than two" at a glance and reads the exact count
// from the number.
func (k Kit) ProtectionMark(gtx layout.Context, mark ProtectionMark) layout.Dimensions {
	tint, ok := ProtectionMarkColor(mark.Origin)
	if !ok {
		return layout.Dimensions{}
	}
	dims := layout.Flex{Axis: layout.Horizontal, Alignment: layout.Middle}.Layout(gtx,
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			return k.protectionMarkIcon(gtx, mark.Layers, tint)
		}),
		layout.Rigid(func(gtx layout.Context) layout.Dimensions {
			label := material.Caption(k.Theme, strconv.Itoa(mark.Layers))
			label.Color = tint
			label.MaxLines = 1
			return label.Layout(gtx)
		}),
	)
	// One node over the icon and the number: the mark is one thing to a
	// screen reader, however it is reached.
	defer clip.Rect{Max: dims.Size}.Push(gtx.Ops).Pop()
	semantic.DescriptionOp(mark.Description).Add(gtx.Ops)
	return dims
}

func (k Kit) protectionMarkIcon(gtx layout.Context, layers int, tint color.NRGBA) layout.Dimensions {
	if layers > 2 {
		return layoutThreeLayerIcon(gtx, tint, gtx.Dp(protectionMarkIconDp))
	}
	return Icon(gtx, k.LayersIcon, protectionMarkIconDp, tint)
}

// threeLayerIconLeaves is the three-leaf icon in the 24-unit grid of the
// Material icons: a rhombus over two chevron bands, gap 2 and band thickness
// 2 along x = 12, every edge at the slope 5.5/9 of the Material layers icon.
// The band ends are cut parallel to the rhombus' upper faces; 4.636 and
// 19.364 are where the cut meets the band's inner edge.
var threeLayerIconLeaves = [3][]f32.Point{
	{{X: 12, Y: 2}, {X: 21, Y: 7.5}, {X: 12, Y: 13}, {X: 3, Y: 7.5}},
	{{X: 3, Y: 11.5}, {X: 12, Y: 17}, {X: 21, Y: 11.5}, {X: 19.364, Y: 10.5}, {X: 12, Y: 15}, {X: 4.636, Y: 10.5}},
	{{X: 3, Y: 15.5}, {X: 12, Y: 21}, {X: 21, Y: 15.5}, {X: 19.364, Y: 14.5}, {X: 12, Y: 19}, {X: 4.636, Y: 14.5}},
}

// layoutThreeLayerIcon fills the three-leaf icon at side pixels. Material
// has no such glyph, and drawing it as a path keeps it in the same grid and
// at the same weight as the layers icon beside which it is read.
func layoutThreeLayerIcon(gtx layout.Context, tint color.NRGBA, side int) layout.Dimensions {
	scale := float32(side) / 24
	var path clip.Path
	path.Begin(gtx.Ops)
	for _, leaf := range threeLayerIconLeaves {
		path.MoveTo(leaf[0].Mul(scale))
		for _, point := range leaf[1:] {
			path.LineTo(point.Mul(scale))
		}
		path.Close()
	}
	paint.FillShape(gtx.Ops, tint, clip.Outline{Path: path.End()}.Op())
	return layout.Dimensions{Size: image.Pt(side, side)}
}
