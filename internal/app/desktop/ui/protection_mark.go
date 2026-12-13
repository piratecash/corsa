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
// encryption layer: an icon and the exact number of layers, in the colour of
// the status line it sits in. See screens `9a`–`9c` of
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
// Every origin is the status line's colour: the mark annotates the message
// the way the ticks and the time do, and a hue of its own made it the
// loudest thing in the bubble. The origin is told apart by the menu's header,
// not by colour. Kept per origin so a value that is not one still draws
// nothing.
func ProtectionMarkColor(origin ProtectionOrigin) (color.NRGBA, bool) {
	switch origin {
	case ProtectionBuiltin, ProtectionCustom:
		return MessageStatusColor(), true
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

// ProtectionMarkIcon draws the mark's icon alone, without the number: the
// message menu's form, whose numbered algorithm lines already count the
// layers. It carries the same phrase for a screen reader as the full mark.
func (k Kit) ProtectionMarkIcon(gtx layout.Context, mark ProtectionMark) layout.Dimensions {
	tint, ok := ProtectionMarkColor(mark.Origin)
	if !ok {
		return layout.Dimensions{}
	}
	dims := k.protectionMarkIcon(gtx, mark.Layers, tint)
	defer clip.Rect{Max: dims.Size}.Push(gtx.Ops).Pop()
	semantic.DescriptionOp(mark.Description).Add(gtx.Ops)
	return dims
}

// protectionMarkIconInkInset is where both icons' ink starts in the 24-unit
// grid they are drawn in: the Material layers glyph and the three-leaf one
// alike begin at x = 3.
const protectionMarkIconInkInset = 3

// ProtectionMarkLeadingInkPx is how far the mark's first ink stands from its
// box's start edge, in pixels, rounded down. A row that has to start its ink
// on an edge, as the message menu's first line does, moves the mark back by
// this much.
func ProtectionMarkLeadingInkPx(gtx layout.Context) int {
	return protectionMarkIconInkInset * gtx.Dp(protectionMarkIconDp) / 24
}

func (k Kit) protectionMarkIcon(gtx layout.Context, layers int, tint color.NRGBA) layout.Dimensions {
	leaves := twoLayerIconLeaves[:]
	if layers > 2 {
		leaves = threeLayerIconLeaves[:]
	}
	return layoutLayerIcon(gtx, leaves, tint, gtx.Dp(protectionMarkIconDp))
}

// twoLayerIconLeaves is the Material layers icon in its own 24-unit grid:
// the rhombus and the chevron band under it.
//
// It is a path here rather than the Material iconvg glyph: widget.Icon
// rasterises through a palette converted to linear light and then shows the
// result as sRGB, which draws any colour but black and white darker than the
// same colour in text — the icon came out visibly dimmer than the number
// beside it. A path is filled with the very colour the number is drawn in.
var twoLayerIconLeaves = [2][]f32.Point{
	{{X: 11.99, Y: 18.54}, {X: 4.62, Y: 12.81}, {X: 3, Y: 14.07}, {X: 12, Y: 21.07}, {X: 21, Y: 14.07}, {X: 19.37, Y: 12.8}},
	{{X: 12, Y: 16}, {X: 19.36, Y: 10.27}, {X: 21, Y: 9}, {X: 12, Y: 2}, {X: 3, Y: 9}, {X: 4.63, Y: 10.27}},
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

// layoutLayerIcon fills leaves, given in the 24-unit grid of the Material
// icons, at side pixels in tint. Both icons of the mark go through it, so
// their colour has one source and is the colour of the number beside them.
func layoutLayerIcon(gtx layout.Context, leaves [][]f32.Point, tint color.NRGBA, side int) layout.Dimensions {
	scale := float32(side) / 24
	var path clip.Path
	path.Begin(gtx.Ops)
	for _, leaf := range leaves {
		path.MoveTo(leaf[0].Mul(scale))
		for _, point := range leaf[1:] {
			path.LineTo(point.Mul(scale))
		}
		path.Close()
	}
	paint.FillShape(gtx.Ops, tint, clip.Outline{Path: path.End()}.Op())
	return layout.Dimensions{Size: image.Pt(side, side)}
}
