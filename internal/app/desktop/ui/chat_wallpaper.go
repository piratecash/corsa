package ui

import (
	"image"
	"image/color"
	"math"

	"gioui.org/f32"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
)

// Temper the line art behind the contact name and small status text
// without interrupting the wallpaper at the header boundary.
func ChatHeaderBackdrop(gtx layout.Context, header layout.Widget) layout.Dimensions {
	return Filled(gtx, color.NRGBA{R: 8, G: 14, B: 24, A: 166}, 0, header)
}

// ChatWallpaper covers the whole chat pane, including its fixed controls.
func ChatWallpaper(gtx layout.Context) layout.Dimensions {
	size := gtx.Constraints.Min
	if size.X <= 0 || size.Y <= 0 {
		return layout.Dimensions{}
	}
	defer clip.Rect{Max: size}.Push(gtx.Ops).Pop()
	// A shallow dark gradient produces visible bands across wide chat panes.
	paint.Fill(gtx.Ops, color.NRGBA{R: 16, G: 26, B: 40, A: 255})

	tile := op.Record(gtx.Ops)
	drawChatPattern(gtx.Ops)
	call := tile.Stop()
	scale := gtx.Metric.PxPerDp
	if scale <= 0 {
		scale = 1
	}
	defer op.Affine(f32.Affine2D{}.Scale(f32.Point{}, f32.Pt(scale, scale))).Push(gtx.Ops).Pop()
	const width, height = 412, 326
	for y := 0; float32(y)*scale < float32(size.Y); y += height {
		for x := -(y / height % 2) * (width / 2); float32(x)*scale < float32(size.X); x += width {
			offset := op.Offset(image.Pt(x, y)).Push(gtx.Ops)
			call.Add(gtx.Ops)
			offset.Pop()
		}
	}
	return layout.Dimensions{Size: size}
}

// A staggered tile in dp. Batch the routes, symbols and signal points into
// three strokes so the cost doesn't grow with the number of messages.
func drawChatPattern(ops *op.Ops) {
	var p clip.Path
	pt := f32.Pt
	path := func(x, y float32, points ...f32.Point) {
		p.MoveTo(pt(x, y))
		for _, point := range points {
			p.LineTo(point)
		}
	}
	ring := func(x, y, r float32) {
		p.MoveTo(pt(x+r, y))
		p.ArcTo(pt(x, y), pt(x, y), 2*math.Pi)
		p.Close()
	}
	stroke := func(width float32, tint color.NRGBA) {
		paint.FillShape(ops, tint, clip.Stroke{Path: p.End(), Width: width}.Op())
	}

	p.Begin(ops)
	path(14, 101, pt(47, 101), pt(64, 84), pt(89, 84))
	path(57, 101, pt(68, 90), pt(79, 90))
	path(245, 44, pt(273, 44), pt(295, 22), pt(321, 22))
	path(274, 50, pt(298, 26))
	path(87, 264, pt(111, 264), pt(131, 244), pt(159, 244))
	path(106, 270, pt(116, 270), pt(136, 250))
	path(291, 176, pt(314, 153), pt(342, 153), pt(355, 140))
	p.MoveTo(pt(26, 214))
	p.CubeTo(pt(36, 172), pt(113, 225), pt(110, 165))
	p.MoveTo(pt(188, 80))
	p.CubeTo(pt(138, 84), pt(149, 143), pt(201, 144))
	p.MoveTo(pt(236, 294))
	p.CubeTo(pt(231, 233), pt(311, 269), pt(308, 218))
	stroke(1, color.NRGBA{R: 26, G: 46, B: 61, A: 255})

	p.Begin(ops)
	// Sealed envelope and a packet in transit.
	path(21, 37, pt(52, 29), pt(58, 51), pt(27, 59))
	p.Close()
	path(21, 37, pt(41, 46), pt(52, 29))
	path(27, 59, pt(35, 44))
	path(58, 51, pt(44, 42))
	path(208, 93, pt(221, 85), pt(234, 93), pt(234, 109), pt(221, 117), pt(208, 109))
	p.Close()
	path(208, 93, pt(221, 101), pt(234, 93))
	path(221, 101, pt(221, 117))
	path(215, 89, pt(228, 97), pt(228, 102))
	path(190, 100, pt(201, 100))
	path(195, 106, pt(201, 106))
	// Key.
	ring(121, 31, 10)
	ring(118, 28, 2)
	path(131, 34, pt(149, 45), pt(146, 50), pt(141, 47), pt(139, 51), pt(126, 40))
	// Relay peers.
	for _, d := range []f32.Point{{X: 0, Y: 0}, {X: 231, Y: 158}} {
		for _, v := range []f32.Point{pt(99, 133), pt(125, 113), pt(133, 143)} {
			ring(v.X+d.X, v.Y+d.Y, 5)
		}
		path(103+d.X, 130+d.Y, pt(121, 116).Add(d))
		path(127+d.X, 118+d.Y, pt(132, 138).Add(d))
		path(104+d.X, 134+d.Y, pt(128, 142).Add(d))
	}
	// A signed shield.
	path(182, 185, pt(199, 180), pt(212, 189))
	p.QuadTo(pt(205, 209), pt(191, 214))
	p.QuadTo(pt(179, 205), pt(182, 185))
	path(189, 195, pt(193, 201), pt(204, 193))
	// A conversation and a small orbit.
	p.MoveTo(pt(363, 48))
	p.CubeTo(pt(385, 54), pt(379, 79), pt(357, 76))
	p.LineTo(pt(347, 81))
	p.LineTo(pt(348, 72))
	p.CubeTo(pt(332, 61), pt(344, 43), pt(363, 48))
	for _, x := range []float32{352, 359, 366} {
		ring(x, 62, 1)
	}
	ring(53, 270, 13)
	p.MoveTo(pt(40, 270))
	p.CubeTo(pt(10, 297), pt(95, 252), pt(65, 261))
	path(246, 173, pt(257, 162), pt(268, 173))
	path(257, 162, pt(257, 193))
	path(267, 185, pt(278, 196), pt(289, 185))
	path(278, 196, pt(278, 165))
	stroke(1.35, color.NRGBA{R: 31, G: 51, B: 71, A: 255})

	p.Begin(ops)
	for _, v := range []f32.Point{pt(14, 101), pt(89, 84), pt(245, 44), pt(321, 22), pt(87, 264), pt(159, 244), pt(291, 176), pt(355, 140), pt(26, 214), pt(110, 165), pt(188, 80), pt(201, 144), pt(236, 294), pt(308, 218)} {
		ring(v.X, v.Y, 2.4)
	}
	for _, v := range []f32.Point{pt(82, 25), pt(203, 31), pt(289, 101), pt(384, 193), pt(157, 291), pt(36, 151), pt(123, 209), pt(380, 114), pt(335, 231)} {
		p.MoveTo(v.Sub(pt(0, 6)))
		for _, delta := range []f32.Point{pt(5, 0), pt(0, 6), pt(-5, 0), pt(0, -6)} {
			p.QuadTo(v, v.Add(delta))
		}
	}
	stroke(1.1, color.NRGBA{R: 29, G: 61, B: 75, A: 255})
}
