package desktop

import (
	"image"
	"image/color"
	"math"

	"gioui.org/f32"
	"gioui.org/layout"
	"gioui.org/op/clip"
	"gioui.org/op/paint"
	"gioui.org/unit"
)

var menuGreen = color.NRGBA{R: 100, G: 214, B: 165, A: 255}

type menuGlyph uint8

const (
	menuFlag menuGlyph = iota
	menuVerified
	menuPencil
	menuCopy
	menuLock
	menuUnlock
	menuHand
	menuRemovePerson
	menuTrash
	menuExternal
)

// Draw the contact actions on a common 24-unit grid so the strokes scale with
// the device and use the exact same tint as the adjacent label.
func (glyph menuGlyph) layout(gtx layout.Context, size unit.Dp, tint color.NRGBA) layout.Dimensions {
	side := min(gtx.Dp(size), gtx.Constraints.Max.X, gtx.Constraints.Max.Y)
	if side <= 0 {
		return layout.Dimensions{}
	}
	scale := float32(side) / 24
	var path clip.Path
	path.Begin(gtx.Ops)
	point := func(x, y float32) f32.Point { return f32.Pt(x*scale, y*scale) }
	move := func(x, y float32) { path.MoveTo(point(x, y)) }
	line := func(x, y float32) { path.LineTo(point(x, y)) }
	quad := func(x, y, endX, endY float32) { path.QuadTo(point(x, y), point(endX, endY)) }
	circle := func(x, y, r float32) {
		move(x+r, y)
		path.ArcTo(point(x, y), point(x, y), 2*math.Pi)
		path.Close()
	}
	box := func(x, y, right, bottom float32) {
		move(x+2, y)
		line(right-2, y)
		quad(right, y, right, y+2)
		line(right, bottom-2)
		quad(right, bottom, right-2, bottom)
		line(x+2, bottom)
		quad(x, bottom, x, bottom-2)
		line(x, y+2)
		quad(x, y, x+2, y)
		path.Close()
	}
	switch glyph {
	case menuExternal:
		move(4, 20)
		line(20, 4)
		move(6, 4)
		line(20, 4)
		line(20, 18)
	case menuFlag:
		move(5, 22)
		line(5, 4)
		path.CubeTo(point(11, -1), point(14, 8), point(20, 3))
		line(20, 14)
		path.CubeTo(point(14, 19), point(11, 10), point(5, 15))
	case menuVerified:
		circle(12, 12, 10)
		move(7, 12)
		line(10.5, 15.5)
		line(17, 9)
	case menuPencil:
		move(3, 21)
		line(4, 16)
		line(17, 3)
		quad(18.5, 1.5, 20, 3)
		line(21, 4)
		quad(22.5, 5.5, 21, 7)
		line(8, 20)
		path.Close()
		move(15, 5)
		line(19, 9)
	case menuCopy:
		box(8, 8, 21, 22)
		move(5, 16)
		quad(3, 16, 3, 14)
		line(3, 4)
		quad(3, 2, 5, 2)
		line(14, 2)
		quad(16, 2, 16, 5)
	case menuLock, menuUnlock:
		box(4, 10, 20, 21)
		move(7, 10)
		line(7, 7)
		path.CubeTo(point(7, .5), point(17, .5), point(17, 7))
		if glyph == menuLock {
			line(17, 10)
		}
		move(12, 14)
		line(12, 17)
	case menuHand:
		move(6.5, 13.5)
		for i, y := range [...]float32{5.5, 3.8, 5, 8} {
			x := 6.5 + float32(i)*3.5
			line(x, y)
			path.CubeTo(point(x, y-2.4), point(x+3.5, y-2.4), point(x+3.5, y))
			line(x+3.5, 11)
		}
		line(20.5, 14)
		path.CubeTo(point(20.5, 23), point(10, 25), point(5.5, 18))
		line(2.4, 13)
		path.CubeTo(point(1, 10.5), point(4, 9), point(5.4, 11.6))
		path.Close()
	case menuRemovePerson:
		circle(9.5, 7.5, 4.5)
		move(2, 21)
		line(2, 20)
		quad(2, 15.5, 7, 15.5)
		line(12, 15.5)
		quad(17, 15.5, 17, 20)
		line(17, 21)
		move(17, 10)
		line(22, 10)
	case menuTrash:
		move(3, 6)
		line(21, 6)
		move(8.5, 6)
		quad(8.5, 2.5, 10, 2.5)
		line(14, 2.5)
		quad(15.5, 2.5, 15.5, 6)
		move(5, 6)
		line(6, 19)
		quad(6, 21.5, 8, 21.5)
		line(16, 21.5)
		quad(18, 21.5, 18, 19)
		line(19, 6)
		for _, x := range [...]float32{10, 14} {
			move(x, 10)
			line(x, 17)
		}
	}
	paint.FillShape(gtx.Ops, tint, clip.Stroke{Path: path.End(), Width: 1.8 * scale}.Op())
	return layout.Dimensions{Size: image.Pt(side, side)}
}
