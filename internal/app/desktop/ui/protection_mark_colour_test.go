package ui

import (
	"image"
	"image/color"
	"testing"

	"gioui.org/gpu/headless"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
)

// TestProtectionMarkIconIsTheColourOfItsNumber: the icon and the number of
// the mark are drawn in one colour — the solid pixels of the icon match the
// solid pixels of the number in the bubble, and the menu's icon-only form
// matches them too, for the two-layer and the three-leaf icon alike. An icon
// rasterised through a path of its own (an iconvg image, a linear-light
// palette) comes out visibly darker than the text beside it.
func TestProtectionMarkIconIsTheColourOfItsNumber(t *testing.T) {
	const density = 3
	const width, height = 160, 80
	window, err := headless.NewWindow(width, height)
	if err != nil {
		t.Skipf("no headless GPU context here: %v", err)
	}
	defer window.Release()
	kit := testKit(t)
	render := func(draw func(gtx layout.Context)) *image.RGBA {
		ops := new(op.Ops)
		draw(layout.Context{
			Ops:         ops,
			Metric:      unit.Metric{PxPerDp: density, PxPerSp: density},
			Constraints: layout.Constraints{Max: image.Pt(width, height)},
		})
		if err := window.Frame(ops); err != nil {
			t.Fatalf("render frame: %v", err)
		}
		shot := image.NewRGBA(image.Rect(0, 0, width, height))
		if err := window.Screenshot(shot); err != nil {
			t.Fatalf("screenshot: %v", err)
		}
		return shot
	}
	side := int(protectionMarkIconDp * density)
	for _, layers := range []int{2, 3} {
		mark := ProtectionMark{Layers: layers, Origin: ProtectionBuiltin, Description: "d"}
		bubble := render(func(gtx layout.Context) { kit.ProtectionMark(gtx, mark) })
		number := solidColour(bubble, image.Rect(side, 0, width, height))
		icon := solidColour(bubble, image.Rect(0, 0, side, height))
		if !sameColour(icon, number) {
			t.Errorf("layers=%d bubble: icon %v, number %v — not one colour", layers, icon, number)
		}
		menu := render(func(gtx layout.Context) { kit.ProtectionMarkIcon(gtx, mark) })
		if menuIcon := solidColour(menu, image.Rect(0, 0, side, height)); !sameColour(menuIcon, number) {
			t.Errorf("layers=%d menu: icon %v, the bubble's number %v — not one colour", layers, menuIcon, number)
		}
	}
}

// solidColour is the colour of the most covered pixel in area: the one an
// edge's anti-aliasing has not thinned.
func solidColour(img *image.RGBA, area image.Rectangle) color.RGBA {
	var best color.RGBA
	area = area.Intersect(img.Bounds())
	for y := area.Min.Y; y < area.Max.Y; y++ {
		for x := area.Min.X; x < area.Max.X; x++ {
			if pixel := img.RGBAAt(x, y); pixel.A > best.A {
				best = pixel
			}
		}
	}
	return best
}

func sameColour(a, b color.RGBA) bool {
	near := func(x, y uint8) bool { return int(x)-int(y) <= 3 && int(y)-int(x) <= 3 }
	return b.A > 0 && near(a.R, b.R) && near(a.G, b.G) && near(a.B, b.B) && near(a.A, b.A)
}
