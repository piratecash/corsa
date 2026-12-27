package ui

import (
	"image"
	"image/color"
	"math"
	"testing"

	"gioui.org/f32"
	"gioui.org/io/input"
	"gioui.org/io/semantic"
	"gioui.org/io/system"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/op/clip"
	"gioui.org/unit"
	"gioui.org/widget/material"
)

// labelledBox is a fixed-size part that names itself to the semantic tree,
// which is where the test reads back the bounds the row placed it at.
func labelledBox(name string, size image.Point) layout.Widget {
	return func(gtx layout.Context) layout.Dimensions {
		defer clip.Rect{Max: size}.Push(gtx.Ops).Pop()
		semantic.LabelOp(name).Add(gtx.Ops)
		return layout.Dimensions{Size: size}
	}
}

// statusRowBounds lays row out in an area width wide and returns the row's
// size and the bounds of each labelled part.
func statusRowBounds(t *testing.T, row layout.Widget, width int, direction system.TextDirection) (image.Point, map[string]image.Rectangle) {
	t.Helper()
	var router input.Router
	gtx := layout.Context{
		Ops:         new(op.Ops),
		Source:      router.Source(),
		Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
		Constraints: layout.Constraints{Min: image.Pt(width, 0), Max: image.Pt(width, 100)},
		Locale:      system.Locale{Direction: direction},
	}
	dims := row(gtx)
	router.Frame(gtx.Ops)
	parts := map[string]image.Rectangle{}
	for _, node := range router.AppendSemantics(nil) {
		if node.Desc.Label != "" {
			parts[node.Desc.Label] = node.Desc.Bounds
		}
	}
	return dims.Size, parts
}

// TestStatusRowIsAbsentWithNothingToShow: no mark and no status is no row —
// not an empty row — so the bubble drops the 6dp gap above it too. A
// classic incoming message carries neither.
func TestStatusRowIsAbsentWithNothingToShow(t *testing.T) {
	if row := MessageStatusRow(nil, nil); row != nil {
		t.Fatal("a row with neither a mark nor a status was built; the bubble would keep its gap")
	}
	if MessageStatusRow(labelledBox("mark", image.Pt(10, 10)), nil) == nil {
		t.Fatal("a mark alone (an incoming layered message) built no row")
	}
	if MessageStatusRow(nil, labelledBox("status", image.Pt(10, 10))) == nil {
		t.Fatal("a status alone (an outgoing classic message) built no row")
	}
}

// TestStatusRowPutsTheMarkLeftAndTheStatusRight: the row spans the width it
// is given, the mark at the left edge and the status at the right, in every
// locale — the row is technical, like the ticks it carries.
func TestStatusRowPutsTheMarkLeftAndTheStatusRight(t *testing.T) {
	const width = 300
	markSize, statusSize := image.Pt(20, 14), image.Pt(60, 16)
	for _, tc := range []struct {
		name         string
		mark, status bool
	}{
		{"mark and status", true, true},
		{"mark alone", true, false},
		{"status alone", false, true},
	} {
		var mark, status layout.Widget
		if tc.mark {
			mark = labelledBox("mark", markSize)
		}
		if tc.status {
			status = labelledBox("status", statusSize)
		}
		for _, direction := range []system.TextDirection{system.LTR, system.RTL} {
			size, parts := statusRowBounds(t, MessageStatusRow(mark, status), width, direction)
			if size.X != width {
				t.Fatalf("%s, %v: row width = %d, want the full %d", tc.name, direction, size.X, width)
			}
			if got, drawn := parts["mark"]; tc.mark && (!drawn || got.Min.X != 0) {
				t.Fatalf("%s, %v: mark at %v (drawn=%v), want the left edge", tc.name, direction, got, drawn)
			}
			if got, drawn := parts["status"]; tc.status && (!drawn || got.Max.X != width) {
				t.Fatalf("%s, %v: status at %v (drawn=%v), want the right edge %d", tc.name, direction, got, drawn, width)
			}
			if _, drawn := parts["mark"]; !tc.mark && drawn {
				t.Fatalf("%s: a mark was drawn that was not given", tc.name)
			}
		}
	}
}

// TestStatusRowAddsTheBubbleGapOnlyWhenPresent: a bubble whose status slot
// is nil is exactly as tall as one without the slot at all, and a present
// row costs its height plus the design's 6dp.
func TestStatusRowAddsTheBubbleGapOnlyWhenPresent(t *testing.T) {
	kit := testKit(t)
	recorder := newSlotRecorder()
	without := kit.MessageBubble(testGtx(600, 400, 1), MessageBubble{
		Header: recorder.slot("header", 16),
		Body:   recorder.slot("body", 30),
		Status: MessageStatusRow(nil, nil),
	})
	with := kit.MessageBubble(testGtx(600, 400, 1), MessageBubble{
		Header: recorder.slot("header", 16),
		Body:   recorder.slot("body", 30),
		Status: MessageStatusRow(labelledBox("mark", image.Pt(20, 14)), nil),
	})
	if got, want := with.Size.Y-without.Size.Y, 14+int(messageBubbleStatusGapDp); got != want {
		t.Fatalf("a mark-only row added %dpx, want %d (its height and the gap)", got, want)
	}
}

// TestProtectionMarkColoursPerOrigin: the mark is the colour of the status
// line it sits in, for both origins, and an origin that is neither has none.
// The count and the icon say what the mark is; a hue of its own made it the
// loudest thing in the bubble, louder than the text it annotates.
func TestProtectionMarkColoursPerOrigin(t *testing.T) {
	for _, origin := range []ProtectionOrigin{ProtectionBuiltin, ProtectionCustom} {
		got, ok := ProtectionMarkColor(origin)
		if !ok || got != MessageStatusColor() {
			t.Errorf("ProtectionMarkColor(%d) = %v, %v; want the status colour %v", origin, got, ok, MessageStatusColor())
		}
	}
	if _, ok := ProtectionMarkColor(0); ok {
		t.Error("the zero origin has a colour; it is not an origin")
	}
}

// TestProtectionMarkIsNoTallerThanTheStatusLine: the mark sits in the status
// line without growing it, for every icon it can draw and both origins.
func TestProtectionMarkIsNoTallerThanTheStatusLine(t *testing.T) {
	kit := testKit(t)
	captionHeight := material.Caption(kit.Theme, "✓✓ 12.12.2026 10:30").Layout(testGtx(400, 100, 1)).Size.Y
	for _, layers := range []int{2, 3, 12} {
		for _, origin := range []ProtectionOrigin{ProtectionBuiltin, ProtectionCustom} {
			dims := kit.ProtectionMark(testGtx(400, 100, 1), ProtectionMark{Layers: layers, Origin: origin, Description: "d"})
			if dims.Size.Y > captionHeight {
				t.Errorf("layers=%d origin=%d: mark is %dpx tall, the status line %dpx", layers, origin, dims.Size.Y, captionHeight)
			}
			if dims.Size.X <= int(protectionMarkIconDp) {
				t.Errorf("layers=%d: mark is %dpx wide, no room for the number beside the %vdp icon", layers, dims.Size.X, protectionMarkIconDp)
			}
		}
	}
}

// TestProtectionMarkCarriesItsPhrase: a screen reader hears the same
// sentence the tooltip shows.
func TestProtectionMarkCarriesItsPhrase(t *testing.T) {
	var router input.Router
	gtx := layout.Context{
		Ops:         new(op.Ops),
		Source:      router.Source(),
		Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
		Constraints: layout.Constraints{Max: image.Pt(200, 50)},
	}
	const phrase = "Protection: 2 layers — classic + ML-KEM-768 (profile 1)"
	testKit(t).ProtectionMark(gtx, ProtectionMark{Layers: 2, Origin: ProtectionBuiltin, Description: phrase})
	router.Frame(gtx.Ops)
	for _, node := range router.AppendSemantics(nil) {
		if node.Desc.Description == phrase {
			return
		}
	}
	t.Fatalf("no semantic node describes the mark as %q", phrase)
}

// TestThreeLayerIconGeometry pins the drawn shape to the design: a rhombus
// over two chevron bands, gap 2 and band thickness 2 along x = 12, every
// edge at the slope 5.5/9 of the Material layers icon, all inside the
// 24-unit grid.
func TestThreeLayerIconGeometry(t *testing.T) {
	const slope = 5.5 / 9
	if len(threeLayerIconLeaves) != 3 {
		t.Fatalf("icon has %d leaves, want 3", len(threeLayerIconLeaves))
	}
	for i, leaf := range threeLayerIconLeaves {
		for j, from := range leaf {
			to := leaf[(j+1)%len(leaf)]
			if from.X < 0 || from.X > 24 || from.Y < 0 || from.Y > 24 {
				t.Fatalf("leaf %d point %v is outside the 24-unit grid", i, from)
			}
			dx, dy := float64(to.X-from.X), float64(to.Y-from.Y)
			if got := math.Abs(dy / dx); math.Abs(got-slope) > 0.002 {
				t.Errorf("leaf %d edge %v→%v has slope %.4f, want %.4f", i, from, to, got, slope)
			}
		}
	}
	// Along x = 12, from the top: rhombus 2..13, gap, band 15..17, gap,
	// band 19..21.
	alongCentre := func(leaf int) []float32 {
		var ys []float32
		for _, p := range threeLayerIconLeaves[leaf] {
			if p.X == 12 {
				ys = append(ys, p.Y)
			}
		}
		return ys
	}
	for i, want := range [][]float32{{2, 13}, {17, 15}, {21, 19}} {
		got := alongCentre(i)
		if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Errorf("leaf %d crosses x=12 at %v, want %v", i, got, want)
		}
	}
}

// TestLayerIconsAreTheMarkSize: both drawn icons take exactly the mark's
// 14dp square at any density.
func TestLayerIconsAreTheMarkSize(t *testing.T) {
	for _, density := range []float32{1, 2, 3.5} {
		for _, leaves := range [][][]f32.Point{twoLayerIconLeaves[:], threeLayerIconLeaves[:]} {
			gtx := testGtx(400, 100, density)
			dims := layoutLayerIcon(gtx, leaves, color.NRGBA{A: 255}, gtx.Dp(protectionMarkIconDp))
			if want := gtx.Dp(protectionMarkIconDp); dims.Size != image.Pt(want, want) {
				t.Errorf("density %v, %d leaves: icon is %v, want %dx%d", density, len(leaves), dims.Size, want, want)
			}
		}
	}
}

// TestLayerIconsStartTheirInkAtTheInset: both icons begin at x = 3 of their
// grid, which is what ProtectionMarkLeadingInkPx moves a menu row back by.
func TestLayerIconsStartTheirInkAtTheInset(t *testing.T) {
	for _, leaves := range [][][]f32.Point{twoLayerIconLeaves[:], threeLayerIconLeaves[:]} {
		least := float32(24)
		for _, leaf := range leaves {
			for _, point := range leaf {
				least = min(least, point.X)
			}
		}
		if least != protectionMarkIconInkInset {
			t.Errorf("%d leaves start at x=%v, want %d", len(leaves), least, protectionMarkIconInkInset)
		}
	}
}

// TestProtectionMarkIconIsTheIconAlone: the menu's form of the mark is the
// icon without the number — the numbered algorithm lines under it already
// count the layers — and it still carries the mark's phrase for a screen
// reader, for every icon it can draw.
func TestProtectionMarkIconIsTheIconAlone(t *testing.T) {
	const phrase = "Protection: 2 layers — classic + ML-KEM-768 (profile 1)"
	for _, layers := range []int{2, 3} {
		var router input.Router
		gtx := layout.Context{
			Ops:         new(op.Ops),
			Source:      router.Source(),
			Metric:      unit.Metric{PxPerDp: 2, PxPerSp: 2},
			Constraints: layout.Constraints{Max: image.Pt(400, 100)},
		}
		dims := testKit(t).ProtectionMarkIcon(gtx, ProtectionMark{Layers: layers, Origin: ProtectionBuiltin, Description: phrase})
		side := gtx.Dp(protectionMarkIconDp)
		if dims.Size != image.Pt(side, side) {
			t.Errorf("layers=%d: icon-only mark is %v, want the %dpx icon alone", layers, dims.Size, side)
		}
		router.Frame(gtx.Ops)
		described := false
		for _, node := range router.AppendSemantics(nil) {
			described = described || node.Desc.Description == phrase
		}
		if !described {
			t.Errorf("layers=%d: no semantic node describes the icon-only mark as %q", layers, phrase)
		}
	}
}
