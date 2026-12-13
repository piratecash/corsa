package desktop

import (
	"fmt"
	"image"
	"testing"

	"gioui.org/gpu/headless"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget"

	"github.com/piratecash/corsa/internal/core/domain"
)

// inkAlignmentDensities are the densities the alignment is checked at: a
// desktop's, the fractional one of a scaled desktop, and two phones', where a
// side bearing of a pixel or two is plainly visible.
var inkAlignmentDensities = []float32{1, 1.5, 2, 3}

// TestMessageMenuRowsStartTheirInkOnOneEdge: in the message menu the first
// ink of every row — the mark or the header, each algorithm line, each item —
// starts on the same column, the content edge. Boxes aligned on the edge are
// not enough: the layers icon is drawn 3 units into its 24-unit grid and every
// glyph carries its own side bearing, so rows whose boxes line up read as a
// ragged left margin, the mark worst of all.
func TestMessageMenuRowsStartTheirInkOnOneEdge(t *testing.T) {
	const width, height = 960, 360
	window, err := headless.NewWindow(width, height)
	if err != nil {
		t.Skipf("no headless GPU context here: %v", err)
	}
	defer window.Release()

	render := func(t *testing.T, density float32, draw func(gtx layout.Context)) []image.Rectangle {
		t.Helper()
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
		return inkBands(shot)
	}
	for _, density := range inkAlignmentDensities {
		edge := int(contextMenuHeaderSideDp*density + 0.5)
		for _, lang := range []string{"en", "ru"} {
			for _, protection := range []domain.MessageProtection{domain.ClassicMessageProtection(), layeredProtectionForTest(t)} {
				t.Run(fmt.Sprintf("x%v/%s/%s", density, lang, protection), func(t *testing.T) {
					w := newProtectionTestWindow()
					w.language = lang
					message := protectionTestMessage(t, true, protection, "sent", domain.OptionalTime{})

					block := render(t, density, func(gtx layout.Context) { w.msgMenuProtectionLine(gtx, message) })
					view := describeProtection(protection, lang)
					if want := 1 + len(view.algorithms); len(block) != want {
						t.Fatalf("protection block drew %d ink rows, want %d (header and its algorithm lines)", len(block), want)
					}
					for i, row := range block {
						if row.Min.X < edge-1 || row.Min.X > edge+1 {
							t.Errorf("protection row %d starts its ink at x=%d, want the content edge %d±1", i, row.Min.X, edge)
						}
					}

					for _, key := range []string{"context.reply", "context.copy_message", "context.delete_message"} {
						var button widget.Clickable
						item := render(t, density, func(gtx layout.Context) {
							w.contextMenuItem(gtx, &button, w.t(key), contextMenuItemColor())
						})
						if len(item) != 1 {
							t.Fatalf("item %s drew %d ink rows, want 1", key, len(item))
						}
						if x := item[0].Min.X; x < edge-1 || x > edge+1 {
							t.Errorf("item %s starts its ink at x=%d, want the content edge %d±1", key, x, edge)
						}
					}
				})
			}
		}
	}
}

// inkBands splits what was drawn into rows of ink separated by blank pixel
// rows, and returns each row's ink bounds, top to bottom.
func inkBands(img *image.RGBA) []image.Rectangle {
	bounds := img.Bounds()
	var bands []image.Rectangle
	open := false
	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		row := image.Rectangle{Min: image.Pt(bounds.Max.X, y), Max: image.Pt(bounds.Min.X, y+1)}
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			if _, _, _, alpha := img.At(x, y).RGBA(); alpha < 0x2000 {
				continue
			}
			row.Min.X = min(row.Min.X, x)
			row.Max.X = max(row.Max.X, x+1)
		}
		if row.Min.X >= row.Max.X {
			open = false
			continue
		}
		if !open {
			bands = append(bands, row)
			open = true
			continue
		}
		last := &bands[len(bands)-1]
		*last = last.Union(row)
	}
	return bands
}
