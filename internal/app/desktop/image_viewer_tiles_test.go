package desktop

import (
	"bytes"
	"fmt"
	"image"
	"image/png"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gioui.org/app"
	"gioui.org/io/input"
	"gioui.org/layout"
	"gioui.org/op"
	"gioui.org/unit"
	"gioui.org/widget"
)

// Run the actual Gio strip and the background decoders without a display.
// 56 visible squares exceed both the count and byte limits of the chat LRU.
func warmViewerTiles(t testing.TB) (*imageViewer, func()) {
	t.Helper()
	const count = 56
	w := &Window{window: new(app.Window)}
	v := w.viewer()
	v.visible = true
	v.thumbBtns = make([]widget.Clickable, count)
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewGray(image.Rect(0, 0, 1024, 1024))); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for i := range count {
		name := fmt.Sprintf("%d.png", i)
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, encoded.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		v.items = append(v.items, viewerItem{messageID: fixtureMessageRef(name), path: path, contentID: name})
	}

	var router input.Router
	var ops op.Ops
	frame := func() {
		ops.Reset()
		gtx := layout.Context{
			Ops: &ops, Source: router.Source(), Now: time.Now(),
			Metric:      unit.Metric{PxPerDp: 1, PxPerSp: 1},
			Constraints: layout.Constraints{Max: image.Pt(3840, 64)},
		}
		v.layoutCarousel(gtx, false)
		router.Frame(&ops)
	}
	frame()
	deadline := time.Now().Add(15 * time.Second)
	for _, item := range v.items {
		for v.tiles.ready(item.source()) == nil {
			if time.Now().After(deadline) {
				t.Fatalf("tile %s did not become ready", item.path)
			}
			time.Sleep(time.Millisecond)
		}
	}
	return v, frame
}

func TestViewerIdleCarouselKeepsDecodedTiles(t *testing.T) {
	v, frame := warmViewerTiles(t)
	v.tiles.mu.Lock()
	initial := maps.Clone(v.tiles.entries)
	held := v.tiles.totalBytes
	v.tiles.mu.Unlock()
	if want := int64(len(v.items) * viewerTileMaxPx * viewerTileMaxPx * 4); held != want {
		t.Fatalf("held %d bytes, want %d", held, want)
	}
	for range 32 {
		frame()
	}
	// Every cache miss creates a fresh entry before starting the decoder.
	// Comparing pointer identity catches even a decode that already finished.
	v.tiles.mu.Lock()
	same := maps.Equal(initial, v.tiles.entries)
	v.tiles.mu.Unlock()
	if !same || len(v.parent.thumbCache.entries) != 0 {
		t.Fatal("stationary carousel requested another decode or filled the chat cache")
	}
	v.parent.closeImageViewer()
	if len(v.tiles.entries) != 0 || v.tiles.totalBytes != 0 {
		t.Fatal("viewer retained its strip after close")
	}
}

func BenchmarkViewerIdleCarousel(b *testing.B) {
	v, frame := warmViewerTiles(b)
	defer v.parent.closeImageViewer()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		frame()
	}
	b.StopTimer()
	b.ReportMetric(float64(v.tiles.totalBytes), "tile-bytes")
}
