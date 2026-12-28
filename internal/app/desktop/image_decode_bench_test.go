package desktop

import (
	"image"
	"image/png"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"gioui.org/app"
)

// BenchmarkViewerDecodeLarge measures the whole admitted pipeline, including
// preparing the Gio image. B/op is total allocation, not resident memory.
// Sample the lookup that layout makes while the worker is running.
func BenchmarkViewerDecodeLarge(b *testing.B) {
	for _, kind := range []string{"gray", "alpha"} {
		b.Run(kind, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "image.png")
			writeBenchmarkImage(b, path, kind)
			src := imageSource{Path: path}
			window := new(app.Window)
			var slowest time.Duration
			runtime.GC()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				entry := &thumbnailEntry{state: thumbPending}
				cache := &viewerImageCache{
					primary: path,
					entries: map[string]*thumbnailEntry{path: entry},
				}
				done := make(chan struct{})
				go func() {
					cache.decodeInBackground(path, entry, window)
					close(done)
				}()
				for {
					start := time.Now()
					got := cache.lookup(src, window)
					slowest = max(slowest, time.Since(start))
					if !got.Pending {
						if got.Entry == nil || got.Entry.op.Size() != image.Pt(viewerStoreMaxPx, viewerStoreMaxPx) {
							b.Fatal("viewer decode failed")
						}
						break
					}
					time.Sleep(100 * time.Microsecond)
				}
				<-done
			}
			b.ReportMetric(float64(slowest.Nanoseconds()), "max-lookup-ns")
		})
	}
}

func writeBenchmarkImage(b *testing.B, path, kind string) {
	b.Helper()
	bounds := image.Rect(0, 0, viewerStoreMaxPx, viewerStoreMaxPx)
	var img image.Image
	if kind == "gray" {
		img = image.NewGray(bounds)
	} else {
		rgba := image.NewNRGBA(bounds)
		for i := 0; i < len(rgba.Pix); i += 4 {
			rgba.Pix[i], rgba.Pix[i+3] = 220, 127
		}
		img = rgba
	}
	file, err := os.Create(path)
	if err != nil {
		b.Fatal(err)
	}
	encoder := png.Encoder{CompressionLevel: png.BestSpeed}
	err = encoder.Encode(file, img)
	if closeErr := file.Close(); closeErr != nil {
		b.Fatal(closeErr)
	}
	if err != nil {
		b.Fatal(err)
	}
}
