//go:build darwin && !ios

package desktop

/*
#cgo LDFLAGS: -framework AppKit -framework UserNotifications
#include <stddef.h>

void corsaSetDockBadge(long long count);
void corsaSetApplicationIcon(const unsigned char *data, size_t length);
*/
import "C"

import (
	"sync"
	"unsafe"

	"gioui.org/app"

	appicons "github.com/piratecash/corsa/assets/icons"
)

var applicationIconOnce sync.Once

// platformSetAppIcon supplies the Dock icon when Corsa is started as a raw
// executable (notably through `go run`), where no macOS application bundle is
// available to provide CFBundleIconFile.
func platformSetAppIcon() {
	applicationIconOnce.Do(func() {
		if len(appicons.AppIconPNG) == 0 {
			return
		}
		C.corsaSetApplicationIcon(
			(*C.uchar)(unsafe.Pointer(&appicons.AppIconPNG[0])),
			C.size_t(len(appicons.AppIconPNG)),
		)
	})
}

func (w *Window) platformUnreadBadge(app.ViewEvent, string) func(int) error {
	return func(count int) error {
		C.corsaSetDockBadge(C.longlong(count))
		return nil
	}
}
