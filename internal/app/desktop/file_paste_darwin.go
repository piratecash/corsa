//go:build darwin && !ios

package desktop

/*
#include <stdlib.h>
int corsaClipboardFile(char **result);
*/
import "C"

import "unsafe"

func (w *Window) platformClipboardFile() (string, error) {
	var value *C.char
	var status C.int
	w.window.Run(func() { status = C.corsaClipboardFile(&value) })
	switch status {
	case 0:
		return "", nil
	case 1:
		defer C.free(unsafe.Pointer(value))
		return clipboardFileFromURIList(C.GoString(value))
	default:
		return "", errClipboardFile
	}
}
