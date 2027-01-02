package desktop

import (
	"path/filepath"
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	clipboardUser32 = windows.NewLazySystemDLL("user32.dll")
	formatAvailable = clipboardUser32.NewProc("IsClipboardFormatAvailable")
	openClipboard   = clipboardUser32.NewProc("OpenClipboard")
	closeClipboard  = clipboardUser32.NewProc("CloseClipboard")
	clipboardData   = clipboardUser32.NewProc("GetClipboardData")
	dragQueryFile   = windows.NewLazySystemDLL("shell32.dll").NewProc("DragQueryFileW")
)

func (*Window) platformClipboardFile() (string, error) {
	const cfHDrop = 15
	if available, _, _ := formatAvailable.Call(cfHDrop); available == 0 {
		return "", nil
	}
	// OpenClipboard and CloseClipboard must run on the same thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if ok, _, _ := openClipboard.Call(0); ok == 0 {
		return "", errClipboardFile
	}
	defer closeClipboard.Call()
	drop, _, _ := clipboardData.Call(cfHDrop)
	if drop == 0 {
		return "", errClipboardFile
	}
	if count, _, _ := dragQueryFile.Call(drop, 0xffffffff, 0, 0); count != 1 {
		return "", errClipboardFile
	}
	n, _, _ := dragQueryFile.Call(drop, 0, 0, 0)
	if n == 0 || n >= 32768 {
		return "", errClipboardFile
	}
	buf := make([]uint16, n+1)
	written, _, _ := dragQueryFile.Call(drop, 0, uintptr(unsafe.Pointer(&buf[0])), n+1)
	path := windows.UTF16ToString(buf)
	// Only accept drive paths, excluding UNC and device namespaces.
	if written != n || len(filepath.VolumeName(path)) != 2 {
		return "", errClipboardFile
	}
	return path, nil
}
