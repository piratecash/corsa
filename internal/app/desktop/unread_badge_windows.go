package desktop

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"unsafe"

	"gioui.org/app"
	ole "github.com/go-ole/go-ole"
	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"
	"golang.org/x/sys/windows"
)

var (
	taskbarListClass = ole.NewGUID("{56FDF344-FD6D-11D0-958A-006097C9A090}")
	taskbarList3     = ole.NewGUID("{EA1AFB91-9E28-4B86-90E9-9E9F8A5EEFAF}")
	badgeUser32      = windows.NewLazySystemDLL("user32.dll")
	createBadgeIcon  = badgeUser32.NewProc("CreateIconFromResourceEx")
	destroyBadgeIcon = badgeUser32.NewProc("DestroyIcon")
)

func (w *Window) platformUnreadBadge(e app.ViewEvent, label string) func(int) error {
	hwnd := platformViewHWND(e)
	apply := func(count int) error { return setTaskbarBadge(hwnd, label, count) }
	// Explorer can create (or recreate) the button after the count was
	// published. Register on the native thread, which owns this HWND.
	w.window.Run(func() {
		onTaskbarCreated.Store(hwnd, func() {
			w.unreadBadge.Store(&unreadBadge{apply: apply})
		})
		installed, _, _ := setWindowSubclass.Call(hwnd, taskbarSubclassProc, 1, 0)
		if installed == 0 {
			onTaskbarCreated.Delete(hwnd)
		}
	})
	return apply
}

var (
	onTaskbarCreated      sync.Map // HWND -> func()
	comctl32              = windows.NewLazySystemDLL("comctl32.dll")
	setWindowSubclass     = comctl32.NewProc("SetWindowSubclass")
	defSubclassProc       = comctl32.NewProc("DefSubclassProc")
	taskbarCreatedMessage = func() uintptr {
		name, _ := windows.UTF16PtrFromString("TaskbarButtonCreated")
		msg, _, _ := badgeUser32.NewProc("RegisterWindowMessageW").Call(uintptr(unsafe.Pointer(name)))
		return msg
	}()
	taskbarSubclassProc = syscall.NewCallback(func(hwnd, msg, wParam, lParam, id, data uintptr) uintptr {
		if msg == taskbarCreatedMessage && msg != 0 {
			if reset, ok := onTaskbarCreated.Load(hwnd); ok {
				reset.(func())()
			}
		}
		if msg == 0x0082 { // WM_NCDESTROY
			onTaskbarCreated.Delete(hwnd)
		}
		res, _, _ := defSubclassProc.Call(hwnd, msg, wParam, lParam)
		return res
	})
)

func setTaskbarBadge(hwnd uintptr, label string, count int) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	// S_FALSE means this thread already had the same apartment and
	// still needs one matching CoUninitialize.
	if err := windows.CoInitializeEx(0, windows.COINIT_APARTMENTTHREADED); err != nil && err != syscall.Errno(1) {
		return err
	}
	defer windows.CoUninitialize()
	taskbar, err := ole.CreateInstance(taskbarListClass, taskbarList3)
	if err != nil {
		return err
	}
	defer taskbar.Release()
	// ITaskbarList3 inherits IUnknown (3 slots), ITaskbarList (5)
	// and ITaskbarList2 (1). SetOverlayIcon is its tenth new method.
	methods := (*[19]uintptr)(unsafe.Pointer(taskbar.RawVTable))
	hr, _, _ := syscall.SyscallN(methods[3], uintptr(unsafe.Pointer(taskbar))) // HrInit
	if int32(hr) < 0 {
		return fmt.Errorf("ITaskbarList.HrInit: HRESULT %#x", uint32(hr))
	}
	var icon uintptr
	if count > 0 {
		icon, err = taskbarBadgeIcon(count)
		if err != nil {
			return err
		}
		defer destroyBadgeIcon.Call(icon)
	}
	description, err := windows.UTF16PtrFromString(fmt.Sprintf("%s: %d", label, count))
	if err != nil {
		return err
	}
	hr, _, _ = syscall.SyscallN(methods[18], uintptr(unsafe.Pointer(taskbar)), hwnd, icon, uintptr(unsafe.Pointer(description)))
	if int32(hr) < 0 {
		return fmt.Errorf("ITaskbarList3.SetOverlayIcon: HRESULT %#x", uint32(hr))
	}
	return nil
}

func taskbarBadgeIcon(count int) (uintptr, error) {
	label := strconv.Itoa(count)
	if count > 99 {
		label = "99+"
	}
	face := basicfont.Face7x13
	bounds, _ := font.BoundString(face, label)
	size := max(16, (bounds.Max.X-bounds.Min.X).Ceil()+4)
	img := image.NewRGBA(image.Rect(0, 0, size, size))
	for y := range size {
		for x := range size {
			dx, dy := 2*x+1-size, 2*y+1-size
			if dx*dx+dy*dy <= size*size {
				img.SetRGBA(x, y, color.RGBA{R: 220, G: 48, B: 54, A: 255})
			}
		}
	}
	center := fixed.P(size/2, size/2)
	d := font.Drawer{Dst: img, Src: image.White, Face: face, Dot: center.Sub(bounds.Min.Add(bounds.Max).Div(fixed.I(2)))}
	d.DrawString(label)
	var data bytes.Buffer
	if err := png.Encode(&data, img); err != nil {
		return 0, err
	}
	icon, _, err := createBadgeIcon.Call(uintptr(unsafe.Pointer(&data.Bytes()[0])), uintptr(data.Len()), 1, 0x30000, 16, 16, 0)
	if icon == 0 {
		return 0, err
	}
	return icon, nil
}
