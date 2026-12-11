//go:build !linux && !windows && !darwin

package desktop

import "gioui.org/app"

func (w *Window) platformUnreadBadge(app.ViewEvent, string) func(int) error { return nil }
