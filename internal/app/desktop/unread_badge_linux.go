//go:build linux && !android

package desktop

import (
	"gioui.org/app"
	"github.com/godbus/dbus/v5"
)

func (w *Window) platformUnreadBadge(app.ViewEvent, string) func(int) error {
	return func(count int) error {
		bus, err := dbus.SessionBus()
		if err != nil {
			return err
		}
		// The URI names the file installed by install-desktop-linux.
		return bus.Emit("/com/canonical/unity/launcherentry/corsa",
			"com.canonical.Unity.LauncherEntry.Update", "application://corsa.desktop",
			map[string]dbus.Variant{
				"count":         dbus.MakeVariant(int64(count)),
				"count-visible": dbus.MakeVariant(count > 0),
			})
	}
}
