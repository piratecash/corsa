//go:build android || ios || (!darwin && !linux && !windows)

package desktop

func (*Window) platformClipboardFile() (string, error) {
	return "", nil
}
