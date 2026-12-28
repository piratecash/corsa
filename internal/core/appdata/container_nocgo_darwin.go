//go:build !ios && !cgo

package appdata

func containerPaths(string) (string, string, error) {
	return "", "", ErrProtection
}
