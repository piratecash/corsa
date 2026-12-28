package appdata

import (
	"errors"
	"os"
)

// Set at link time only in the signed macOS distribution. A missing entitlement,
// unsupported runtime or build without cgo must never silently select legacy storage.
var macTeamID string

var (
	ErrProtection = errors.New("cannot open the protected Corsa profile")
	diagnosticDir string
)

// Protected reports whether the binary requires the signed macOS storage mode.
func Protected() bool { return macTeamID != "" }

// DiagnosticDir is separate from all private logs. Only the protected macOS
// entry points enable this second, deliberately restricted stream.
func DiagnosticDir() string { return diagnosticDir }

// LockProfile serializes writers of one identity after desktop link forwarding.
// No lock is needed for a courier, or for unrelated profiles and ports.
func LockProfile(identityPath string) (*os.File, error) {
	if !Protected() {
		return nil, nil
	}
	return lockProtected(identityPath)
}
