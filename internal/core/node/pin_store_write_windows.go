//go:build windows

package node

import "github.com/piratecash/corsa/internal/core/secretfile"

// Ordinary pin writes keep their existing protected replacement. The NTFS
// journal backend flushes the immediate parent only. It cannot certify the
// complete ancestor chain required by the POSIX startup protocol.
func writeOrdinaryPinFile(path string, raw []byte) error {
	return secretfile.WriteFile(path, raw)
}

func (s *secureSessionStore) confirmLoadedPinStore([]byte) error { return nil }
