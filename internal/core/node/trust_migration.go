package node

import (
	"errors"
	"io/fs"
	"path/filepath"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/secretfile"
)

// This selects already verified metadata for the contact address book. Never
// use it to authenticate an incoming record or to compare sequence numbers.
func (s *trustStore) contactRecordLocked(address string) (trustedIdentityRecord, bool) {
	current, ok := s.recordLocked(trustRecordKey{network: networkName, address: address})
	if ok {
		return current, true
	}
	return s.recordLocked(trustRecordKey{network: domain.LegacyMainnetID, address: address})
}

func backupTrust32(path string, raw []byte) error {
	dir, err := secretfile.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	name := filepath.Base(path) + ".pre-v33"
	err = dir.WriteNew(name, raw)
	if errors.Is(err, fs.ErrExist) {
		info, statErr := dir.Lstat(name)
		if statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return nil
		}
	}
	return err
}
