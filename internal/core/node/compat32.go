package node

import (
	"errors"
	"io/fs"
	"path/filepath"
	"sync"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/secretfile"
)

// Issue the compatibility view only on demand. The durable native record
// reserves the sequence and issue time for both views. The previous v32
// record, if any, remains untouched on disk.
func (s *Service) compatibilityRecord32() (protocol.SignedIdentityRecord, protocol.IdentityRecordBody) {
	b := s.selfRecordBody
	if b.Seq == 0 {
		return protocol.SignedIdentityRecord{}, protocol.IdentityRecordBody{}
	}
	keys, err := publishedSelfLayerKeys(s.identity, selfRecordSpec{network: domain.LegacyMainnetID, dm: b.DM})
	if err != nil {
		return protocol.SignedIdentityRecord{}, protocol.IdentityRecordBody{}
	}
	record, err := protocol.BuildSignedIdentityRecord(s.identity, protocol.IdentityRecordSpec{
		Mainnet: true, Network: domain.LegacyMainnetID, DM: b.DM, DTypes: b.DTypes,
		MinSession: b.MinSession, LayerKeys: keys.announcements, IssuedAt: b.IssuedAt, Seq: b.Seq,
	})
	if err != nil {
		return protocol.SignedIdentityRecord{}, protocol.IdentityRecordBody{}
	}
	body, err := protocol.VerifyIdentityRecord(record, domain.LegacyMainnetID, b.Address)
	if err != nil {
		return protocol.SignedIdentityRecord{}, protocol.IdentityRecordBody{}
	}
	return record, body
}

func (s *Service) recordForNetwork(network domain.NetworkID) (protocol.SignedIdentityRecord, protocol.IdentityRecordBody) {
	if network == domain.LegacyMainnetID {
		if s.compatRecord == nil {
			return protocol.SignedIdentityRecord{}, protocol.IdentityRecordBody{}
		}
		return s.compatRecord()
	}
	return s.SelfIdentityRecord()
}

// Only authenticated endpoints can select v32. A hint can expire or be
// evicted, so D4 always checks it against the inner session before sending.
// Leaf lock: receipt generation can already hold the delivery lock and
// must never look up the connection table under peerMu.
type peerFormats32 struct {
	mu  sync.Mutex
	ids map[domain.PeerIdentity]struct{}
}

func (s *Service) rememberEndpoint(id domain.PeerIdentity, version int) {
	h := &s.peerFormats
	h.mu.Lock()
	defer h.mu.Unlock()
	if domain.PeerNetwork(version) != domain.LegacyMainnetID {
		delete(h.ids, id)
		return
	}
	if h.ids == nil {
		h.ids = make(map[domain.PeerIdentity]struct{})
	}
	if _, found := h.ids[id]; !found && len(h.ids) >= 1024 {
		for old := range h.ids {
			delete(h.ids, old)
			break
		}
	}
	h.ids[id] = struct{}{}
}

func (s *Service) endpointNetwork(id domain.PeerIdentity) domain.NetworkID {
	h := &s.peerFormats
	h.mu.Lock()
	_, legacy := h.ids[id]
	h.mu.Unlock()
	if legacy {
		return domain.LegacyMainnetID
	}
	return networkName
}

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
