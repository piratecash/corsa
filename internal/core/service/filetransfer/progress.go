package filetransfer

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// A full index commit includes all counters and assigns a fresh ID. Until
// the next one, a small adjacent file records only changed active transfers,
// addressed by their position in that exact index. The file contains no
// message IDs, paths or filenames. It never authorizes a state transition,
// a new serving run, a file removal or a cleanup acknowledgement.
type transferProgress struct {
	IndexID string                `json:"index_id"`
	Changes map[int]chunkProgress `json:"changes"`
	slots   map[progressOwner]int
}

type progressOwner struct {
	ref  domain.MessageRef
	role string
}

type chunkProgress struct {
	Bytes  uint64    `json:"bytes"`  // received or served (including re-sends)
	Offset uint64    `json:"offset"` // next receive offset or sender high-water mark
	Epoch  uint64    `json:"epoch"`
	At     time.Time `json:"at"`
}

// index is called during the existing full save/load traversal. The hot
// path only looks up one slot and serializes the active changes.
func (p *transferProgress) index(i int, e *persistedTransferEntry) {
	downloading := e.Role == "receiver" && e.State == string(receiverDownloading)
	serving := e.Role == "sender" && e.State == string(senderServing)
	if !downloading && !serving {
		return
	}
	if p.slots == nil {
		p.slots = make(map[progressOwner]int)
		if p.Changes == nil {
			p.Changes = make(map[int]chunkProgress)
		}
		if p.IndexID == "" {
			p.IndexID = rand.Text()
		}
	}
	p.slots[progressOwner{*e.Ref, e.Role}] = i
}

func (m *Manager) progressPath() string { return m.mappingsPath + ".progress" }

// saveProgressLocked commits a block after its bytes have been synced.
// No slot means a legacy index, a missing baseline, or an earlier failed
// full save. Re-establish a durable index before using positions again.
func (m *Manager) saveProgressLocked(owner progressOwner, update chunkProgress) error {
	slot, ok := m.progress.slots[owner]
	if !ok || m.startupErr != nil || m.mappingsPath == "" {
		return m.saveMappingsLockedErr()
	}

	previous, existed := m.progress.Changes[slot]
	m.progress.Changes[slot] = update
	err := atomicWriteJSON(m.progressPath(), m.progress)
	var syncErr *mappingSyncError
	if err != nil && !errors.As(err, &syncErr) {
		if existed {
			m.progress.Changes[slot] = previous
		} else {
			delete(m.progress.Changes, slot)
		}
	}
	return err
}

// restoreProgress overlays only the revision named by the index. A missing
// file is normal immediately after a full save. An older revision may still
// be present if the process stopped between that save and its unlink.
func (m *Manager) restoreProgress(pf *persistedTransferFile) error {
	m.progress = transferProgress{IndexID: pf.ProgressID}
	if pf.ProgressID == "" {
		return nil
	}
	data, err := os.ReadFile(m.progressPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved transferProgress
	if err := json.Unmarshal(data, &saved); err != nil {
		return err
	}
	if saved.IndexID != pf.ProgressID {
		return nil
	}
	for i, change := range saved.Changes {
		if i < 0 || i >= len(pf.Transfers) {
			return fmt.Errorf("invalid transfer progress slot %d", i)
		}
		e := &pf.Transfers[i]
		switch {
		case e.Role == "receiver" && e.State == string(receiverDownloading):
			if change.Offset <= e.NextOffset || change.Offset >= e.FileSize ||
				change.Bytes > e.FileSize || change.Bytes < e.BytesReceived ||
				change.Bytes-e.BytesReceived != change.Offset-e.NextOffset || change.Epoch < e.ServingEpoch {
				return fmt.Errorf("invalid receiver progress at slot %d", i)
			}
			// A temporary failure to inspect the file says nothing about
			// its contents. Leave both records intact for a later open.
			info, err := os.Stat(e.PartialPath)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("inspect partial at slot %d: %w", i, err)
			}
			e.BytesReceived, e.NextOffset, e.ServingEpoch = change.Bytes, change.Offset, change.Epoch
			e.LastChunkAt, e.ChunkRetries = change.At, 0
			// A partial may have been removed or truncated while the
			// process was down. Route this through the normal fresh
			// resume path instead of writing past the available bytes.
			if err != nil || uint64(info.Size()) < change.Offset || uint64(info.Size()) > e.FileSize {
				e.State = string(receiverWaitingRoute)
				e.NextOffset, e.BytesReceived = 0, 0
			}
		case e.Role == "sender" && e.State == string(senderServing):
			if change.Bytes < e.BytesServed || change.Offset < e.ProgressBytes ||
				change.Offset > e.FileSize || change.Epoch != e.ServingEpoch {
				return fmt.Errorf("invalid sender progress at slot %d", i)
			}
			e.BytesServed, e.ProgressBytes, e.LastServedAt = change.Bytes, change.Offset, change.At
		default:
			return fmt.Errorf("inactive transfer progress at slot %d", i)
		}
	}
	// The next progress write must preserve the other active transfers.
	m.progress.Changes = saved.Changes
	return nil
}
