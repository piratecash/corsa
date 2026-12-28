package filetransfer

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

func newProgressManager(t *testing.T) (*Manager, *receiverFileMapping) {
	t.Helper()
	m, _, _ := newCleanupIntentManager(t)
	m.sendCommand = func(domain.PeerIdentity, domain.FileCommandPayload) error { return nil }
	rm := testReceiverMapping(m, "running", domaintest.ID("source"), hashContent([]byte("abcdefghijklmnop")), "data.bin", 16, 4, receiverDownloading)
	m.receiverMaps[rm.Ref] = rm
	if err := os.MkdirAll(filepath.Dir(rm.PartialPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := m.saveMappingsLockedErr(); err != nil {
		t.Fatal(err)
	}
	return m, rm
}

func receiveProgressBlock(m *Manager, rm *receiverFileMapping, offset uint64) CommandResult {
	return m.HandleChunkResponse(rm.Sender, domain.ChunkResponsePayload{
		FileID: rm.FileID, Epoch: 7, Offset: offset,
		Data: base64.RawURLEncoding.EncodeToString([]byte("abcdefghijklmnop")[offset : offset+4]),
	})
}

func readTransferFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestProgressRestoresBothRolesWithoutRewritingHistory(t *testing.T) {
	m, rm := newProgressManager(t)
	ref := rm.Ref
	out := m.senderRef(rm.FileID, rm.Sender)
	src := filepath.Join(t.TempDir(), "out.bin")
	if err := os.WriteFile(src, []byte("outgoing"), 0600); err != nil {
		t.Fatal(err)
	}
	hash, err := m.store.StoreFile(src)
	if err != nil {
		t.Fatal(err)
	}
	m.senderMaps[out] = &senderFileMapping{Ref: out, FileID: rm.FileID, FileName: "out.bin",
		Recipient: rm.Sender, State: senderServing, ServingEpoch: 5, FileHash: hash, FileSize: 8}
	if err := m.saveMappingsLockedErr(); err != nil {
		t.Fatal(err)
	}
	index := readTransferFile(t, m.mappingsPath)
	if receiveProgressBlock(m, rm, 0) != CommandAccepted {
		t.Fatal("first block failed")
	}
	for range 2 {
		if m.HandleChunkRequest(rm.Sender, domain.ChunkRequestPayload{FileID: rm.FileID, Size: 4}) != CommandAccepted {
			t.Fatal("sender block failed")
		}
	}
	m = reopenReceiverManager(t, m)
	rm = m.receiverMaps[ref]
	if rm.NextOffset != 4 || rm.ServingEpoch != 7 || receiveProgressBlock(m, rm, 4) != CommandAccepted {
		t.Fatalf("wrong receive point: %+v", rm)
	}
	m = reopenReceiverManager(t, m)
	sm := m.senderMaps[out]
	if sm == nil || sm.ProgressBytes != 4 || sm.BytesServed != 8 || sm.ServingEpoch != 5 || sm.LastServedAt.IsZero() {
		t.Fatalf("sender counters lost across receiver update: %+v", sm)
	}
	rm = m.receiverMaps[ref]
	if rm.BytesReceived != 8 || rm.NextOffset != 8 || rm.LastChunkAt.IsZero() || rm.ChunkRetries != 0 {
		t.Fatalf("receiver counters lost: %+v", rm)
	}
	if !bytes.Equal(index, readTransferFile(t, m.mappingsPath)) {
		t.Fatal("traffic rewrote the transfer index")
	}
	if receiveProgressBlock(m, rm, 8) != CommandAccepted || receiveProgressBlock(m, rm, 12) != CommandAccepted {
		t.Fatal("failed to complete the resumed transfer")
	}
	m = reopenReceiverManager(t, m)
	if m.receiverMaps[ref].State != receiverWaitingAck || m.senderMaps[out].BytesServed != 8 {
		t.Fatal("completion did not fold both counters into the new index")
	}
	if _, err := os.Stat(m.progressPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("obsolete progress after completion: %v", err)
	}
}

func TestProgressFailureDoesNotPublishNextRequest(t *testing.T) {
	m, rm := newProgressManager(t)
	if receiveProgressBlock(m, rm, 0) != CommandAccepted {
		t.Fatal("first block failed")
	}
	blocked := m.progressPath() + ".tmp"
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	m.sendCommand = func(domain.PeerIdentity, domain.FileCommandPayload) error {
		t.Fatal("sent a request after progress write failed")
		return nil
	}
	if receiveProgressBlock(m, rm, 4) != CommandFailed || rm.NextOffset != 4 {
		t.Fatal("failed write advanced the receiver")
	}
	reopened := reopenReceiverManager(t, m)
	if reopened.receiverMaps[rm.Ref].NextOffset != 4 {
		t.Fatal("recovered an uncommitted block")
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	original := syncMappingsDir
	defer func() { syncMappingsDir = original }()
	syncMappingsDir = func(string) error { return errors.New("directory sync failed") }
	if receiveProgressBlock(m, rm, 4) != CommandFailed || rm.NextOffset != 8 {
		t.Fatal("failed directory sync lost the visible replacement")
	}
	if reopened = reopenReceiverManager(t, m); reopened.receiverMaps[rm.Ref].NextOffset != 8 {
		t.Fatal("reopened progress disagrees with visible replacement")
	}
}

func TestProgressRebasesAfterUncertainIndexReplacement(t *testing.T) {
	m, rm := newProgressManager(t)
	if receiveProgressBlock(m, rm, 0) != CommandAccepted {
		t.Fatal("first block failed")
	}
	original := syncMappingsDir
	defer func() { syncMappingsDir = original }()
	syncMappingsDir = func(string) error { return errors.New("directory sync failed") }
	if err := m.saveMappingsLockedErr(); err == nil {
		t.Fatal("missing full index sync failure")
	}
	uncertain := readTransferFile(t, m.mappingsPath)
	syncMappingsDir = original
	if receiveProgressBlock(m, rm, 4) != CommandAccepted || bytes.Equal(uncertain, readTransferFile(t, m.mappingsPath)) {
		t.Fatal("continued to use stale slots after an uncertain index write")
	}
	if receiveProgressBlock(m, rm, 8) != CommandAccepted || reopenReceiverManager(t, m).receiverMaps[rm.Ref].NextOffset != 12 {
		t.Fatal("lost progress after rebasing")
	}
}

func TestProgressCannotReviveCancelledRun(t *testing.T) {
	m, rm := newProgressManager(t)
	if receiveProgressBlock(m, rm, 0) != CommandAccepted {
		t.Fatal("first block failed")
	}
	old := readTransferFile(t, m.progressPath())
	if err := m.CancelDownloadRef(rm.Ref); err != nil {
		t.Fatal(err)
	}
	if err := m.StartDownloadRef(rm.Ref); err != nil {
		t.Fatal(err)
	}
	// A stale file can survive a crash after the new index rename.
	if err := os.WriteFile(m.progressPath(), old, 0600); err != nil {
		t.Fatal(err)
	}
	got := reopenReceiverManager(t, m).receiverMaps[rm.Ref]
	if got.State != receiverDownloading || got.NextOffset != 0 || got.ServingEpoch != 0 {
		t.Fatalf("stale progress crossed cancellation: %+v", got)
	}
}

func TestProgressPartialStatFailurePreservesCommittedOffset(t *testing.T) {
	m, rm := newProgressManager(t)
	if receiveProgressBlock(m, rm, 0) != CommandAccepted {
		t.Fatal("first block failed")
	}
	index, progress := readTransferFile(t, m.mappingsPath), readTransferFile(t, m.progressPath())
	// Temporarily replace the directory by a regular file. Stat fails
	// with ENOTDIR even on systems that ignore permission bits.
	dir := filepath.Dir(rm.PartialPath)
	if err := os.Rename(dir, dir+".held"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(rm.PartialPath); errors.Is(err, os.ErrNotExist) {
		t.Skip("platform reports a missing file for a non-directory parent")
	}
	blocked := NewFileTransferManager(Config{MappingsPath: m.mappingsPath, DownloadDir: m.downloadDir, LocalID: m.localID})
	var pathErr *os.PathError
	if !errors.As(blocked.Err(), &pathErr) || blocked.saveMappingsLockedErr() == nil || len(blocked.receiverMaps) != 0 {
		t.Fatalf("accepted uncertain partial state: %v", blocked.Err())
	}
	if !bytes.Equal(index, readTransferFile(t, m.mappingsPath)) || !bytes.Equal(progress, readTransferFile(t, m.progressPath())) {
		t.Fatal("replaced a committed record during failed startup")
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir+".held", dir); err != nil {
		t.Fatal(err)
	}
	m = reopenReceiverManager(t, m)
	rm = m.receiverMaps[rm.Ref]
	if rm.NextOffset != 4 || receiveProgressBlock(m, rm, 4) != CommandAccepted {
		t.Fatalf("lost confirmed progress on retry: %+v", rm)
	}
}

func TestProgressInvalidPartialRestartsAtZero(t *testing.T) {
	for _, size := range []int64{-1, 3, 17} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			m, rm := newProgressManager(t)
			if receiveProgressBlock(m, rm, 0) != CommandAccepted || receiveProgressBlock(m, rm, 4) != CommandAccepted {
				t.Fatal("initial blocks failed")
			}
			old := readTransferFile(t, m.progressPath())
			if size < 0 {
				if err := os.Remove(rm.PartialPath); err != nil {
					t.Fatal(err)
				}
			} else if err := os.Truncate(rm.PartialPath, size); err != nil {
				t.Fatal(err)
			}
			m = reopenReceiverManager(t, m)
			rm = m.receiverMaps[rm.Ref]
			if rm.State != receiverWaitingRoute || rm.NextOffset != 0 || rm.BytesReceived != 0 {
				t.Fatalf("resumed without bytes: %+v", rm)
			}
			m.tickReceiverMappings()
			// A stale progress file must not cross the new baseline.
			if err := os.WriteFile(m.progressPath(), old, 0600); err != nil {
				t.Fatal(err)
			}
			m = reopenReceiverManager(t, m)
			rm = m.receiverMaps[rm.Ref]
			if rm.State != receiverDownloading || rm.NextOffset != 0 || receiveProgressBlock(m, rm, 0) != CommandAccepted {
				t.Fatalf("cannot start again from the first block: %+v", rm)
			}
			if got := reopenReceiverManager(t, m).receiverMaps[rm.Ref]; got.NextOffset != 4 || got.BytesReceived != 4 {
				t.Fatalf("old offset survived restart: %+v", got)
			}
		})
	}
}

func TestProgressLegacyIndexAndInvalidOverlay(t *testing.T) {
	m, rm := newProgressManager(t)
	var index persistedTransferFile
	if err := json.Unmarshal(readTransferFile(t, m.mappingsPath), &index); err != nil {
		t.Fatal(err)
	}
	index.ProgressID = ""
	if err := atomicWriteJSON(m.mappingsPath, index); err != nil {
		t.Fatal(err)
	}
	m = reopenReceiverManager(t, m)
	rm = m.receiverMaps[rm.Ref]
	if receiveProgressBlock(m, rm, 0) != CommandAccepted || receiveProgressBlock(m, rm, 4) != CommandAccepted {
		t.Fatal("legacy upgrade failed")
	}
	if got := reopenReceiverManager(t, m).receiverMaps[rm.Ref]; got.NextOffset != 8 {
		t.Fatal("legacy upgrade lost progress")
	}
	m.progress.Changes[0] = chunkProgress{Offset: rm.FileSize, Bytes: rm.FileSize, Epoch: 7}
	if err := atomicWriteJSON(m.progressPath(), m.progress); err != nil {
		t.Fatal(err)
	}
	bad := NewFileTransferManager(Config{MappingsPath: m.mappingsPath, DownloadDir: m.downloadDir, LocalID: m.localID})
	if bad.Err() == nil || bad.saveMappingsLockedErr() == nil || len(bad.receiverMaps) != 0 {
		t.Fatal("accepted progress that would resume past the final block")
	}
}

// Measure the metadata commit only. The identical chunk payload and fsync of
// the partial are outside this comparison. Both variants use real files.
func BenchmarkReceiverChunkProgress(b *testing.B) {
	for _, history := range []int{0, 1000} {
		for _, mode := range []string{"full", "progress"} {
			b.Run(fmt.Sprintf("%s/history=%d", mode, history), func(b *testing.B) {
				dir := b.TempDir()
				m := NewFileTransferManager(Config{LocalID: ftFixtureIdentity(), DownloadDir: dir, MappingsPath: filepath.Join(dir, "transfers.json")})
				peer := domaintest.ID("benchmark")
				for i := range history {
					rm := testReceiverMapping(m, domain.FileID(fmt.Sprint(i)), peer, "hash", "past.bin", 16, domain.DefaultChunkSize, receiverCompleted)
					m.receiverMaps[rm.Ref] = rm
				}
				rm := testReceiverMapping(m, "current", peer, "hash", "current.bin", 1<<50, domain.DefaultChunkSize, receiverDownloading)
				m.receiverMaps[rm.Ref] = rm
				if err := m.saveMappingsLockedErr(); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					m.mu.Lock()
					if mode == "full" {
						rm.NextOffset += uint64(rm.ChunkSize)
						rm.BytesReceived, rm.LastChunkAt, rm.ServingEpoch = rm.NextOffset, time.Now(), 1
						if err := m.saveMappingsLockedErr(); err != nil {
							b.Fatal(err)
						}
					} else if _, status := m.commitChunkProgressLocked(rm.Ref, rm.NextOffset, int(rm.ChunkSize), rm.Generation, 1); status != chunkCommitOK {
						b.Fatal(status)
					}
					m.mu.Unlock()
				}
				path := m.mappingsPath
				if mode == "progress" {
					path = m.progressPath()
				}
				info, err := os.Stat(path)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(info.Size()), "last-write-B")
			})
		}
	}
}
