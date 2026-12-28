package filetransfer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

func receiverWithFile(t *testing.T, state receiverState) (*Manager, *receiverFileMapping) {
	t.Helper()
	m, _, dir := newCleanupIntentManager(t)
	sender := domaintest.ID("cleanup-sender")
	ref := m.receiverRef("cleanup-file", sender)
	if err := m.RegisterFileReceiveRef(ref, strings.Repeat("a", 64), "file.bin", "", 16, sender); err != nil {
		t.Fatal(err)
	}
	rm := m.receiverMaps[ref]
	rm.State, rm.NextOffset, rm.BytesReceived, rm.ServingEpoch = state, 3, 3, 9
	path := rm.PartialPath
	if state == receiverCompleted {
		rm.CompletedPath = filepath.Join(dir, rm.FileName)
		path = rm.CompletedPath
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	err := m.saveMappingsLockedErr()
	m.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return m, rm
}

func reopenReceiverManager(t *testing.T, m *Manager) *Manager {
	t.Helper()
	reopened := NewFileTransferManager(Config{
		LocalID: m.localID, MappingsPath: m.mappingsPath, DownloadDir: m.downloadDir,
		SendCommand: func(domain.PeerIdentity, domain.FileCommandPayload) error { return nil },
	})
	if err := reopened.Err(); err != nil {
		t.Fatal(err)
	}
	return reopened
}

func TestDeleteLocalCopyMergedPartialAndMessageDeletion(t *testing.T) {
	m, rm := receiverWithFile(t, receiverCompleted)
	ref, path, completed := rm.Ref, rm.PartialPath, rm.CompletedPath
	m.mu.Lock()
	m.noteCleanupLocked(pendingCleanup{Ref: ref, Partials: []string{path}, NotedAt: time.Now()})
	m.mu.Unlock()

	// Stop the download unlink while the first attempt owns its revision.
	// The message deletion repeats the already recorded partial, so the
	// same revision must finish and acquire the partial stripe itself.
	reached, resume := make(chan struct{}), make(chan struct{})
	original := syncDirectory
	syncDirectory = func(dir string) error {
		if dir == filepath.Dir(completed) {
			close(reached)
			<-resume
		}
		return original(dir)
	}
	defer func() { syncDirectory = original }()
	done := make(chan error, 1)
	go func() { done <- m.DeleteLocalCopyRef(ref) }()
	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		t.Fatal("local deletion did not reach the download unlink")
	}
	m.CleanupTransferByMessageRef(ref)
	close(resume)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("combined cleanup tried to reacquire the caller's partial stripe")
	}
	if _, err := os.Stat(completed); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("completed file still present: %v", err)
	}
	if m.receiverMaps[ref] != nil {
		t.Fatal("message deletion did not remove the receiver")
	}
}

func TestCleanupDoesNotClaimUnpersistedRevision(t *testing.T) {
	m, rm := receiverWithFile(t, receiverCompleted)
	ref, path := rm.Ref, rm.CompletedPath
	if err := m.recordLocalCopyDeletion(ref, rm.PartialPath, rm.Generation); err != nil {
		t.Fatal(err)
	}
	// The message deletion merges in a partial after the first save.
	tmp := m.mappingsPath + ".tmp"
	if err := os.Mkdir(tmp, 0700); err != nil {
		t.Fatal(err)
	}
	m.CleanupTransferByMessageRef(ref)
	if _, _, ran := m.attemptCleanup(ref); ran {
		t.Fatal("claimed a revision whose write failed")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	m.tickPendingCleanups()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleanup did not resume: %v", err)
	}
	if _, _, ran := m.attemptCleanup(ref); ran {
		t.Fatal("replayed a retired intent")
	}
}

func TestRestoredCleanupRequiresDurableRetry(t *testing.T) {
	m, rm := receiverWithFile(t, receiverCompleted)
	ref, path := rm.Ref, rm.CompletedPath
	syncErr := errors.New("directory sync failed")
	original := syncMappingsDir
	defer func() { syncMappingsDir = original }()
	syncMappingsDir = func(string) error { return syncErr }
	if err := m.DeleteLocalCopyRef(ref); !errors.Is(err, syncErr) {
		t.Fatalf("local deletion did not report the failed sync: %v", err)
	}

	// The rename is visible to a new process even though the directory
	// entry was never flushed. Recovery must confirm the intent first.
	reopened := reopenReceiverManager(t, m)
	reopened.tickPendingCleanups()
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatalf("erased before the intent was durable: %q, %v", data, err)
	}
	if reopened.pendingCleanups[ref] == nil {
		t.Fatal("forgot the pending deletion after another failed sync")
	}

	syncMappingsDir = original
	reopened.tickPendingCleanups()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local copy survived successful cleanup: %v", err)
	}
	if reopenReceiverManager(t, reopened).pendingCleanups[ref] != nil {
		t.Fatal("retained the completed deletion on disk")
	}
}

func TestCancellationBeforeRenameKeepsResumePoint(t *testing.T) {
	for _, failure := range []string{"write", "rename"} {
		t.Run(failure, func(t *testing.T) {
			m, rm := receiverWithFile(t, receiverWaitingRoute)
			path, gen := m.mappingsPath, rm.Generation
			if failure == "write" {
				if err := os.Mkdir(path+".tmp", 0700); err != nil {
					t.Fatal(err)
				}
			} else {
				// Renaming a file onto an existing directory fails even as root.
				m.mappingsPath = m.downloadDir
			}
			if err := m.CancelDownloadRef(rm.Ref); err == nil || !strings.Contains(err.Error(), failure+" temp") {
				t.Fatalf("expected %s error, got %v", failure, err)
			}
			m.mappingsPath = path
			if m.receiverMaps[rm.Ref] != rm || rm.Generation != gen {
				t.Fatal("receiver was replaced on failed save")
			}
			for _, got := range []*receiverFileMapping{rm, reopenReceiverManager(t, m).receiverMaps[rm.Ref]} {
				if got == nil || got.cancelPending || got.State != receiverWaitingRoute || got.NextOffset != 3 || got.BytesReceived != 3 || got.ServingEpoch != 9 {
					t.Fatalf("lost resumable state: %+v", got)
				}
			}
			if data, err := os.ReadFile(rm.PartialPath); err != nil || string(data) != "old" {
				t.Fatalf("lost partial: %q, %v", data, err)
			}
		})
	}
}

func TestCancellationAfterRenameRequiresDurableRetry(t *testing.T) {
	m, rm := receiverWithFile(t, receiverDownloading)
	syncErr := errors.New("directory sync failed")
	original := syncMappingsDir
	defer func() { syncMappingsDir = original }()
	syncMappingsDir = func(string) error { return syncErr }
	if err := m.CancelDownloadRef(rm.Ref); !errors.Is(err, syncErr) {
		t.Fatalf("sync failure: %v", err)
	}
	m.tickReceiverMappings()
	if _, err := os.Stat(rm.PartialPath); err != nil {
		t.Fatalf("erased before the reset was durable: %v", err)
	}
	reopened := reopenReceiverManager(t, m)
	reopened.tickReceiverMappings()
	if _, err := os.Stat(rm.PartialPath); err != nil {
		t.Fatalf("reopened manager erased before the reset was durable: %v", err)
	}
	for _, got := range []*receiverFileMapping{rm, reopened.receiverMaps[rm.Ref]} {
		if got == nil || !got.cancelPending || got.State != receiverAvailable || got.NextOffset != 0 {
			t.Fatalf("visible reset was rolled back: %+v", got)
		}
	}
	syncMappingsDir = original
	reopened.tickReceiverMappings()
	if _, err := os.Stat(rm.PartialPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial still present: %v", err)
	}
}

func TestCancelledPartialSurvivesRestartUntilRemoved(t *testing.T) {
	m, rm := receiverWithFile(t, receiverWaitingRoute)
	ref, path, oldGen := rm.Ref, rm.PartialPath, rm.Generation
	// A nonempty directory cannot be removed with os.Remove on any platform.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	block := filepath.Join(path, "busy")
	if err := os.WriteFile(block, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := m.CancelDownloadRef(ref); err == nil || rm.Generation == oldGen {
		t.Fatalf("unlink failure was not observable or generation unchanged: %v", err)
	}
	m = reopenReceiverManager(t, m)
	rm = m.receiverMaps[ref]
	if rm == nil || rm.State != receiverAvailable || !rm.cancelPending || rm.BytesReceived != 0 {
		t.Fatalf("lost pending cancellation: %+v", rm)
	}
	if m.CancelDownloadRef(ref) == nil || m.StartDownloadRef(ref) == nil {
		t.Fatal("a repeated unlink failure was ignored")
	}
	stale := receiverTickAction{kind: actionCleanupCancelled, fileID: ref, generation: rm.Generation, partialPath: path}
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	m.tickReceiverMappings()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial not removed after recovery: %v", err)
	}
	if reopenReceiverManager(t, m).receiverMaps[ref].cancelPending {
		t.Fatal("retained a finished cancellation")
	}
	if err := m.StartDownloadRef(ref); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	m.executeReceiverAction(stale)
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("late retry removed new bytes: %q, %v", data, err)
	}
}

func TestCancellationFinalSaveMustPrecedePathReuse(t *testing.T) {
	m, rm := receiverWithFile(t, receiverDownloading)
	tmp := m.mappingsPath + ".tmp"
	original := syncDirectory
	defer func() { syncDirectory = original }()
	// Permit recording the cancellation, then fail only its final write.
	syncDirectory = func(dir string) error {
		if err := original(dir); err != nil {
			return err
		}
		return os.Mkdir(tmp, 0700)
	}
	err := m.CancelDownloadRef(rm.Ref)
	syncDirectory = original
	if err == nil || !strings.Contains(err.Error(), "finish download cancellation") {
		t.Fatalf("final save failure: %v", err)
	}
	if !rm.cancelPending || m.StartDownloadRef(rm.Ref) == nil {
		t.Fatal("allowed reuse while the previous cancellation is still on disk")
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	m.sendCommand = func(domain.PeerIdentity, domain.FileCommandPayload) error { return nil }
	if err := m.StartDownloadRef(rm.Ref); err != nil {
		t.Fatal(err)
	}
	if got := reopenReceiverManager(t, m).receiverMaps[rm.Ref]; got == nil || got.cancelPending || got.State != receiverDownloading {
		t.Fatalf("restart after cancellation did not commit: %+v", got)
	}
}

func TestManualCancelRetryCannotCancelNextDownload(t *testing.T) {
	m, rm := receiverWithFile(t, receiverDownloading)
	m.sendCommand = func(domain.PeerIdentity, domain.FileCommandPayload) error { return nil }
	original := syncDirectory
	syncDirectory = func(string) error { return errors.New("unlink sync failed") }
	err := m.CancelDownloadRef(rm.Ref)
	syncDirectory = original
	if err == nil || !rm.cancelPending {
		t.Fatalf("failed to arrange pending cancellation: %v", err)
	}
	gen := rm.Generation
	beforeCancelRetryHook = func() {
		// The maintenance pass wins the stripe, then the user restarts.
		m.tickReceiverMappings()
		if err := m.StartDownloadRef(rm.Ref); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(rm.PartialPath, []byte("new"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	defer func() { beforeCancelRetryHook = nil }()
	if err := m.CancelDownloadRef(rm.Ref); err != nil {
		t.Fatal(err)
	}
	if rm.State != receiverDownloading || rm.Generation != gen || rm.cancelPending {
		t.Fatalf("manual retry reset a later attempt: %+v", rm)
	}
	if data, err := os.ReadFile(rm.PartialPath); err != nil || string(data) != "new" {
		t.Fatalf("late retry removed new bytes: %q, %v", data, err)
	}
}

func TestCancelAvailableRejectsWithoutWaitingForStripe(t *testing.T) {
	m, rm := receiverWithFile(t, receiverAvailable)
	release := m.lockPartialPath(rm.PartialPath)
	defer release()
	done := make(chan error, 1)
	go func() { done <- m.CancelDownloadRef(rm.Ref) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancel accepted an idle receiver")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancel of an idle receiver waited for the stripe")
	}
}
