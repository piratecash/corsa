package filetransfer

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// ---------------------------------------------------------------------------
// Persistable transfer entry
// ---------------------------------------------------------------------------

// persistedTransferEntry is the on-disk representation of a single file
// transfer mapping (sender or receiver). It captures all fields needed to
// resume or display transfer state after a node restart.
//
// Design rationale:
//   - Single struct for both roles avoids divergent schemas. The Role field
//     distinguishes sender from receiver.
//   - TransmitPath is stored only for senders (points to <dataDir>/transmit/<hash>.<ext>).
//   - Retry-related fields are stored only for receivers in waiting_ack state.
//   - time.Time fields serialize as RFC 3339 via json.Marshal default behavior.
//   - time.Duration fields serialize as nanosecond int64 (json.Marshal default).
type persistedTransferEntry struct {
	Ref         *domain.MessageRef `json:"message_ref,omitempty"`
	PartialPath string             `json:"partial_path,omitempty"`
	// Common fields.
	FileID      domain.FileID       `json:"file_id"`
	FileHash    string              `json:"file_hash"`
	FileName    string              `json:"file_name"`
	FileSize    uint64              `json:"file_size"`
	ContentType string              `json:"content_type"`
	Peer        domain.PeerIdentity `json:"peer"`  // recipient (sender role) or sender (receiver role)
	Role        string              `json:"role"`  // "sender" or "receiver"
	State       string              `json:"state"` // senderState or receiverState as string
	CreatedAt   time.Time           `json:"created_at"`
	CompletedAt time.Time           `json:"completed_at,omitempty"`

	// Sender-specific.
	BytesServed   uint64    `json:"bytes_served,omitempty"`
	ProgressBytes uint64    `json:"progress_bytes,omitempty"`
	LastServedAt  time.Time `json:"last_served_at,omitempty"`
	TransmitPath  string    `json:"transmit_path,omitempty"`
	PreServeState string    `json:"pre_serve_state,omitempty"`

	// Receiver-specific.
	CancelPending    bool          `json:"cancel_pending,omitempty"`
	BytesReceived    uint64        `json:"bytes_received,omitempty"`
	NextOffset       uint64        `json:"next_offset,omitempty"`
	ChunkSize        uint32        `json:"chunk_size,omitempty"`
	LastChunkAt      time.Time     `json:"last_chunk_at,omitempty"`
	ChunkRetries     int           `json:"chunk_retries,omitempty"`
	RetryCount       int           `json:"retry_count,omitempty"`
	RetryBackoff     time.Duration `json:"retry_backoff,omitempty"`
	DownloadedSentAt time.Time     `json:"downloaded_sent_at,omitempty"`
	CompletedPath    string        `json:"completed_path,omitempty"`

	// Shared: epoch of the current serving run. For senders it is the
	// monotonic counter bumped on every genuine transition into
	// senderServing; for receivers it is the most recent value observed
	// from a chunk_response (echoed back in file_downloaded). Must survive
	// restart so that the epoch counter remains strictly monotonic across
	// process lifetimes — otherwise a post-restart re-download could
	// collide with a still-live stale file_downloaded from a prior run.
	// Omitted when zero (no run recorded).
	ServingEpoch uint64 `json:"serving_epoch,omitempty"`
}

// persistedCleanup is one erasure a deletion still owes — see
// cleanup_intents.go. It rides the same file as the mappings so that
// dropping a mapping and recording what must now be erased are ONE write:
// any other arrangement has a window in which the files are unreachable
// and nothing knows they should be gone.
type persistedCleanup struct {
	Ref    *domain.MessageRef `json:"message_ref,omitempty"`
	FileID domain.FileID      `json:"file_id"`
	// The singular fields are what files written before an erasure could owe
	// SEVERAL files carried. They are read and folded into the lists below, and
	// no longer written: a file id can be given more to erase than it was first
	// told, and one slot per kind loses whichever came first.
	TransmitHash  string `json:"transmit_hash,omitempty"`
	CompletedPath string `json:"completed_path,omitempty"`
	PartialPath   string `json:"partial_path,omitempty"`
	FileHash      string `json:"file_hash,omitempty"`

	TransmitHashes []string            `json:"transmit_hashes,omitempty"`
	Downloads      []persistedDownload `json:"downloads,omitempty"`
	Partials       []string            `json:"partials,omitempty"`

	NotedAt       time.Time `json:"noted_at"`
	Attempts      int       `json:"attempts,omitempty"`
	NextAttemptAt time.Time `json:"next_attempt_at,omitempty"`
}

// persistedDownload is one receiver-side file an erasure owes. Path is empty
// for a message deleted while its download was still being verified — the name
// and the content are what find that file afterwards.
type persistedDownload struct {
	Path string `json:"path,omitempty"`
	Name string `json:"name,omitempty"`
	Hash string `json:"hash,omitempty"`
}

// persistedTransferFile is the top-level JSON structure written to disk.
type persistedTransferFile struct {
	ProgressID string                   `json:"progress_id,omitempty"`
	Version    int                      `json:"version"`
	UpdatedAt  time.Time                `json:"updated_at"`
	Transfers  []persistedTransferEntry `json:"transfers"`
	// Cleanups is absent in files written before durable cleanup existed;
	// an older binary reading a newer file ignores it, which costs it
	// nothing it had before.
	Cleanups []persistedCleanup `json:"cleanups,omitempty"`
}

const persistVersion = 2

// ---------------------------------------------------------------------------
// Conversion: in-memory ↔ persisted
// ---------------------------------------------------------------------------

func senderMappingToEntry(m *senderFileMapping) persistedTransferEntry {
	return persistedTransferEntry{
		Ref:           &m.Ref,
		FileID:        m.FileID,
		FileHash:      m.FileHash,
		FileName:      m.FileName,
		FileSize:      m.FileSize,
		ContentType:   m.ContentType,
		Peer:          m.Recipient,
		Role:          "sender",
		State:         string(m.State),
		CreatedAt:     m.CreatedAt,
		CompletedAt:   m.CompletedAt,
		BytesServed:   m.BytesServed,
		ProgressBytes: m.ProgressBytes,
		LastServedAt:  m.LastServedAt,
		TransmitPath:  m.TransmitPath,
		PreServeState: string(m.PreServeState),
		ServingEpoch:  m.ServingEpoch,
	}
}

func receiverMappingToEntry(m *receiverFileMapping) persistedTransferEntry {
	return persistedTransferEntry{
		Ref:              &m.Ref,
		PartialPath:      m.PartialPath,
		CancelPending:    m.cancelPending,
		FileID:           m.FileID,
		FileHash:         m.FileHash,
		FileName:         m.FileName,
		FileSize:         m.FileSize,
		ContentType:      m.ContentType,
		Peer:             m.Sender,
		Role:             "receiver",
		State:            string(m.State),
		CreatedAt:        m.CreatedAt,
		CompletedAt:      m.CompletedAt,
		BytesReceived:    m.BytesReceived,
		NextOffset:       m.NextOffset,
		ChunkSize:        m.ChunkSize,
		LastChunkAt:      m.LastChunkAt,
		ChunkRetries:     m.ChunkRetries,
		RetryCount:       m.DownloadedRetries,
		RetryBackoff:     m.DownloadedBackoff,
		DownloadedSentAt: m.DownloadedSentAt,
		CompletedPath:    m.CompletedPath,
		ServingEpoch:     m.ServingEpoch,
	}
}

func entryToSenderMapping(e persistedTransferEntry) *senderFileMapping {
	progressBytes := e.ProgressBytes
	if progressBytes == 0 && e.BytesServed > 0 {
		progressBytes = e.BytesServed
		if progressBytes > e.FileSize {
			progressBytes = e.FileSize
		}
	}
	return &senderFileMapping{
		Ref:           *e.Ref,
		FileID:        e.FileID,
		FileHash:      e.FileHash,
		FileName:      e.FileName,
		FileSize:      e.FileSize,
		ContentType:   e.ContentType,
		Recipient:     e.Peer,
		State:         senderState(e.State),
		PreServeState: senderState(e.PreServeState),
		CreatedAt:     e.CreatedAt,
		CompletedAt:   e.CompletedAt,
		BytesServed:   e.BytesServed,
		ProgressBytes: progressBytes,
		LastServedAt:  e.LastServedAt,
		TransmitPath:  e.TransmitPath,
		ServingEpoch:  e.ServingEpoch,
	}
}

func entryToReceiverMapping(e persistedTransferEntry) *receiverFileMapping {
	rm := &receiverFileMapping{
		Ref:               *e.Ref,
		PartialPath:       e.PartialPath,
		cancelPending:     e.CancelPending && receiverState(e.State) == receiverAvailable,
		FileID:            e.FileID,
		FileHash:          e.FileHash,
		FileName:          e.FileName,
		FileSize:          e.FileSize,
		ContentType:       e.ContentType,
		Sender:            e.Peer,
		State:             receiverState(e.State),
		CreatedAt:         e.CreatedAt,
		CompletedAt:       e.CompletedAt,
		BytesReceived:     e.BytesReceived,
		NextOffset:        e.NextOffset,
		ChunkSize:         e.ChunkSize,
		LastChunkAt:       e.LastChunkAt,
		ChunkRetries:      e.ChunkRetries,
		DownloadedRetries: e.RetryCount,
		DownloadedBackoff: e.RetryBackoff,
		DownloadedSentAt:  e.DownloadedSentAt,
		CompletedPath:     e.CompletedPath,
		ServingEpoch:      e.ServingEpoch,
	}
	normalizeReceiverMapping(rm)
	return rm
}

// ---------------------------------------------------------------------------
// Save / Load
// ---------------------------------------------------------------------------

// saveMappingsLocked writes the current sender and receiver maps to disk as
// an atomic JSON file (write to temp → rename). Must be called with m.mu held.
func (m *Manager) saveMappingsLocked() {
	if err := m.saveMappingsLockedErr(); err != nil {
		log.Error().Err(err).Str("path", m.mappingsPath).
			Msg("file_transfer: save mappings failed")
	}
}

// saveMappingsLockedErr persists all sender and receiver mappings to disk
// and returns an error if the write fails. Used by Commit where a persist
// failure must be observable so the caller can roll back the in-memory state.
// Must be called with m.mu held.
func (m *Manager) saveMappingsLockedErr() error {
	if m.startupErr != nil {
		return m.startupErr
	}
	if m.mappingsPath == "" {
		m.cleanupsDirty = false
		return nil
	}

	// Invalidate old slots before attempting a replacement. Even a failed
	// save can leave a new index visible if only the directory sync failed.
	// In that case the next block must publish a full baseline again.
	hadProgress := len(m.progress.Changes) != 0
	m.progress.slots = nil
	var next transferProgress
	entries := make([]persistedTransferEntry, 0, len(m.senderMaps)+len(m.receiverMaps))
	for _, sm := range m.senderMaps {
		entry := senderMappingToEntry(sm)
		next.index(len(entries), &entry)
		entries = append(entries, entry)
	}
	for _, rm := range m.receiverMaps {
		entry := receiverMappingToEntry(rm)
		next.index(len(entries), &entry)
		entries = append(entries, entry)
	}

	cleanups := make([]persistedCleanup, 0, len(m.pendingCleanups))
	for _, intent := range m.pendingCleanups {
		downloads := make([]persistedDownload, 0, len(intent.Downloads))
		for _, download := range intent.Downloads {
			downloads = append(downloads, persistedDownload(download))
		}
		written := persistedCleanup{
			Ref:            &intent.Ref,
			FileID:         domain.FileID(intent.Ref.ID),
			TransmitHashes: intent.TransmitHashes,
			Downloads:      downloads,
			Partials:       intent.Partials,
			NotedAt:        intent.NotedAt,
			Attempts:       intent.Attempts,
			NextAttemptAt:  intent.NextAttemptAt,
		}
		// The singular fields are filled in as well while the erasure owes one
		// of a kind, which is the ordinary case. They are what a PREVIOUS build
		// reads: without them a downgrade would load the file, find no work in
		// it, and leave the files of a deleted message on disk with nothing
		// left that knows they should go. An erasure that owes several is
		// beyond what those fields can say, and an old build reading it recovers
		// what it can — nothing — which is why they are written whenever they
		// can carry the whole truth.
		if len(intent.TransmitHashes) == 1 {
			written.TransmitHash = intent.TransmitHashes[0]
		}
		if len(intent.Partials) == 1 {
			written.PartialPath = intent.Partials[0]
		}
		if len(downloads) == 1 && downloads[0].Path != "" {
			written.CompletedPath = downloads[0].Path
			written.FileHash = downloads[0].Hash
		}
		cleanups = append(cleanups, written)
	}

	pf := persistedTransferFile{
		ProgressID: next.IndexID,
		Version:    persistVersion,
		UpdatedAt:  time.Now(),
		Transfers:  entries,
		Cleanups:   cleanups,
	}

	if err := atomicWriteJSON(m.mappingsPath, pf); err != nil {
		return err
	}
	m.progress = next
	if hadProgress {
		// The new index already contains every change and cannot read
		// this older revision, even if its removal fails.
		if err := os.Remove(m.progressPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Warn().Err(err).Msg("file_transfer: obsolete progress file remains")
		}
	}
	// Every save includes the entire set of cleanup revisions.
	m.cleanupsDirty = false
	return nil
}

// loadMappings restores persisted sender and receiver mappings from disk.
// Called once during initialization, before Start().
//
// Returns activeHashes — ref counts from non-tombstone sender mappings —
// so ValidateOnStartup can rebuild the FileStore ref table.
func (m *Manager) loadMappings() (activeHashes map[string]int) {
	if m.mappingsPath == "" {
		return nil
	}

	data, err := os.ReadFile(m.mappingsPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		m.startupErr = fmt.Errorf("read file transfer mappings: %w", err)
		log.Warn().Err(err).Str("path", m.mappingsPath).
			Msg("file_transfer: read mappings file failed")
		return nil
	}

	var pf persistedTransferFile
	if err := json.Unmarshal(data, &pf); err != nil {
		m.startupErr = fmt.Errorf("decode file transfer mappings: %w", err)
		log.Error().Err(err).Str("path", m.mappingsPath).
			Msg("file_transfer: refusing malformed mappings file")
		return nil
	}

	if pf.Version != 1 && pf.Version != persistVersion {
		m.startupErr = fmt.Errorf("unsupported file transfer mappings version %d", pf.Version)
		log.Warn().
			Int("file_version", pf.Version).
			Int("expected_version", persistVersion).
			Str("path", m.mappingsPath).
			Msg("file_transfer: refusing unsupported mappings version")
		return nil
	}

	if err := m.preparePersistedRefs(&pf); err != nil {
		m.startupErr = err
		return nil
	}
	if err := m.restoreProgress(&pf); err != nil {
		m.startupErr = fmt.Errorf("read transfer progress: %w", err)
		return nil
	}
	activeHashes = make(map[string]int)
	senderRepaired := false

	// The erasures the last process did not finish. Restored before any
	// mapping, so nothing can re-acquire a blob an intent is about to
	// purge without first taking a ref — which is exactly what
	// PurgeUnreferenced then declines to touch.
	for _, entry := range pf.Cleanups {
		if m.pendingCleanups == nil {
			m.pendingCleanups = make(map[domain.MessageRef]*pendingCleanup, len(pf.Cleanups))
		}
		restored := &pendingCleanup{
			Ref:            *entry.Ref,
			TransmitHashes: entry.TransmitHashes,
			Partials:       entry.Partials,
			NotedAt:        entry.NotedAt,
			Attempts:       entry.Attempts,
			NextAttemptAt:  entry.NextAttemptAt,
		}
		for _, download := range entry.Downloads {
			restored.Downloads, _ = addDownload(restored.Downloads, pendingDownload(download))
		}
		// A file written by an older build carries one of each, and a file
		// written by this one carries them TWICE — once in the lists, once in
		// the singular fields a previous build can read. Folded in either way:
		// the adders match on value, so the duplicate collapses and an older
		// file's only copy is not lost.
		restored.TransmitHashes, _ = addString(restored.TransmitHashes, entry.TransmitHash)
		restored.Partials, _ = addString(restored.Partials, entry.PartialPath)
		if entry.CompletedPath != "" {
			restored.Downloads, _ = addDownload(restored.Downloads, pendingDownload{
				Path: entry.CompletedPath,
				Hash: entry.FileHash,
			})
		}
		m.pendingCleanups[*entry.Ref] = restored
	}
	if len(pf.Cleanups) > 0 {
		// The previous process might have stopped between rename and
		// directory sync. Confirm the restored revision before unlinking.
		m.cleanupsDirty = true
		log.Info().Int("pending", len(pf.Cleanups)).
			Msg("file_transfer: restored unfinished attachment erasures")
	}

	for i, entry := range pf.Transfers {
		if pf.ProgressID != "" {
			m.progress.index(i, &entry)
		}
		switch entry.Role {
		case "sender":
			sm := entryToSenderMapping(entry)

			// Validate state before inserting into the state machine.
			if _, ok := validSenderStates[sm.State]; !ok {
				log.Warn().
					Str("file_id", logID(string(sm.FileID))).
					Str("state", string(sm.State)).
					Msg("file_transfer: persisted sender entry has unknown state, skipping")
				continue
			}

			// Validate PreServeState: stall reclaim restores
			// sm.State = sm.PreServeState, so an invalid value would
			// move the mapping into an arbitrary state string. Clear
			// it — the reclaim fallback treats empty as senderAnnounced.
			if sm.PreServeState != "" {
				if _, ok := validSenderStates[sm.PreServeState]; !ok {
					log.Warn().
						Str("file_id", logID(string(sm.FileID))).
						Str("pre_serve_state", string(sm.PreServeState)).
						Msg("file_transfer: persisted sender entry has invalid pre_serve_state, clearing")
					sm.PreServeState = ""
					senderRepaired = true
				}
			}

			// Validate hash before using it as a ref-count key or glob pattern.
			if err := domain.ValidateFileHash(sm.FileHash); err != nil {
				log.Warn().Err(err).
					Str("file_id", logID(string(sm.FileID))).
					Msg("file_transfer: persisted sender entry has invalid file hash, skipping")
				continue
			}

			// Sanitize persisted file name — the JSON file could be tampered with.
			sm.FileName = domain.SanitizeFileName(sm.FileName)

			// All sender mappings except tombstone hold a ref to the transmit
			// file. The blob must remain on disk as long as the DM message
			// exists — another device or re-download may request the file.
			//
			// If the blob is missing (crash or external deletion), tombstone
			// the mapping so loadMappings records the loss. The blob is NOT
			// deleted here — it may not exist at all, or may belong to
			// another process. Runtime resurrection in validateChunkRequest
			// will recover the mapping if the blob reappears later.
			if sm.State != senderTombstone {
				if m.store != nil && !m.store.HasFile(sm.FileHash) {
					log.Warn().
						Str("file_id", logID(string(sm.FileID))).
						Str("file_hash", sm.FileHash).
						Str("prev_state", string(sm.State)).
						Msg("file_transfer: sender mapping has no transmit file on disk, tombstoning")
					sm.State = senderTombstone
					// PreServeState is only meaningful for senderServing; a
					// tombstone must not carry a stale serving origin around.
					sm.PreServeState = ""
					sm.CompletedAt = time.Now()
					senderRepaired = true
				} else {
					activeHashes[sm.FileHash]++
				}
			} else {
				// Tombstone with blob on disk: the blob has reappeared
				// (re-send of same content, manual restore, etc.).
				// Resurrect to completed so the file can be served again.
				if m.store != nil && m.store.HasFile(sm.FileHash) {
					log.Info().
						Str("file_id", logID(string(sm.FileID))).
						Str("file_hash", sm.FileHash).
						Msg("file_transfer: tombstone sender has transmit file on disk, resurrecting to completed")
					sm.State = senderCompleted
					// Same invariant: senderCompleted does not carry
					// PreServeState; the next chunk_request will capture
					// the pre-serve state under lock when promoting to
					// senderServing.
					sm.PreServeState = ""
					// Reset CompletedAt to now so the 30-day tombstoneTTL
					// in tickSenderMappings restarts from the resurrection
					// moment. Without this, an old tombstone (CompletedAt
					// weeks ago) resurrected at startup would be purged on
					// the very next maintenance tick, defeating the
					// resurrection path for older entries.
					sm.CompletedAt = time.Now()
					senderRepaired = true
					activeHashes[sm.FileHash]++
				}
				// Tombstone without blob: no ref, no cleanup — blob
				// deletion happens only via identity/message removal.
			}

			// A tampered/corrupted transfers.json could carry an empty or
			// all-zero peer (the zero identity). Such a mapping has no valid
			// counterparty — refuse it rather than register a peer-less entry.
			if sm.Recipient.IsZero() {
				log.Warn().
					Str("file_id", logID(string(sm.FileID))).
					Msg("file_transfer: persisted sender entry has empty peer, skipping")
				continue
			}

			sm.restored = true
			m.senderMaps[sm.Ref] = sm

		case "receiver":
			rm := entryToReceiverMapping(entry)

			// Validate state before inserting into the state machine.
			if _, ok := validReceiverStates[rm.State]; !ok {
				log.Warn().
					Str("file_id", logID(string(rm.FileID))).
					Str("state", string(rm.State)).
					Msg("file_transfer: persisted receiver entry has unknown state, skipping")
				continue
			}

			// A tampered/corrupted transfers.json could carry an empty or
			// all-zero peer (the zero identity). Refuse a peer-less mapping.
			if rm.Sender.IsZero() {
				log.Warn().
					Str("file_id", logID(string(rm.FileID))).
					Msg("file_transfer: persisted receiver entry has empty peer, skipping")
				continue
			}

			// Re-apply the same metadata checks enforced by RegisterFileReceive
			// at the network boundary. A tampered or corrupted transfers.json
			// must not resurrect entries that runtime code would refuse to register.
			if err := domain.ValidateFileHash(rm.FileHash); err != nil {
				log.Warn().Err(err).
					Str("file_id", logID(string(rm.FileID))).
					Msg("file_transfer: persisted receiver entry has invalid file hash, skipping")
				continue
			}
			if rm.FileSize == 0 {
				log.Warn().
					Str("file_id", logID(string(rm.FileID))).
					Msg("file_transfer: persisted receiver entry has zero file size, skipping")
				continue
			}

			// Sanitize persisted file name — the JSON file could be tampered with.
			rm.FileName = domain.SanitizeFileName(rm.FileName)

			if rm.FileName == "unnamed" && strings.TrimSpace(entry.FileName) == "" {
				log.Warn().
					Str("file_id", logID(string(rm.FileID))).
					Msg("file_transfer: persisted receiver entry has empty file name, skipping")
				continue
			}

			// Backfill CompletedPath for entries persisted before the field
			// was added. Without this, cleanup cannot locate the downloaded
			// file on disk.
			rm.CompletedPath = m.backfillCompletedPath(rm)
			// Validate that CompletedPath (from JSON or backfill) stays inside downloads.
			if rm.CompletedPath != "" && m.downloadDir != "" {
				if err := ensureWithinDir(m.downloadDir, rm.CompletedPath); err != nil {
					log.Warn().
						Str("file_id", logID(string(rm.FileID))).
						Str("path", rm.CompletedPath).
						Msg("file_transfer: persisted completed_path escapes download dir, clearing")
					rm.CompletedPath = ""
				}
			}
			// Assign a unique generation so deferred actions created for
			// this mapping can be distinguished from actions belonging to
			// a future re-registration of the same fileID.
			m.nextGeneration++
			rm.Generation = m.nextGeneration
			m.receiverMaps[rm.Ref] = rm
			// A previous process may have observed a directory-sync failure
			// after rename. Confirm durability once before any pending unlink.
			if rm.cancelPending {
				m.cleanupsDirty = true
			}

		default:
			log.Warn().Str("role", entry.Role).Str("file_id", logID(string(entry.FileID))).
				Msg("file_transfer: unknown role in persisted entry, skipping")
		}
	}

	// Reconcile orphaned receiverVerifying entries. A crash between
	// os.Rename (moving .part → downloads) and persisting receiverWaitingAck
	// leaves the mapping in receiverVerifying with the completed file already
	// on disk. Without recovery, the transfer is stuck forever.
	//
	// Strategy:
	//   1. If the completed file exists in downloads → promote to waitingAck
	//      (same as if the rename+persist had completed atomically).
	//   2. If the .part file exists → reset to downloading so the retry loop
	//      can re-verify or re-download from the current offset.
	//   3. Neither file exists → mark failed (unrecoverable).
	repaired := m.reconcileVerifyingOnStartup()

	// Persist repaired states so the next restart does not re-reconcile from
	// stale disk state. Without this, tombstoned/failed entries get CompletedAt
	// reset on every boot and the retention TTL never ages out on disk.
	if repaired || senderRepaired {
		m.saveMappingsLocked()
	}

	log.Info().
		Int("sender_count", len(m.senderMaps)).
		Int("receiver_count", len(m.receiverMaps)).
		Bool("receiver_reconciled", repaired).
		Bool("sender_reconciled", senderRepaired).
		Msg("file_transfer: loaded persisted mappings")

	return activeHashes
}

// reconcileVerifyingOnStartup recovers receiver mappings that were persisted
// in receiverVerifying state — indicating a crash during onDownloadComplete.
// Returns true if any mapping was repaired so the caller can persist the
// updated state immediately. Called once during loadMappings, before Start().
// No lock needed because background goroutines have not been launched yet.
func (m *Manager) reconcileVerifyingOnStartup() bool {
	repaired := false
	for _, rm := range m.receiverMaps {
		if rm.State != receiverVerifying {
			continue
		}

		repaired = true

		// Case 1: the final rename completed but the state update was lost.
		// Probe the downloads directory for the completed file.
		completedPath := resolveExistingDownload(m.downloadDir, rm.FileName, rm.FileHash)
		if completedPath != "" {
			rm.State = receiverWaitingAck
			rm.CompletedPath = completedPath
			rm.DownloadedSentAt = time.Time{} // will fire on next tickReceiverMappings tick
			rm.DownloadedBackoff = initialRetryTimeout
			log.Info().
				Str("file_id", logID(string(rm.FileID))).
				Str("path", completedPath).
				Msg("file_transfer: reconciled verifying → waiting_ack (completed file found)")
			continue
		}

		// Case 2: the rename did not happen — the .part file may still exist.
		// Reset to waitingRoute so the retry loop can re-request chunks from
		// the current offset (or 0 if the partial file is gone/truncated/oversized).
		partialPath := rm.PartialPath
		if info, err := os.Stat(partialPath); err == nil {
			partialSize := uint64(info.Size())

			// A .part larger than FileSize is corrupted or tampered.
			// Restart from scratch — the stale file will be truncated by
			// prepareResumeLocked when the resume fires.
			if partialSize > rm.FileSize {
				log.Warn().
					Str("file_id", logID(string(rm.FileID))).
					Uint64("partial_size", partialSize).
					Uint64("file_size", rm.FileSize).
					Msg("file_transfer: partial file exceeds file size, resetting to offset 0")
				partialSize = 0
			}

			// Clear any stale CompletedPath that may have been persisted or
			// backfilled unconditionally: this branch established that no
			// completed file exists on disk, so CompletedPath must not leak
			// into later cleanup paths (e.g. CleanupPeerTransfers) where it
			// could delete an unrelated file in the downloads directory.
			rm.CompletedPath = ""
			rm.State = receiverWaitingRoute
			// A crash can leave a complete but unverified partial. Re-fetch
			// its last chunk to trigger verification. A request at EOF
			// would be permanently rejected by the sender.
			if partialSize == rm.FileSize && partialSize > 0 {
				chunk := uint64(rm.ChunkSize)
				if chunk == 0 {
					chunk = uint64(domain.DefaultChunkSize)
				}
				partialSize = (partialSize - 1) / chunk * chunk
			}
			rm.NextOffset = partialSize
			rm.BytesReceived = partialSize
			log.Info().
				Str("file_id", logID(string(rm.FileID))).
				Uint64("offset", rm.NextOffset).
				Msg("file_transfer: reconciled verifying → waiting_route (partial file found)")
			continue
		}

		// Case 3: neither file exists — unrecoverable without re-announce.
		// Same rationale as Case 2: zero CompletedPath so stale backfilled
		// state cannot be mistaken for a real completed download later.
		rm.CompletedPath = ""
		rm.State = receiverFailed
		rm.CompletedAt = time.Now()
		log.Warn().
			Str("file_id", logID(string(rm.FileID))).
			Msg("file_transfer: reconciled verifying → failed (no files on disk)")
	}
	return repaired
}

// ---------------------------------------------------------------------------
// Atomic JSON write
// ---------------------------------------------------------------------------

// A failed directory sync leaves the new file visible. Callers must
// never roll memory back to an older mapping in that case.
type mappingSyncError struct{ error }

func (e *mappingSyncError) Unwrap() error { return e.error }

// atomicWriteJSON marshals v to indented JSON and writes it durably: into a
// temporary file in the same directory, flushed to the platter, then renamed
// over the target, and the directory flushed after the rename.
//
// The rename alone gives ATOMICITY — a reader sees the old file or the new one,
// never half of one. It does not give DURABILITY, and here the two are not
// interchangeable: this file records which attachments belong to which message,
// and it is written right after the message's deletion has committed in SQLite.
// Without the flushes, a power cut in that window brings back a mapping — and
// with it a file on disk — for a message the database no longer has and nobody
// will ever ask about again. An fsync per state change is affordable at the rate
// a person sends files.
func atomicWriteJSON(path string, v interface{}) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %s: %w", dir, err)
	}

	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal JSON: %w", err)
	}

	tmpPath := path + ".tmp"
	if err := writeFileSynced(tmpPath, data); err != nil {
		return err
	}

	if err := os.Rename(tmpPath, path); err != nil {
		// Clean up temp file on rename failure.
		if removeErr := os.Remove(tmpPath); removeErr != nil {
			log.Warn().Err(removeErr).Str("path", tmpPath).
				Msg("file_transfer: remove temp file failed during cleanup")
		}
		return fmt.Errorf("rename temp to target: %w", err)
	}

	// The rename itself is a directory operation, and an unflushed directory
	// can lose it while keeping both files — the old content back under the
	// old name.
	if err := syncMappingsDir(dir); err != nil {
		return &mappingSyncError{err}
	}
	return nil
}

// writeFileSynced writes the whole content and flushes it before returning.
func writeFileSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("flush temp file: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	return nil
}

// syncDir flushes a directory entry so a rename survives a power cut.
//
// Not every platform lets a directory be opened or flushed — Windows does not,
// and some filesystems answer EINVAL — and there the rename's durability is the
// filesystem's business. Those refusals are tolerated BY NAME.
//
// Anything else is reported. A blanket "flush failed, carry on" would turn a
// disk that is failing (EIO) into a success, and the caller would tell the user
// their attachment record is safely written when it is not.
// syncDirectory is syncDir behind a seam. The erasure paths report an unlink as
// finished only once the directory entry is on disk, and a test that pins that
// ordering has to be able to make the flush fail — no portable filesystem
// operation does it on demand.
var syncDirectory = syncDir
var syncMappingsDir = syncDir

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		if unsupportedDirSync(err) {
			log.Debug().Err(err).Str("dir", dir).
				Msg("file_transfer: directory flushing is unsupported here; relying on the filesystem")
			return nil
		}
		return fmt.Errorf("open directory for flushing: %w", err)
	}
	defer func() { _ = handle.Close() }()

	if err := handle.Sync(); err != nil {
		if unsupportedDirSync(err) {
			log.Debug().Err(err).Str("dir", dir).
				Msg("file_transfer: directory flushing is unsupported here; relying on the filesystem")
			return nil
		}
		return fmt.Errorf("flush directory: %w", err)
	}
	return nil
}

// unsupportedDirSync reports the errors that mean "this platform does not do
// that", as opposed to "the disk is in trouble".
func unsupportedDirSync(err error) bool {
	return errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOTSUP) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, os.ErrPermission)
}

// TransfersMappingsPath builds the identity-scoped path for the transfers JSON
// file, following the same naming convention as chatlog:
//
//	<dataDir>/transfers-<identity_short>-<port>.json
//
// This allows multiple node identities on the same machine to coexist without
// collisions. The file sits alongside identity-*.json, trust-*.json, etc.
func TransfersMappingsPath(dataDir string, identityAddr domain.PeerIdentity, listenAddress domain.ListenAddress) string {
	short := identityAddr.String()
	if len(short) > 8 {
		short = short[:8]
	}

	port := "default"
	addr := string(listenAddress)
	if idx := strings.LastIndex(addr, ":"); idx >= 0 && idx < len(addr)-1 {
		port = addr[idx+1:]
	}

	fileName := fmt.Sprintf("transfers-%s-%s.json", short, port)
	return filepath.Join(dataDir, fileName)
}

// preparePersistedRefs validates the complete ownership graph before any map
// or blob refcount is restored. A malformed duplicate cannot silently replace
// another owner. Legacy cleanup entries remain artifact erasures, never an
// ID wildcard over current message mappings.
func (m *Manager) preparePersistedRefs(pf *persistedTransferFile) error {
	type persistedOwner struct {
		Ref  domain.MessageRef
		Role string
	}
	seen := make(map[persistedOwner]struct{}, len(pf.Transfers))
	paths := make(map[string]domain.MessageRef)
	for i := range pf.Transfers {
		e := &pf.Transfers[i]
		if e.Role != "sender" && e.Role != "receiver" {
			return fmt.Errorf("invalid persisted transfer role")
		}
		if e.FileID == "" || e.Peer.IsZero() || m.ownerAddress() == "" {
			return fmt.Errorf("persisted transfer lacks its original owner")
		}
		expected := m.receiverRef(e.FileID, e.Peer)
		if e.Role == "sender" {
			expected = m.senderRef(e.FileID, e.Peer)
		}
		if e.Ref == nil {
			if pf.Version != 1 {
				return fmt.Errorf("persisted transfer lacks message reference")
			}
			e.Ref = &expected
		}
		if *e.Ref != expected {
			return fmt.Errorf("persisted transfer reference disagrees with its endpoints")
		}
		owner := persistedOwner{Ref: expected, Role: e.Role}
		if _, duplicate := seen[owner]; duplicate {
			return fmt.Errorf("duplicate persisted file message reference in role")
		}
		seen[owner] = struct{}{}
		if e.Role != "receiver" {
			continue
		}
		if e.PartialPath == "" {
			if pf.Version == 1 {
				e.PartialPath = partialDownloadPath(m.downloadDir, e.FileID)
			} else {
				e.PartialPath = m.partialPath(expected)
			}
		}
		if err := ensureWithinDir(filepath.Join(m.downloadDir, "partial"), e.PartialPath); err != nil {
			return fmt.Errorf("persisted partial ownership: %w", err)
		}
		path := canonicalPartialPath(e.PartialPath)
		canonical, legacy := m.partialPath(expected), canonicalPartialPath(partialDownloadPath(m.downloadDir, e.FileID))
		if path != canonical && path != legacy {
			return fmt.Errorf("persisted partial path does not belong to message reference")
		}
		e.PartialPath = path
		if other, claimed := paths[path]; claimed && other != expected {
			return fmt.Errorf("ambiguous persisted partial path ownership")
		}
		paths[path] = expected
	}
	cleanups := make(map[domain.MessageRef]struct{}, len(pf.Cleanups))
	for i := range pf.Cleanups {
		e := &pf.Cleanups[i]
		for j, partial := range e.Partials {
			if err := ensureWithinDir(filepath.Join(m.downloadDir, "partial"), partial); err != nil {
				return fmt.Errorf("persisted cleanup partial ownership: %w", err)
			}
			e.Partials[j] = canonicalPartialPath(partial)
		}
		if e.PartialPath != "" {
			if err := ensureWithinDir(filepath.Join(m.downloadDir, "partial"), e.PartialPath); err != nil {
				return fmt.Errorf("persisted cleanup partial ownership: %w", err)
			}
			e.PartialPath = canonicalPartialPath(e.PartialPath)
		}
		if e.Ref == nil {
			if pf.Version != 1 {
				return fmt.Errorf("persisted cleanup lacks message reference")
			}
			ref := domain.MessageRef{Topic: "file-cleanup-legacy", ID: string(e.FileID)}
			e.Ref = &ref
		}
		if e.Ref.ID == "" || e.Ref.ID != string(e.FileID) {
			return fmt.Errorf("invalid persisted cleanup identity")
		}
		if e.Ref.Topic != "file-cleanup-legacy" {
			if e.Ref.Topic != "dm" || (e.Ref.Sender != m.ownerAddress() && e.Ref.Recipient != m.ownerAddress()) || e.Ref.Sender == "" || e.Ref.Recipient == "" {
				return fmt.Errorf("invalid persisted cleanup owner")
			}
		}
		if _, duplicate := cleanups[*e.Ref]; duplicate {
			return fmt.Errorf("duplicate persisted cleanup identity")
		}
		cleanups[*e.Ref] = struct{}{}
	}
	return nil
}
