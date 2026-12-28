package filetransfer

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// ---------------------------------------------------------------------------
// Receiver state machine
// ---------------------------------------------------------------------------

// receiverState tracks a single file being downloaded from a sender.
type receiverState string

const (
	receiverAvailable    receiverState = "available"     // file_announce received, not yet downloading
	receiverDownloading  receiverState = "downloading"   // actively requesting chunks
	receiverVerifying    receiverState = "verifying"     // all chunks received, verifying hash
	receiverWaitingAck   receiverState = "waiting_ack"   // file_downloaded sent, awaiting ack
	receiverCompleted    receiverState = "completed"     // file_downloaded_ack received
	receiverFailed       receiverState = "failed"        // download failed (hash mismatch, etc.)
	receiverWaitingRoute receiverState = "waiting_route" // sender offline, paused
)

// validReceiverStates enumerates all known receiver states. Used by loadMappings
// to reject persisted entries with corrupted or unknown state strings.
var validReceiverStates = map[receiverState]struct{}{
	receiverAvailable:    {},
	receiverDownloading:  {},
	receiverVerifying:    {},
	receiverWaitingAck:   {},
	receiverCompleted:    {},
	receiverFailed:       {},
	receiverWaitingRoute: {},
}

// postValidatePreWriteMuHook is a test-only synchronization point fired
// inside HandleChunkResponse after validateChunkResponseLocked has
// captured its NextOffset/generation snapshot and released m.mu, but
// strictly BEFORE the per-mapping writeMu is acquired.
//
// In production it is nil and the call site is a single nil-check.
// The post-validation duplicate-race regression test
// (TestPostValidationDuplicateRaceDropsLoserWithoutWriting) installs a
// barrier here so it can deterministically prove that both concurrent
// handlers reached the post-validate / pre-writeMu point with the same
// NextOffset snapshot before either could win writeMu — without it,
// the test would silently degrade into the already-covered sequential
// stale-offset path if the second goroutine were scheduled late.
var postValidatePreWriteMuHook func()

// Test barrier between observing a pending cancellation and taking its stripe.
var beforeCancelRetryHook func()

// ---------------------------------------------------------------------------
// Receiver file mapping
// ---------------------------------------------------------------------------

// receiverFileMapping tracks a file being received from a specific sender.
type receiverFileMapping struct {
	Ref             domain.MessageRef
	PartialPath     string
	FileID          domain.FileID
	FileHash        string
	FileName        string
	FileSize        uint64
	ContentType     string
	Sender          domain.PeerIdentity
	State           receiverState
	CreatedAt       time.Time
	CompletedAt     time.Time
	BytesReceived   uint64
	NextOffset      uint64
	ChunkSize       uint32
	LastChunkAt     time.Time
	downloadStarted time.Time // local monotonic timing only, never persisted

	// An available mapping can still owe removal of the previous run's
	// partial. The flag is persisted with the reset and belongs to this
	// mapping only. A replacement registration never inherits it.
	cancelPending bool

	// Retry state for chunk_request resends (stall recovery).
	ChunkRetries int

	// Retry state for file_downloaded resends.
	DownloadedSentAt  time.Time
	DownloadedRetries int
	DownloadedBackoff time.Duration

	// CompletedPath is the final path after successful download and
	// verification. Used by cleanup to locate the file on disk.
	CompletedPath string

	// Generation is incremented every time the mapping is recycled
	// (re-registered or restarted for the same FileID). Deferred actions
	// capture the generation at creation time and skip execution if it has
	// changed, preventing stale cleanup from deleting a freshly created
	// .part file that belongs to a newer transfer attempt.
	Generation uint64

	// ServingEpoch is the sender's epoch observed on the most recent
	// chunk_response for this FileID. It is echoed back in file_downloaded
	// so the sender can reject stale replays from a prior serving run of
	// the same FileID (re-downloads reuse the FileID but bump the sender
	// epoch). A zero value means no epoch has been observed yet: no
	// chunk_response has arrived since the mapping was registered or reset.
	// A mapping cannot reach waiting_ack in that state against a sender
	// that records runs, because the file has at least one byte and every
	// chunk_response carries the run's epoch.
	ServingEpoch uint64

	// writePartialMu serialises writers and the verifier against the
	// partial-download file owned by this mapping. HandleChunkResponse
	// holds it across writeChunkToFile so the verifier in
	// onDownloadComplete cannot read half-written bytes; symmetrically
	// the verifier holds it across the verify→rename window so a
	// concurrent duplicate chunk cannot poison the file between
	// integrity check and os.Rename.
	//
	// Captured-by-pointer in chunkReceivePrep at validation time so the
	// lock survives mapping replacement: even if the mapping pointer is
	// removed from receiverMaps and a new mapping is added under the
	// same FileID, the old sync.Mutex is still alive (Go GC keeps it
	// while at least one chunkReceivePrep references it). The
	// post-write commit then catches the generation mismatch and the
	// orphan path is cleaned up the usual way.
	writePartialMu sync.Mutex
}

// newReceiverMapping creates a receiverFileMapping with all domain invariants
// enforced. All production code must use this constructor instead of raw
// struct literals to ensure consistent normalization. Test code may use
// literals directly when testing edge cases.
func newReceiverMapping(
	fileID domain.MessageRef,
	fileHash string,
	fileName string,
	fileSize uint64,
	contentType string,
	sender domain.PeerIdentity,
	state receiverState,
) *receiverFileMapping {
	rm := &receiverFileMapping{
		Ref:         fileID,
		FileID:      domain.FileID(fileID.ID),
		FileHash:    fileHash,
		FileName:    fileName,
		FileSize:    fileSize,
		ContentType: contentType,
		Sender:      sender,
		State:       state,
		CreatedAt:   time.Now(),
		ChunkSize:   domain.DefaultChunkSize,
	}
	return rm
}

// normalizeReceiverMapping enforces domain invariants on a restored mapping.
// Called after deserialization to fix zero/invalid values that would cause
// silent failures at runtime (e.g. ChunkSize=0 makes HandleChunkResponse
// reject every non-empty chunk as oversized).
func normalizeReceiverMapping(rm *receiverFileMapping) {
	if rm.ChunkSize == 0 {
		rm.ChunkSize = domain.DefaultChunkSize
	}
	if rm.NextOffset > rm.FileSize {
		rm.NextOffset = 0
		rm.BytesReceived = 0
	}
	if rm.BytesReceived > rm.FileSize {
		rm.BytesReceived = rm.FileSize
	}
}

// ---------------------------------------------------------------------------
// Receiver-side public operations
// ---------------------------------------------------------------------------

// RegisterFileReceive registers a new incoming file transfer after receiving
// a file_announce DM. Does not start downloading — call StartDownload.
// Returns an error if the announce metadata is invalid (malformed hash,
// empty file name, zero size) to prevent impossible-to-complete transfers
// from being persisted.
func (m *Manager) RegisterFileReceiveRef(
	fileID domain.MessageRef,
	fileHash, fileName, contentType string,
	fileSize uint64,
	sender domain.PeerIdentity,
) error {
	if err := m.validateRef(fileID, false); err != nil {
		return err
	}
	if fileID.Sender != sender.String() {
		return fmt.Errorf("receiver sender differs from message reference")
	}
	if err := domain.ValidateFileHash(fileHash); err != nil {
		return fmt.Errorf("file %s: invalid announce metadata: %w", fileID.ID, err)
	}
	if fileSize == 0 {
		return fmt.Errorf("file %s: invalid announce metadata: file size is zero", fileID.ID)
	}
	if sender.IsZero() {
		return fmt.Errorf("file %s: invalid announce metadata: zero sender identity", fileID.ID)
	}

	// Sanitize the file name at the network boundary to prevent path
	// traversal attacks. The original name arrives from the remote peer
	// inside the encrypted file_announce payload.
	safeFileName := domain.SanitizeFileName(fileName)

	if safeFileName == "unnamed" && strings.TrimSpace(fileName) == "" {
		return fmt.Errorf("file %s: invalid announce metadata: file name is empty", fileID.ID)
	}

	// The namespace lock, briefly, because registering is what makes a .part
	// path live: the path is derived from the file id, so an erasure that has
	// just decided no transfer owns that id must not have one appear — and
	// start writing — before its unlink. Everything a download writes follows a
	// registration, so ordering the registration orders the writes.
	m.downloadNamespaceMu.Lock()
	defer m.downloadNamespaceMu.Unlock()

	partialPath := m.partialPath(fileID)
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.receiverMaps[fileID]; exists {
		return nil
	}

	if m.activeReceiverCountLocked() >= maxFileMappings {
		return fmt.Errorf("receiver mapping limit reached (%d)", maxFileMappings)
	}

	rm := newReceiverMapping(
		fileID, fileHash, safeFileName, fileSize, contentType, sender,
		receiverAvailable,
	)
	rm.PartialPath = partialPath
	m.nextGeneration++
	rm.Generation = m.nextGeneration
	m.receiverMaps[fileID] = rm

	m.saveMappingsLocked()

	log.Info().
		Str("file_id", logID(fileID.ID)).
		Str("sender", sender.String()).
		Str("file_name", safeFileName).
		Msg("file_transfer: registered receiver mapping")

	return nil
}

// StartDownload begins downloading a file by sending the first chunk_request.
// Transitions from available → downloading.
func (m *Manager) StartDownloadRef(fileID domain.MessageRef) error {
	m.mu.Lock()
	mapping, ok := m.receiverMaps[fileID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("no receiver mapping for %s", fileID.ID)
	}

	if state := mapping.State; state != receiverAvailable && state != receiverWaitingRoute {
		m.mu.Unlock()
		return fmt.Errorf("cannot start download in state %s", state)
	}

	// Retire the previous run's removal before reusing its path, even
	// when the new run will first park in waiting_route.
	if mapping.cancelPending {
		path, gen := mapping.PartialPath, mapping.Generation
		m.mu.Unlock()
		if err := m.finishCancellation(fileID, path, gen); err != nil {
			return err
		}
		m.mu.Lock()
		if m.receiverMaps[fileID] != mapping || mapping.Generation != gen || mapping.State != receiverAvailable {
			m.mu.Unlock()
			return fmt.Errorf("receiver transfer changed before restart")
		}
	}

	// An offline first start can resume through the sweep without ever
	// entering StartDownloadRef again. Prepare its directory before parking.
	partialDir := filepath.Dir(mapping.PartialPath)
	if err := os.MkdirAll(partialDir, 0o700); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("create partial dir: %w", err)
	}

	if mapping.State == receiverAvailable {
		mapping.downloadStarted = time.Now()
	}

	// Verify the sender is reachable before starting — no point in
	// transitioning to downloading and burning retry budget if the
	// peer is offline.
	if m.needsFileRoute(mapping.Sender) {
		mapping.State = receiverWaitingRoute
		m.saveMappingsLocked()
		sender := mapping.Sender
		m.mu.Unlock()
		if m.discoverRoute != nil && m.discoverRoute(sender) {
			return nil
		}
		return fmt.Errorf("sender %s is not reachable, waiting for route", sender)
	}

	// For a fresh start from available, ensure the offset is 0 before
	// prepareResumeLocked captures the snapshot.
	if mapping.State == receiverAvailable {
		mapping.NextOffset = 0
		mapping.BytesReceived = 0
	}

	// Reset ack-retry counters (only relevant for StartDownload, not
	// for background auto-resume which preserves them).
	mapping.DownloadedRetries = 0
	mapping.DownloadedBackoff = 0
	mapping.DownloadedSentAt = time.Time{}

	snap := m.prepareResumeLocked(fileID, mapping)
	generation := mapping.Generation
	m.saveMappingsLocked()
	m.mu.Unlock()

	if !m.truncatePartialFile(snap, generation) {
		// A chunk landed while this restart was being prepared. The sweep will
		// resume from the offset that chunk left behind.
		return nil
	}

	log.Info().
		Str("file_id", logID(fileID.ID)).
		Str("sender", snap.sender.String()).
		Uint64("offset", snap.startOffset).
		Uint32("chunk_size", snap.chunkSize).
		Msg("file_transfer: sending chunk_request")

	if err := m.sendChunkWithRollback(snap); err != nil {
		return fmt.Errorf("initial chunk request: %w", err)
	}

	return nil
}

// HandleChunkResponse processes a chunk_response from the sender.
// Writes chunk data to the partial file and requests the next chunk.
func (m *Manager) HandleChunkResponse(
	senderIdentity domain.PeerIdentity,
	resp domain.ChunkResponsePayload,
) CommandResult {
	m.mu.Lock()
	prep, err := m.validateChunkResponseLocked(senderIdentity, resp)
	if err != nil {
		return CommandRejected // validateChunkResponseLocked already unlocked and logged
	}

	// Test-only synchronization point. Fires after the validate snapshot
	// is captured (NextOffset, generation) and m.mu is released, but
	// strictly BEFORE writeMu is acquired. Production callers leave this
	// nil and the hot path is a single nil-check; the post-validation
	// duplicate-race regression test installs a barrier here so both
	// concurrent handlers are proven to hold the same NextOffset
	// snapshot before either can win writeMu.
	if hook := postValidatePreWriteMuHook; hook != nil {
		hook()
	}

	// Hold the per-mapping writePartialMu across BOTH writeChunkToFile
	// AND (for the final chunk) the verifier path inside
	// onDownloadComplete. The lock is grabbed once here and released
	// at function exit via defer.
	//
	// Why "across both": releasing writeMu between write and the
	// state→verifying transition would let a duplicate final chunk
	// acquire writeMu in the gap, overwrite the just-written bytes,
	// then fail commit with chunkCommitStaleOffset. The verifier
	// (which now also locks writeMu) would see the corrupted partial
	// and fail the integrity check on an otherwise healthy download.
	// Keeping the lock held from write through the transition closes
	// that window.
	//
	// onDownloadComplete is documented to require writeMu held by the
	// caller and does NOT lock it itself — see its doc comment.
	prep.writeMu.Lock()
	defer prep.writeMu.Unlock()

	// And the .part stripe, from here to the end of the call.
	//
	// The ownership checks below and the write that follows them have to be one
	// step as far as the FILE is concerned: an erasure of a deleted message
	// looking for that .part must find either a file to remove or a transfer
	// that is going to write one, never the gap between the two. It is taken
	// INSIDE writeMu — order writePartialMu → stripe → downloadNamespaceMu —
	// because two handlers of the same chunk must still be able to race as far
	// as writeMu, which is where that race is decided.
	releasePartial := m.lockPartialPath(prep.partialPath)
	defer releasePartial()

	// Pre-write revalidation. validateChunkResponseLocked snapshotted
	// the mapping (state, generation, NextOffset) under m.mu, but
	// released the lock before we serialised on writeMu. A concurrent
	// duplicate of the same chunk_response that lost the writeMu race
	// is still holding a snapshot saying "offset == NextOffset" — even
	// though the winner has already committed bytes and advanced
	// NextOffset. If we let that duplicate call writeChunkToFile, it
	// would WriteAt(offset) into the canonical .part with possibly
	// different payload (corrupted retry, malicious retransmit), then
	// fail the post-write commit with chunkCommitStaleOffset and leave
	// poisoned bytes behind. Re-check ownership with the lock held;
	// only proceed to write when the mapping still considers us the
	// canonical owner of the next-byte slot. The same classifier runs
	// post-write inside commitChunkProgressLocked, so cleanup of an
	// orphaned write (mapping removed during the disk I/O window) is
	// still handled by the existing branches below.
	m.mu.Lock()
	preStatus := m.classifyChunkOwnershipLocked(m.receiverRef(resp.FileID, senderIdentity), prep.offset, prep.generation)
	m.mu.Unlock()

	switch preStatus {
	case chunkCommitOK:
		// fall through to writeChunkToFile.
	case chunkCommitMappingRemoved:
		// Mapping vanished between validate and the writeMu acquisition.
		// Nothing was written yet, so there is no orphan partial to
		// unlink — just drop the chunk silently.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: pre-write check found mapping removed; dropping chunk")
		return CommandRejected
	case chunkCommitGenerationMismatch:
		// A fresh mapping for the same FileID exists at a different
		// generation. The new mapping owns the partial path; we are a
		// straggler from the previous attempt. Drop silently — DO NOT
		// touch the .part on disk.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: pre-write check found generation mismatch; dropping chunk")
		return CommandRejected
	case chunkCommitStaleOffset:
		// The winning concurrent writer already committed at this
		// offset and advanced NextOffset. Our duplicate would clobber
		// the freshly-written bytes if we proceeded. Drop silently —
		// the mapping owns the partial and the canonical bytes belong
		// to the winner.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: pre-write check found stale offset; dropping duplicate chunk")
		return CommandRejected
	case chunkCommitNonDownloading:
		// Mapping moved out of receiverDownloading (typically into
		// receiverVerifying after the first copy of the final chunk).
		// The verifier is reading the partial right now; writing into
		// it would race the SHA-256 check and could fail an otherwise
		// healthy download. Drop silently.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: pre-write check found non-downloading state; dropping chunk")
		return CommandRejected
	default:
		log.Warn().
			Int("status", int(preStatus)).
			Str("file_id", logID(string(resp.FileID))).
			Msg("file_transfer: unknown pre-write classifyChunkOwnership status; dropping chunk")
		return CommandRejected
	}

	if err := writeChunkToFile(prep.partialPath, prep.offset, prep.chunkData, prep.fileSize); err != nil {
		log.Error().Err(err).Str("file_id", logID(string(resp.FileID))).Msg("file_transfer: write chunk failed")
		return CommandFailed
	}

	// Commit progress under lock with re-validation. The generation
	// captured at validation time is passed back so the commit can
	// distinguish "same mapping moved to verifying" (no unlink) from
	// "concurrent cancel+restart recycled the FileID" (unlink — our
	// write is orphan w.r.t. that snapshot).
	m.mu.Lock()
	nextOffset, status := m.commitChunkProgressLocked(m.receiverRef(resp.FileID, senderIdentity), prep.offset, len(prep.chunkData), prep.generation, resp.Epoch)
	m.mu.Unlock()

	switch status {
	case chunkCommitPersistFailed:
		return CommandFailed
	case chunkCommitOK:
		// fall through to next-chunk request below.
	case chunkCommitMappingRemoved:
		// No receiver mapping exists for this FileID anymore (cleanup
		// or peer wipe). Our write is unowned; unlink the partial to
		// avoid a silent disk leak.
		//
		// Durably: these are the bytes of a message that has just been
		// deleted, and this handler is the only thing that knows they
		// exist — the mapping is gone. If the unlink does not take, the
		// erasure is written down like any other unfinished one.
		if err := m.eraseInDownloadDir(prep.partialPath); err != nil {
			log.Warn().Err(err).Str("file_id", logID(string(resp.FileID))).
				Msg("file_transfer: the partial of a deleted message could not be removed; recording the erasure")
			m.mu.Lock()
			m.noteCleanupLocked(pendingCleanup{
				Ref:      m.receiverRef(resp.FileID, senderIdentity),
				Partials: []string{prep.partialPath},
				NotedAt:  time.Now(),
			})
			m.cleanupsDirty = true
			if err := m.saveMappingsLockedErr(); err != nil {
				log.Error().Err(err).Str("file_id", logID(string(resp.FileID))).
					Msg("file_transfer: could not record the erasure of an orphaned partial")
			}
			m.mu.Unlock()
		}
		return CommandRejected
	case chunkCommitGenerationMismatch:
		// A fresh mapping for the same FileID exists at a different
		// generation. It owns the partial path. DO NOT unlink — the
		// new mapping's own lifecycle (verifier, cleanup, retry)
		// handles the file. Our chunk is silently dropped.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: stale chunk for replaced mapping dropped without unlinking partial")
		return CommandRejected
	case chunkCommitStaleOffset:
		// A concurrent chunk_response (typically a duplicate from the
		// sender's retry) already committed at this offset and
		// advanced NextOffset; the mapping is alive at our generation
		// and owns the partial. Drop our chunk silently — DO NOT
		// unlink the partial, it belongs to the healthy attempt.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: stale duplicate chunk dropped without unlinking partial")
		return CommandRejected
	case chunkCommitNonDownloading:
		// The mapping completed the active download phase between our
		// validate and commit (typically: the first copy of the final
		// chunk drove it to receiverVerifying, our duplicate copy
		// arrives a moment later). The verifier owns the partial
		// file and is reading it for the SHA-256 check / rename to
		// the completed path. DO NOT unlink — that would corrupt
		// the verifier's view and abort a healthy download.
		log.Debug().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", prep.offset).
			Msg("file_transfer: duplicate chunk for already-verifying mapping dropped without unlinking partial")
		return CommandRejected
	default:
		log.Warn().
			Int("status", int(status)).
			Str("file_id", logID(string(resp.FileID))).
			Msg("file_transfer: unknown commitChunkProgressLocked status; dropping chunk")
		return CommandRejected
	}

	if nextOffset >= prep.fileSize {
		m.onDownloadComplete(m.receiverRef(resp.FileID, senderIdentity), prep.partialPath, prep.fileHash, prep.sender, prep.generation)
		return CommandAccepted
	}

	if err := m.requestNextChunk(m.receiverRef(resp.FileID, senderIdentity), prep.sender, nextOffset, prep.chunkSize); err != nil {
		log.Warn().Err(err).
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", nextOffset).
			Msg("file_transfer: request next chunk failed, will retry via stall detector")
	}
	return CommandAccepted
}

// HandleFileDownloadedAck processes a file_downloaded_ack from the sender.
// Transitions from waiting_ack → completed.
//
// Epoch gating: the incoming ack must echo the epoch this run sent in
// file_downloaded, i.e. the mapping's ServingEpoch. This rejects a stale ack
// left over from a prior serving run of the same FileID (e.g. cancel +
// restart cycle that rebound a new epoch). The sender echoes the epoch
// verbatim, so an ack without one is not the answer to the current run and
// is dropped like any other mismatch.
func (m *Manager) HandleFileDownloadedAck(
	senderIdentity domain.PeerIdentity,
	ack domain.FileDownloadedAckPayload,
) CommandResult {
	m.mu.Lock()
	mapping, ok := m.receiverMaps[m.receiverRef(ack.FileID, senderIdentity)]
	if !ok || senderIdentity != mapping.Sender {
		m.unknownMappingOrSender.Add(1)
		m.mu.Unlock()
		return CommandRejected
	}

	if mapping.State != receiverWaitingAck {
		m.mu.Unlock()
		return CommandRejected
	}

	if !frameBelongsToServingRun(ack.Epoch, mapping.ServingEpoch) {
		m.wrongEpoch.Add(1)
		currentEpoch := mapping.ServingEpoch
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(ack.FileID))).
			Str("sender", senderIdentity.String()).
			Uint64("received_epoch", ack.Epoch).
			Uint64("current_epoch", currentEpoch).
			Msg("file_transfer: file_downloaded_ack epoch mismatch — not the current serving run, dropping")
		return CommandRejected
	}

	prevCompletedAt := mapping.CompletedAt
	mapping.State = receiverCompleted
	mapping.CompletedAt = time.Now()
	if err := m.saveMappingsLockedErr(); err != nil {
		mapping.State, mapping.CompletedAt = receiverWaitingAck, prevCompletedAt
		m.mu.Unlock()
		log.Error().Err(err).Msg("file_transfer: persist file_downloaded_ack failed")
		return CommandFailed
	}
	m.mu.Unlock()

	log.Info().
		Str("file_id", logID(string(ack.FileID))).
		Str("sender", senderIdentity.String()).
		Msg("file_transfer: transfer completed (receiver)")
	return CommandAccepted
}

// resetReceiverToAvailableLocked puts a mapping back to "the file has been
// announced and nothing of it is here", which is the one state a fresh
// download may start from.
//
// Three paths arrive at it — a cancelled download, a restarted failed one,
// and a deleted local copy — and each of them has to clear exactly the same
// eight fields; a copy that forgot one left the next download resuming from
// an offset whose bytes were gone. Caller holds m.mu.
func (m *Manager) resetReceiverToAvailableLocked(mapping *receiverFileMapping) {
	m.nextGeneration++
	mapping.resetToAvailable(m.nextGeneration)
}

func (mapping *receiverFileMapping) resetToAvailable(generation uint64) {
	mapping.State = receiverAvailable
	mapping.downloadStarted = time.Time{}
	mapping.BytesReceived = 0
	mapping.NextOffset = 0
	mapping.ChunkRetries = 0
	mapping.DownloadedRetries = 0
	mapping.DownloadedBackoff = 0
	mapping.DownloadedSentAt = time.Time{}
	// Forget the stashed serving epoch: the next download is a new run and
	// must learn the sender's current epoch from its next chunk_response.
	// Leaving the previous epoch here would cause the receiver to echo it on
	// completion, which the sender would reject as stale (its ServingEpoch is
	// now strictly larger).
	mapping.ServingEpoch = 0
	// A new generation retires every in-flight write and timer that still
	// names the old one.
	mapping.Generation = generation
	mapping.CompletedPath = ""
}

// CancelDownloadRef persists the reset and the obligation to erase the
// old partial together. A failed unlink can be retried by cancelling again,
// starting a fresh download, or the normal maintenance pass.
func (m *Manager) CancelDownloadRef(fileID domain.MessageRef) error {
	m.mu.Lock()
	owned := m.receiverMaps[fileID]
	if owned == nil {
		m.mu.Unlock()
		return fmt.Errorf("no receiver mapping for %s", fileID.ID)
	}
	path, generation := owned.PartialPath, owned.Generation
	state, retry := owned.State, owned.cancelPending
	m.mu.Unlock()
	if state == receiverAvailable {
		if !retry {
			return fmt.Errorf("cannot cancel download in state %s", state)
		}
		if hook := beforeCancelRetryHook; hook != nil {
			hook()
		}
		// A retry queued behind a restart may only finish the old
		// cancellation, never initiate a new one.
		return m.finishCancellation(fileID, path, generation)
	}

	release := m.lockPartialPath(path)
	defer release()
	m.mu.Lock()
	mapping := m.receiverMaps[fileID]
	if mapping != owned || mapping.Generation != generation || mapping.PartialPath != path {
		m.mu.Unlock()
		return fmt.Errorf("receiver transfer changed before cancellation")
	}
	switch mapping.State {
	case receiverDownloading, receiverVerifying, receiverWaitingRoute:
		// Stage a distinct mapping without copying the live writer mutex.
		// No observer sees it until the file replacement succeeds.
		staged := entryToReceiverMapping(receiverMappingToEntry(mapping))
		m.resetReceiverToAvailableLocked(staged)
		staged.cancelPending = true
		m.receiverMaps[fileID] = staged
		err := m.saveMappingsLockedErr()
		m.receiverMaps[fileID] = mapping
		var syncErr *mappingSyncError
		if err == nil || errors.As(err, &syncErr) {
			mapping.resetToAvailable(staged.Generation)
			mapping.cancelPending = true
			// A rename followed by a failed directory sync is visible
			// but not durable. Require a successful save before unlink.
			m.cleanupsDirty = err != nil
		}
		if err != nil {
			m.mu.Unlock()
			return fmt.Errorf("record download cancellation: %w", err)
		}
		generation = mapping.Generation
	default:
		state := mapping.State
		m.mu.Unlock()
		return fmt.Errorf("cannot cancel download in state %s", state)
	}
	m.mu.Unlock()
	return m.finishCancellationUnderStripe(fileID, path, generation)
}

func (m *Manager) finishCancellation(ref domain.MessageRef, path string, generation uint64) error {
	release := m.lockPartialPath(path)
	defer release()
	return m.finishCancellationUnderStripe(ref, path, generation)
}

// Registration is serialized by the namespace lock. A deleted mapping
// hands the same path to the message's durable cleanup, so a stale retry
// need never infer ownership from a reused path or an available state.
func (m *Manager) finishCancellationUnderStripe(ref domain.MessageRef, path string, generation uint64) error {
	m.downloadNamespaceMu.Lock()
	defer m.downloadNamespaceMu.Unlock()
	m.mu.Lock()
	rm := m.receiverMaps[ref]
	if rm == nil || rm.Generation != generation || rm.PartialPath != path || rm.State != receiverAvailable || !rm.cancelPending {
		m.mu.Unlock()
		return nil
	}
	if m.cleanupsDirty {
		if err := m.saveMappingsLockedErr(); err != nil {
			m.mu.Unlock()
			return fmt.Errorf("persist download cancellation before cleanup: %w", err)
		}
	}
	m.mu.Unlock()

	if err := m.eraseInDownloadDir(path); err != nil {
		return fmt.Errorf("remove cancelled download partial: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.receiverMaps[ref] == rm {
		rm.cancelPending = false
		if err := m.saveMappingsLockedErr(); err != nil {
			// A stale on-disk obligation must not outlive reuse of the
			// path. Retry even if the unlink itself already succeeded.
			rm.cancelPending = true
			m.cleanupsDirty = true
			return fmt.Errorf("finish download cancellation: %w", err)
		}
	}
	return nil
}

// RestartDownload resets a failed receiver mapping back to available state
// so the user can re-initiate the download. The partial file was already
// deleted when the mapping transitioned to failed, so no I/O cleanup is
// needed. After restart, the user triggers a fresh download via
// StartDownload (the download button in UI).
func (m *Manager) RestartDownloadRef(fileID domain.MessageRef) error {
	m.mu.Lock()
	mapping, ok := m.receiverMaps[fileID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("no receiver mapping for %s", fileID.ID)
	}

	if mapping.State != receiverFailed {
		m.mu.Unlock()
		return fmt.Errorf("cannot restart download in state %s (only failed)", mapping.State)
	}

	m.resetReceiverToAvailableLocked(mapping)
	m.saveMappingsLocked()
	m.mu.Unlock()

	log.Info().Str("file_id", logID(fileID.ID)).Msg("file_transfer: failed download restarted")
	return nil
}

// ForceRetryChunk forces an immediate retry of the pending chunk request
// for the given file ID. Accepts transfers in receiverDownloading or
// receiverWaitingRoute state. When the transfer is paused in waiting_route
// and the sender is reachable again, the mapping is transitioned back to
// downloading and the next chunk is requested — mirroring the auto-resume
// logic in tickReceiverMappings. Returns an error if the sender is still
// unreachable or the transfer is in an incompatible state.
func (m *Manager) ForceRetryChunkRef(fileID domain.MessageRef) error {
	m.mu.Lock()
	rm, ok := m.receiverMaps[fileID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("file %s: not found", fileID.ID)
	}

	switch rm.State {
	case receiverDownloading:
		// Already active — proceed to reachability check below.
	case receiverWaitingRoute:
		// Paused after route loss — proceed to reachability check below.
	default:
		m.mu.Unlock()
		return fmt.Errorf("file %s: cannot retry in state %s", fileID.ID, rm.State)
	}

	sender := rm.Sender

	if (rm.State == receiverWaitingRoute && m.needsFileRoute(sender)) || (rm.State == receiverDownloading && m.peerReachable != nil && !m.peerReachable(sender)) {
		if rm.State != receiverWaitingRoute {
			rm.State = receiverWaitingRoute
			m.saveMappingsLocked()
		}
		m.mu.Unlock()
		if m.discoverRoute != nil && m.discoverRoute(sender) {
			return nil
		}
		return fmt.Errorf("file %s: sender %s is not reachable", fileID.ID, sender)
	}

	if rm.State == receiverDownloading {
		// Already downloading — just re-send the chunk request. No
		// partial file check needed: the file is actively being written.
		offset := rm.NextOffset
		chunkSize := rm.ChunkSize
		rm.LastChunkAt = time.Now()
		rm.ChunkRetries = 0
		m.saveMappingsLocked()
		m.mu.Unlock()

		if err := m.requestNextChunk(fileID, sender, offset, chunkSize); err != nil {
			return fmt.Errorf("file %s: chunk request failed: %w", fileID.ID, err)
		}
		return nil
	}

	// waitingRoute → downloading with partial file validation and rollback.
	snap := m.prepareResumeLocked(fileID, rm)
	generation := rm.Generation
	m.saveMappingsLocked()
	m.mu.Unlock()

	if !m.truncatePartialFile(snap, generation) {
		// As above: the snapshot is behind, and the sweep will pick the
		// transfer up from where it actually is.
		return nil
	}

	if err := m.sendChunkWithRollback(snap); err != nil {
		return fmt.Errorf("file %s: chunk request failed: %w", fileID.ID, err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Receiver internal helpers
// ---------------------------------------------------------------------------

// resumeSnapshot holds the pre-transition state captured by
// prepareResumeLocked so that sendChunkWithRollback can restore it
// if the initial chunk_request fails.
type resumeSnapshot struct {
	partialPath       string
	fileID            domain.MessageRef
	sender            domain.PeerIdentity
	prevState         receiverState
	prevOffset        uint64
	prevBytesReceived uint64
	startOffset       uint64
	chunkSize         uint32
	truncatePartial   bool   // true when restarting from offset 0 with a stale .part on disk
	generation        uint64 // mapping generation at snapshot time; rollback is skipped if it changed
}

// prepareResumeLocked validates the partial file, resets the offset when
// the file is missing or truncated, captures the pre-transition state, and
// transitions the mapping to receiverDownloading.
//
// Must be called with m.mu held. Does NOT release the lock — the caller is
// responsible for calling saveMappingsLocked and m.mu.Unlock after one or
// more prepareResumeLocked calls.
func (m *Manager) prepareResumeLocked(
	fileID domain.MessageRef,
	rm *receiverFileMapping,
) resumeSnapshot {
	// Validate the partial file before trusting the persisted offset.
	// If the .part file is missing or shorter than NextOffset, reset to
	// offset 0 so we don't download from a hole that only fails at hash
	// verification.
	resumeOffset := rm.NextOffset
	if resumeOffset > 0 {
		partialPath := rm.PartialPath
		info, err := os.Stat(partialPath)
		if err != nil || uint64(info.Size()) < resumeOffset {
			log.Warn().
				Str("file_id", logID(fileID.ID)).
				Uint64("expected_offset", resumeOffset).
				Err(err).
				Msg("file_transfer: partial file missing or truncated, restarting from offset 0")
			resumeOffset = 0
		} else if uint64(info.Size()) > rm.FileSize {
			// Partial file larger than announced FileSize — corrupted or
			// tampered. Restart from scratch to avoid requesting chunks at
			// an impossible offset.
			log.Warn().
				Str("file_id", logID(fileID.ID)).
				Uint64("partial_size", uint64(info.Size())).
				Uint64("file_size", rm.FileSize).
				Msg("file_transfer: partial file exceeds file size, restarting from offset 0")
			resumeOffset = 0
		}
	}

	// Reset offset/bytes BEFORE capturing the snapshot so that rollback
	// preserves the corrected values (not the stale pre-check values).
	// When starting from offset 0, the caller must truncate any existing
	// .part file — writeChunkToFile uses WriteAt which only overwrites the
	// prefix, leaving stale trailing bytes from a previous attempt intact.
	needTruncate := false
	if resumeOffset == 0 {
		rm.NextOffset = 0
		rm.BytesReceived = 0
		needTruncate = true
	}

	snap := resumeSnapshot{
		partialPath:       rm.PartialPath,
		fileID:            fileID,
		sender:            rm.Sender,
		prevState:         rm.State,
		prevOffset:        rm.NextOffset,
		prevBytesReceived: rm.BytesReceived,
		startOffset:       resumeOffset,
		chunkSize:         rm.ChunkSize,
		truncatePartial:   needTruncate,
		generation:        rm.Generation,
	}

	rm.State = receiverDownloading
	rm.LastChunkAt = time.Now()
	rm.ChunkRetries = 0

	return snap
}

// truncatePartialFile removes a stale .part file when restarting a download
// from offset 0, and reports whether the SNAPSHOT it was given is still the
// truth. False means a chunk was accepted after the resume was decided: the
// file was left alone, and the request built from that snapshot must not be
// sent either — its offset is behind, and the rollback that follows a failed
// send would undo progress this transfer has already counted. writeChunkToFile uses WriteAt which only overwrites the
// prefix of an existing file — any trailing bytes from a previous larger
// attempt would remain, causing hash verification to fail. Must be called
// WITHOUT m.mu held (performs file I/O).
func (m *Manager) truncatePartialFile(snap resumeSnapshot, generation uint64) bool {
	if !snap.truncatePartial {
		return true
	}
	// Under the file id's stripe, and only while the mapping this snapshot was
	// taken from is STILL the one that owns the id. "Idempotent local I/O" was
	// true of the syscall and false of its meaning: the path is derived from
	// the id, so a transfer cancelled and started again writes to the same
	// place, and a resume working from an old snapshot would delete the new
	// attempt's download.
	release := m.lockPartialPath(snap.partialPath)
	defer release()

	m.mu.Lock()
	rm, ok := m.receiverMaps[snap.fileID]
	// The generation says the transfer was not replaced; the OFFSET says
	// nothing has been accepted into the file since this resume was decided.
	// A chunk that was in flight when the snapshot was taken lands between the
	// two, writes real bytes and moves NextOffset — and removing the file then
	// throws away a chunk this transfer has already counted, sending it back to
	// a hole that only fails at hash verification.
	stale := !ok || rm.Generation != generation || rm.NextOffset != snap.startOffset
	m.mu.Unlock()
	if stale {
		log.Debug().Str("file_id", logID(snap.fileID.ID)).
			Msg("file_transfer: the partial moved on since this resume was decided; leaving it alone")
		return false
	}

	path := snap.partialPath
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		log.Warn().Err(err).Str("file_id", logID(snap.fileID.ID)).
			Msg("file_transfer: remove stale partial file on restart failed")
	}
	return true
}

// sendChunkWithRollback sends the initial chunk_request for a resume and
// rolls back the mapping only on a definite send failure. Must be called
// WITHOUT m.mu held.
//
// The rollback is guarded by both state AND generation: if CancelDownload
// resets the mapping (bumping generation) and a new download reaches
// receiverDownloading before the stale rollback runs, the generation
// mismatch prevents the old snapshot from corrupting the new transfer.
func (m *Manager) sendChunkWithRollback(snap resumeSnapshot) error {
	err := m.requestNextChunk(snap.fileID, snap.sender, snap.startOffset, snap.chunkSize)
	if err != nil {
		m.rollbackResume(snap)
	}
	return err
}

// A late send error can race a response. Never roll back progress already
// committed by the receiver, even if it is still the very same download.
func (m *Manager) rollbackResume(snap resumeSnapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rm := m.receiverMaps[snap.fileID]
	if rm == nil || rm.State != receiverDownloading || rm.Generation != snap.generation || rm.NextOffset != snap.startOffset {
		return
	}
	rm.State = snap.prevState
	rm.NextOffset = snap.prevOffset
	rm.BytesReceived = snap.prevBytesReceived
	m.saveMappingsLocked()
}

// chunkReceivePrep holds validated, immutable parameters captured under lock
// for a single chunk_response processing cycle. Analogous to chunkServePrep
// on the sender side.
type chunkReceivePrep struct {
	chunkData   []byte
	partialPath string
	fileHash    string
	fileSize    uint64
	chunkSize   uint32
	sender      domain.PeerIdentity
	offset      uint64
	// generation is captured at validation time so commit can tell a
	// "concurrent cancel + restart created a fresh mapping with the
	// same FileID" case (where our chunk write is genuinely orphan)
	// apart from the "same mapping, just transitioned to verifying"
	// case (where the partial we wrote belongs to a healthy attempt
	// that has moved on). See chunkCommitStatus.
	generation uint64
	// writeMu is the per-mapping write lock captured at validation
	// time. The HandleChunkResponse path locks it across
	// writeChunkToFile to serialise concurrent chunk writers AND to
	// block while the verifier in onDownloadComplete is reading the
	// partial. Without this, a duplicate final chunk could write
	// bytes between the verifier's integrity hash and the atomic
	// rename, producing a corrupted completed file that still passes
	// the inode-only verifyFileIdentity check.
	//
	// Captured by pointer so the lock object outlives its mapping in
	// the map: even after a cancel+restart replaces the mapping under
	// the same FileID, the old sync.Mutex remains alive (Go GC keeps
	// it while at least one chunkReceivePrep references it). The
	// post-write commit's generation guard catches that case and the
	// orphan-cleanup path runs as usual.
	writeMu *sync.Mutex
}

// validateChunkResponseLocked performs all pre-I/O validation for an incoming
// chunk_response under the mutex: sender identity, state, decode, size
// bounds, empty-chunk guard, and offset match. On success it copies the
// needed fields into a chunkReceivePrep and unlocks. On failure it unlocks,
// logs, and returns a non-nil error.
//
// Must be called with m.mu held. Always releases m.mu before returning.
func (m *Manager) validateChunkResponseLocked(
	senderIdentity domain.PeerIdentity,
	resp domain.ChunkResponsePayload,
) (chunkReceivePrep, error) {
	mapping, ok := m.receiverMaps[m.receiverRef(resp.FileID, senderIdentity)]
	if !ok || senderIdentity != mapping.Sender {
		m.unknownMappingOrSender.Add(1)
		m.mu.Unlock()
		return chunkReceivePrep{}, fmt.Errorf("unknown file or sender")
	}

	if mapping.State != receiverDownloading {
		m.mu.Unlock()
		return chunkReceivePrep{}, fmt.Errorf("not downloading")
	}

	chunkData, err := base64.RawURLEncoding.DecodeString(resp.Data)
	if err != nil {
		m.mu.Unlock()
		log.Error().Err(err).Str("file_id", logID(string(resp.FileID))).Msg("file_transfer: decode chunk data failed")
		return chunkReceivePrep{}, fmt.Errorf("decode: %w", err)
	}

	if uint32(len(chunkData)) > mapping.ChunkSize {
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(resp.FileID))).
			Int("chunk_bytes", len(chunkData)).
			Uint32("max_chunk_size", mapping.ChunkSize).
			Msg("file_transfer: chunk_response exceeds requested size, dropping")
		return chunkReceivePrep{}, fmt.Errorf("oversized chunk")
	}

	// Undersize guard: a non-final chunk must deliver exactly ChunkSize
	// bytes. A truncated response would shift all subsequent offsets and
	// guarantee a hash mismatch at verification — reject early instead of
	// wasting bandwidth on a doomed transfer. The last chunk is exempt
	// because the sender clamps it to the remaining bytes.
	endOffset := mapping.NextOffset + uint64(len(chunkData))
	if uint32(len(chunkData)) < mapping.ChunkSize && endOffset < mapping.FileSize {
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(resp.FileID))).
			Int("chunk_bytes", len(chunkData)).
			Uint32("expected_chunk_size", mapping.ChunkSize).
			Uint64("end_offset", endOffset).
			Uint64("file_size", mapping.FileSize).
			Msg("file_transfer: non-final chunk_response is undersized, dropping")
		return chunkReceivePrep{}, fmt.Errorf("undersized chunk")
	}

	if len(chunkData) == 0 && mapping.BytesReceived < mapping.FileSize {
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("offset", resp.Offset).
			Msg("file_transfer: empty chunk_response before transfer complete, dropping")
		return chunkReceivePrep{}, fmt.Errorf("empty chunk")
	}

	if resp.Offset != mapping.NextOffset {
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(resp.FileID))).
			Uint64("resp_offset", resp.Offset).
			Uint64("expected_offset", mapping.NextOffset).
			Msg("file_transfer: stale/duplicate chunk_response, ignoring")
		return chunkReceivePrep{}, fmt.Errorf("offset mismatch")
	}

	// A resumed run may advance the epoch. Never accept bytes belonging
	// to an older run or publish a new epoch before its chunk commits.
	if resp.Epoch < mapping.ServingEpoch {
		m.wrongEpoch.Add(1)
		m.mu.Unlock()
		return chunkReceivePrep{}, fmt.Errorf("stale epoch")
	}
	if resp.Offset >= mapping.FileSize || uint64(len(chunkData)) > mapping.FileSize-resp.Offset {
		m.mu.Unlock()
		return chunkReceivePrep{}, fmt.Errorf("chunk outside file")
	}

	log.Info().
		Str("file_id", logID(string(resp.FileID))).
		Uint64("offset", resp.Offset).
		Int("chunk_bytes", len(chunkData)).
		Uint64("bytes_received_so_far", mapping.BytesReceived+uint64(len(chunkData))).
		Uint64("file_size", mapping.FileSize).
		Uint64("serving_epoch", resp.Epoch).
		Msg("file_transfer: chunk_response received")

	prep := chunkReceivePrep{
		chunkData:   chunkData,
		partialPath: mapping.PartialPath,
		fileHash:    mapping.FileHash,
		fileSize:    mapping.FileSize,
		chunkSize:   mapping.ChunkSize,
		sender:      mapping.Sender,
		offset:      resp.Offset,
		generation:  mapping.Generation,
		writeMu:     &mapping.writePartialMu,
	}

	m.mu.Unlock()
	return prep, nil
}

// receiverOwnsPartial reports whether a receiver mapping actively
// owns the partial download file at
// partialDownloadPath(downloadDir, fileID).
//
// Three cases own the partial path:
//   - receiverDownloading: chunk writers are appending to it.
//   - receiverVerifying:   the SHA-256 verifier is reading it and
//     about to atomic-rename to the completed path.
//   - receiverWaitingRoute with on-disk progress (NextOffset > 0):
//     a paused-but-resumable download. The mapping kept the partial
//     so that a future StartDownload picks up where it stopped
//     instead of restarting from offset 0. Treating this case as
//     unowned would let a late stale chunk unlink the resumable
//     blob, throwing away accumulated bytes (the mapping itself
//     would survive but its on-disk progress would be lost — see
//     the regression scenario in the receiver test suite).
//
// Every other state (Available, WaitingRoute with NextOffset == 0,
// WaitingAck, Completed, Failed) does NOT own the partial: idle states
// have not started writing or had their progress dropped, post-verify
// states have either renamed or deleted it, and failure/cancel paths
// must remove it as part of the transition.
//
// The post-commit cleanup decision in HandleChunkResponse uses this
// predicate: a stale chunk write into a path whose mapping no longer
// owns it is an orphan that the writer must remove itself.
func receiverOwnsPartial(rm *receiverFileMapping) bool {
	if rm == nil {
		return false
	}
	switch rm.State {
	case receiverDownloading, receiverVerifying:
		return true
	case receiverWaitingRoute:
		// Resumable pause: ownership iff on-disk progress exists.
		// A waiting_route mapping with NextOffset == 0 has nothing
		// on disk to protect; a stale write into a fresh empty
		// path is a true orphan.
		return rm.NextOffset > 0
	default:
		return false
	}
}

// chunkCommitStatus distinguishes the five terminal outcomes of a
// commit attempt. Only chunkCommitMappingRemoved is the situation
// where the partial file is unowned — every other status means some
// receiver mapping still owns the partial path (current download,
// previous duplicate, post-completion verifier, or a fresh mapping
// from cancel+restart) and the caller MUST NOT unlink.
type chunkCommitStatus int

const (
	// chunkCommitOK — write was committed, NextOffset advanced.
	chunkCommitOK chunkCommitStatus = iota

	// chunkCommitMappingRemoved — there is no receiver mapping for
	// FileID at all. The partial file we wrote is unowned and the
	// caller should unlink it.
	chunkCommitMappingRemoved

	// chunkCommitGenerationMismatch — a receiver mapping for FileID
	// exists but at a different Generation than we captured at
	// validation (concurrent cancel + restart minted a fresh
	// mapping). That fresh mapping now owns the partial path; even
	// though our write is logically orphan with respect to the
	// snapshot we took, the file on disk belongs to the new
	// mapping's lifecycle. DO NOT unlink — the new mapping's own
	// failure / cleanup paths will handle it. The caller drops our
	// chunk silently.
	chunkCommitGenerationMismatch

	// chunkCommitStaleOffset — the mapping is alive at our generation
	// AND in receiverDownloading, but its NextOffset has already
	// advanced past our offset (duplicate chunk_response within the
	// same active download). The partial belongs to the healthy
	// commit that already advanced; do not unlink.
	chunkCommitStaleOffset

	// chunkCommitNonDownloading — the mapping is alive at our
	// generation but has transitioned out of receiverDownloading
	// (e.g. into receiverVerifying after the first final chunk
	// finished, or into receiverWaitingAck after verification, or
	// into receiverFailed/receiverCompleted). The partial file is
	// owned by the post-download phase and MUST NOT be unlinked.
	// The caller drops the duplicate chunk silently.
	chunkCommitNonDownloading

	// The bytes are on disk, but the mapping did not advance. Retrying
	// at the same offset safely overwrites the uncommitted bytes.
	chunkCommitPersistFailed
)

// classifyChunkOwnershipLocked is the pure ownership/match decision
// shared by the pre-write revalidation and the post-write commit. It
// re-checks the mapping (presence, generation, state, NextOffset)
// against the snapshot the writer captured at validation time and
// returns the corresponding chunkCommitStatus.
//
// chunkCommitOK means the writer is still the canonical owner of the
// next-byte slot at `offset`; every other status means the writer
// must NOT mutate the partial file (or, on the post-write side, must
// unlink an orphan).
//
// Used both BEFORE writeChunkToFile (to avoid clobbering bytes a
// concurrent winner already accepted) and AFTER (to commit progress
// only when nothing changed during the disk I/O window). Must be
// called with m.mu held.
func (m *Manager) classifyChunkOwnershipLocked(fileID domain.MessageRef, offset, expectedGen uint64) chunkCommitStatus {
	mapping, ok := m.receiverMaps[fileID]
	if !ok {
		// Mapping removed (cleanup, peer history wipe, etc.) — no one
		// owns the partial anymore. Caller unlinks (post-write) or
		// drops without writing (pre-write).
		return chunkCommitMappingRemoved
	}
	if mapping.Generation != expectedGen {
		// A concurrent cancel + restart replaced the mapping (or just
		// reset the same mapping to receiverAvailable on a plain
		// CancelDownload). The decision splits on whether the new
		// generation actually owns the partial right now — see
		// receiverOwnsPartial:
		//
		//   - downloading / verifying / waiting_route with progress →
		//     active or resumable attempt is using the partial path.
		//     DO NOT unlink — it would corrupt the new mapping's
		//     data or strip resumable progress.
		//
		//   - available / waiting_route with no progress / waiting_ack
		//     / completed / failed → the new state does NOT own the
		//     partial. CancelDownload typically resets to available
		//     and unlinks the old partial; if our write landed AFTER
		//     that unlink, the resulting partial is a fresh orphan
		//     with no active mapping to clean it up. Caller unlinks.
		if receiverOwnsPartial(mapping) {
			return chunkCommitGenerationMismatch
		}
		return chunkCommitMappingRemoved
	}
	if mapping.State != receiverDownloading {
		// Same generation, but the mapping has moved out of
		// receiverDownloading. The decision splits on whether the
		// new state owns the partial path (see receiverOwnsPartial):
		//
		//   - receiverVerifying → SHA-256 verifier is reading the
		//     partial right now. DO NOT unlink — that would corrupt
		//     a healthy verification.
		//
		//   - receiverWaitingRoute with NextOffset > 0 → paused
		//     resumable download. The partial holds accumulated
		//     bytes a future StartDownload will resume from. DO NOT
		//     unlink — that would silently throw away progress.
		//
		//   - receiverWaitingAck / receiverCompleted → verifier
		//     already atomic-renamed the partial to the completed
		//     path. There is no partial under our path anymore;
		//     unlinking is a safe no-op (ErrNotExist tolerated by
		//     safeRemoveInDownloadDir), and if our write somehow
		//     re-created it, that recreation IS an orphan.
		//
		//   - receiverFailed / receiverAvailable / receiverWaitingRoute
		//     with NextOffset == 0 → cancellation/failure/idle with
		//     no on-disk progress. None owns the partial; if our
		//     write landed after the cleanup unlink, the file is a
		//     fresh orphan.
		if receiverOwnsPartial(mapping) {
			return chunkCommitNonDownloading
		}
		return chunkCommitMappingRemoved
	}
	// Same generation and still downloading. A duplicate chunk_response
	// could have advanced past our offset, or our offset could be older
	// than NextOffset for some other reason — either way the mapping
	// is alive and owns the partial file. The duplicate is silently
	// dropped without unlinking (and, on the pre-write side, without
	// writing — that's what defends accepted bytes from being
	// overwritten by a duplicate that wins the writeMu race).
	if offset != mapping.NextOffset {
		return chunkCommitStaleOffset
	}
	return chunkCommitOK
}

// commitChunkProgressLocked re-validates the mapping after a disk
// write and advances BytesReceived/NextOffset on success. The same
// classification helper is used for the pre-write check; here we
// additionally mutate state when classification returns OK.
//
// Must be called with m.mu held. Does NOT release the lock.
func (m *Manager) commitChunkProgressLocked(
	fileID domain.MessageRef,
	offset uint64,
	bytesWritten int,
	expectedGen, epoch uint64,
) (uint64, chunkCommitStatus) {
	status := m.classifyChunkOwnershipLocked(fileID, offset, expectedGen)
	if status != chunkCommitOK {
		return 0, status
	}
	mapping := m.receiverMaps[fileID]
	prevBytes, prevAt, prevRetries, prevEpoch := mapping.BytesReceived, mapping.LastChunkAt, mapping.ChunkRetries, mapping.ServingEpoch
	mapping.ServingEpoch = epoch
	mapping.BytesReceived += uint64(bytesWritten)
	mapping.NextOffset = offset + uint64(bytesWritten)
	mapping.LastChunkAt = time.Now()
	mapping.ChunkRetries = 0
	// Commit the final offset and verifying state together. A restart
	// after this write must recover the verifier, not request past EOF.
	var err error
	if mapping.NextOffset == mapping.FileSize {
		mapping.State = receiverVerifying
		err = m.saveMappingsLockedErr()
	} else {
		err = m.saveProgressLocked(progressOwner{fileID, "receiver"}, chunkProgress{
			Bytes: mapping.BytesReceived, Offset: mapping.NextOffset, Epoch: epoch, At: mapping.LastChunkAt,
		})
	}
	if err != nil {
		log.Error().Err(err).Msg("file_transfer: persist chunk progress failed")
		var syncErr *mappingSyncError
		if mapping.State == receiverDownloading && errors.As(err, &syncErr) {
			// The replacement is visible and the .part bytes were synced.
			// Keep memory consistent but send no next request on failure.
			return 0, chunkCommitPersistFailed
		}
		mapping.State, mapping.BytesReceived, mapping.NextOffset = receiverDownloading, prevBytes, offset
		mapping.LastChunkAt, mapping.ChunkRetries, mapping.ServingEpoch = prevAt, prevRetries, prevEpoch
		return 0, chunkCommitPersistFailed
	}
	return mapping.NextOffset, chunkCommitOK
}

// receiverStateIs briefly acquires the mutex and checks whether the receiver
// mapping for fileID exists, is in the expected state, and belongs to the
// expected generation. Used by the deferred action loop in
// tickReceiverMappings to skip actions whose mapping was cancelled, removed,
// or recycled between the snapshot (under lock) and execution (outside lock).
// The generation check prevents a stale deferred action from affecting a
// mapping that was deleted and re-created for the same fileID.
func (m *Manager) receiverStateIs(fileID domain.MessageRef, expected receiverState, generation uint64) bool {
	m.mu.Lock()
	rm, ok := m.receiverMaps[fileID]
	result := ok && rm.State == expected && rm.Generation == generation
	m.mu.Unlock()
	return result
}

// markReceiverFailed transitions a receiver mapping to the failed state and
// persists the change, but only if the mapping is still in the expected state
// AND belongs to the expected generation. The generation check prevents a
// stale verifier goroutine from corrupting a newer download attempt for the
// same fileID: if CancelDownload resets the mapping (bumping generation) and
// a new download reaches receiverVerifying, the old goroutine must not
// transition the new attempt to receiverFailed.
// Must be called with m.mu NOT held.
func (m *Manager) markReceiverFailed(mapping *receiverFileMapping, expectedState receiverState, generation uint64) {
	m.mu.Lock()
	if mapping.State != expectedState || mapping.Generation != generation {
		m.mu.Unlock()
		return
	}
	mapping.State = receiverFailed
	mapping.CompletedAt = time.Now()
	m.saveMappingsLocked()
	m.mu.Unlock()
}

// activeReceiverCountLocked returns the number of receiver mappings that
// occupy a live quota slot. Terminal states (completed, failed) are kept
// for dedup/history until tombstoneTTL but must not block new announces.
//
// Caller must hold m.mu.
func (m *Manager) activeReceiverCountLocked() int {
	n := 0
	for _, rm := range m.receiverMaps {
		if rm.State != receiverCompleted && rm.State != receiverFailed {
			n++
		}
	}
	return n
}

// activeDownloadCountLocked returns the number of receiver mappings in the
// downloading state. Must be called with m.mu held.
func (m *Manager) activeDownloadCountLocked() int {
	count := 0
	for _, rm := range m.receiverMaps {
		if rm.State == receiverDownloading {
			count++
		}
	}
	return count
}

// erasureVerdict is what the manager knows about a downloaded file at the
// moment something is about to unlink it.
type erasureVerdict int

const (
	// erasureFree — no mapping resolves to this file and none is going to.
	erasureFree erasureVerdict = iota
	// erasureOwnedByAnother — another message still shows this file. Not ours
	// to erase, and never will be: the message that holds it takes it along
	// when it goes.
	erasureOwnedByAnother
	// erasureMayBeClaimed — a download in flight is going to land on this
	// path. Neither erase nor forget: ask again later, when that download has
	// either taken the file (owned) or given up (free).
	erasureMayBeClaimed
)

// pathOwnershipLocked says who, if anyone, holds the file at path. Caller MUST
// hold m.mu.
//
// One FILE can belong to several messages: a download whose name and content
// match one already here is not written twice, it maps to the same path
// (completedDownloadPath). Erasing it because ONE of those messages is being
// deleted takes the attachment out of every other conversation that shows it.
//
// The question is asked at the moment of the unlink, on every attempt, and not
// once when the deletion is scheduled. An intent can wait minutes between
// attempts, and in that time the file can acquire an owner it did not have —
// so a decision made when the intent was written is a decision about a state
// that no longer exists.
//
// The third answer is what keeps the file from becoming unerasable. A download
// still in flight has no path yet, and if it were treated as an owner the
// erasure would be dropped — leaving nothing to erase the file with when that
// download is cancelled and no message ever claims it.
func (m *Manager) pathOwnershipLocked(path, fileHash string) erasureVerdict {
	if path == "" {
		return erasureFree
	}
	name := filepath.Base(path)
	verdict := erasureFree
	for _, mapping := range m.receiverMaps {
		if m.backfillCompletedPath(mapping) == path {
			return erasureOwnedByAnother
		}
		// Same name is not the same file. A download of DIFFERENT content under
		// the same name is stored beside this one, under a name of its own, so
		// it never claims this path — and treating it as a claimant would hold
		// the erasure for as long as that unrelated download lasts.
		//
		// An intent written before the hash was recorded has none to compare;
		// those fall back to the name alone, which only ever costs an extra
		// attempt.
		if fileHash != "" && mapping.FileHash != fileHash {
			continue
		}
		// A download with the file's name and bytes on disk finishes by asking
		// for a destination, and the answer for content already here is THIS
		// file. It has no path to compare yet, so the NAME is what there is —
		// both the name as it came from the sender and the name the store gives
		// it when something else already occupies the plain one.
		if (mapping.State == receiverDownloading || mapping.State == receiverVerifying) &&
			nameResolvesTo(mapping.FileName, mapping.FileHash, name) {
			verdict = erasureMayBeClaimed
		}
	}
	return verdict
}

// nameResolvesTo reports whether a download of fileName/fileHash can end up
// stored under base.
//
// Two forms, because completedDownloadPath uses two: the sanitized name as it
// arrived, and — when a different file already holds that name — the same name
// with the first six hex digits of the hash in brackets. Comparing only the
// first missed exactly the case where sharing is most likely: the second copy
// of a file whose plain name is taken.
func nameResolvesTo(fileName, fileHash, base string) bool {
	if fileName == "" || base == "" {
		return false
	}
	plain := domain.SanitizeFileName(fileName)
	if plain == base {
		return true
	}
	if fileHash == "" {
		return false
	}
	ext := filepath.Ext(plain)
	return fmt.Sprintf("%s (%s)%s", strings.TrimSuffix(plain, ext), hashPrefix(fileHash), ext) == base
}

// verifierStandingLocked says whether a verifier still owns its transfer, and —
// when it does not — whether somebody else now owns the same file id.
//
// The second answer is what decides the fate of the .part: a transfer that was
// cancelled and started again writes to the same path, so a verifier of the
// previous attempt must leave that file alone.
func (m *Manager) verifierStandingLocked(fileID domain.MessageRef, mapping *receiverFileMapping, generation uint64) (stillOurs, takenOver bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.receiverMaps[fileID]
	if !exists {
		return false, false
	}
	if current == mapping && mapping.State == receiverVerifying && mapping.Generation == generation {
		return true, false
	}
	return false, true
}

// backfillCompletedPath resolves the on-disk location of a completed download
// when CompletedPath is empty (legacy entries persisted before the field was
// added). Only probes when the mapping is in a completed or waiting_ack state
// and has a non-empty file name. Returns the resolved path or empty string.
func (m *Manager) backfillCompletedPath(rm *receiverFileMapping) string {
	if rm.CompletedPath != "" {
		return rm.CompletedPath
	}
	if rm.FileName == "" {
		return ""
	}
	if rm.State != receiverCompleted && rm.State != receiverWaitingAck {
		return ""
	}
	return resolveExistingDownload(m.downloadDir, rm.FileName, rm.FileHash)
}

// All receiver commands await a response. An uncertain send is pending,
// just like a queued one. The manager's stall/ack timer owns the next
// attempt, and a late reply still needs the current state and epoch.
func (m *Manager) sendPendingCommand(peer domain.PeerIdentity, payload domain.FileCommandPayload) error {
	err := m.sendCommand(peer, payload)
	if errors.Is(err, ErrSendUnconfirmed) {
		return nil
	}
	return err
}

// requestNextChunk sends a chunk_request to the sender.
func (m *Manager) requestNextChunk(
	fileID domain.MessageRef,
	sender domain.PeerIdentity,
	offset uint64,
	size uint32,
) error {
	reqData, err := json.Marshal(domain.ChunkRequestPayload{
		FileID: domain.FileID(fileID.ID),
		Offset: offset,
		Size:   size,
	})
	if err != nil {
		return fmt.Errorf("marshal chunk request: %w", err)
	}

	payload := domain.FileCommandPayload{
		Command: domain.FileActionChunkReq,
		Data:    reqData,
	}

	return m.sendPendingCommand(sender, payload)
}

// onDownloadComplete handles the transition from verifying → waiting_ack.
func (m *Manager) onDownloadComplete(
	fileID domain.MessageRef,
	partialPath, expectedHash string,
	sender domain.PeerIdentity,
	generation uint64,
) {
	// Caller contract: the per-mapping writePartialMu AND this file id's .part
	// stripe (Manager.lockPartial) must both be held by the caller across this
	// entire function. HandleChunkResponse
	// grabs it before writeChunkToFile and keeps it through the
	// commit + state transition + verify + rename sequence so a
	// duplicate final chunk cannot poison the partial in any gap.
	// Tests that invoke onDownloadComplete directly must lock
	// mapping.writePartialMu themselves before the call.
	m.mu.Lock()
	mapping, ok := m.receiverMaps[fileID]
	if !ok || mapping.State != receiverVerifying || mapping.Generation != generation {
		m.mu.Unlock()
		return
	}
	m.mu.Unlock()

	// failVerification marks the mapping as failed (if this verifier still
	// owns it by generation), removes the .part file, and logs the reason.
	// Five verification steps share this cleanup path — the helper avoids
	// repeating markReceiverFailed + removePartial + return in each branch.
	failVerification := func(err error, msg string) {
		m.markReceiverFailed(mapping, receiverVerifying, generation)
		log.Error().Err(err).Str("file_id", logID(fileID.ID)).Msg(msg)
		// Delete .part only if this verifier still owns the mapping.
		if m.receiverStateIs(fileID, receiverFailed, generation) {
			_ = os.Remove(partialPath)
		}
	}

	// Verify the partial file is not a symlink and matches the expected
	// SHA-256 hash using a single file descriptor. This eliminates the
	// TOCTOU window that existed when checking the path with Lstat and
	// then reopening it for hashing — a local attacker could have swapped
	// the file between those two operations.
	//
	// verifyPartialIntegrity returns the Fstat identity of the verified
	// fd so we can detect post-verification swaps before os.Rename.
	verifiedInfo, err := verifyPartialIntegrity(partialPath, expectedHash)
	if err != nil {
		failVerification(err, "file_transfer: partial file integrity check failed")
		return
	}

	// Move to downloads directory with the original file name.
	// Both MkdirAll and Rename must succeed before acknowledging the
	// transfer — if the verified file cannot be persisted, the sender
	// must not release its transmit copy.
	// Choosing the destination and moving the file onto it happen under the
	// download-namespace lock, so an erasure cannot decide that this path is
	// unowned and unlink it between the two. Released as soon as the file is
	// there: from that moment the mapping — still verifying — is what makes an
	// erasure leave the path alone.
	// The .part stripe is the CALLER's (HandleChunkResponse holds it from its
	// ownership checks through this call, exactly as it holds writePartialMu),
	// and the namespace of the directory this file moves into is taken here.
	// Together they are what stops a cancel recycling the id — or a new attempt
	// writing the same .part — between the check below and the rename.
	m.downloadNamespaceMu.Lock()

	// Whether this transfer still exists is asked HERE, under the same lock the
	// rename happens under and the erasure of a deleted message takes.
	//
	// The rename is what creates a file: before it there is a .part that the
	// mapping names, after it a download that only this verifier knows the path
	// of. A message deleted in between leaves an erasure that goes looking for a
	// file which is not there yet, finishes, and is dropped — and the rename
	// then puts the file on disk with nothing left that knows about it. Asking
	// before the rename means a deletion either finds the file (it renamed
	// first) or stops it from ever being written.
	stillOurs, takenOver := m.verifierStandingLocked(fileID, mapping, generation)
	if !stillOurs {
		// The .part goes with it — unless the id has been TAKEN OVER. Its path
		// is derived from the file id, so a transfer cancelled and started
		// again writes to the very same place, and that file is the new
		// attempt's, not this verifier's to delete. Ownership, not inode
		// identity: a filesystem is free to hand the same inode to the file
		// that replaced ours.
		if !takenOver {
			_ = os.Remove(partialPath)
		}
		m.downloadNamespaceMu.Unlock()
		log.Info().Str("file_id", logID(fileID.ID)).
			Bool("taken_over", takenOver).
			Msg("file_transfer: the transfer was cancelled or deleted before its file was stored; nothing is written")
		return
	}

	completedPath := completedDownloadPath(m.downloadDir, mapping.FileName, mapping.FileHash)

	// Verify the completed path stays within the downloads directory.
	if err := ensureWithinDir(m.downloadDir, completedPath); err != nil {
		m.downloadNamespaceMu.Unlock()
		failVerification(err, "file_transfer: completed path escapes download directory")
		return
	}

	if err := os.MkdirAll(filepath.Dir(completedPath), 0o700); err != nil {
		m.downloadNamespaceMu.Unlock()
		failVerification(err, "file_transfer: create download dir failed")
		return
	}

	// Re-verify that the file at partialPath is the same inode we just
	// hashed. This closes the TOCTOU window between verifyPartialIntegrity
	// (which closed its fd) and os.Rename: a local attacker who swaps the
	// verified file for a symlink or different file in that gap will be
	// detected by the inode mismatch.
	if err := verifyFileIdentity(partialPath, verifiedInfo); err != nil {
		m.downloadNamespaceMu.Unlock()
		failVerification(err, "file_transfer: partial file identity changed before rename")
		return
	}

	renameErr := os.Rename(partialPath, completedPath)
	m.downloadNamespaceMu.Unlock()
	if renameErr != nil {
		failVerification(renameErr, "file_transfer: move completed file failed")
		return
	}

	// Finalize the verified download: guard on state+generation, then
	// transition to waitingAck and send file_downloaded. verifiedInfo is
	// the pre-rename Fstat identity — since os.Rename preserves the inode,
	// it also identifies the file now at completedPath and is used by the
	// stale-cleanup branch to avoid deleting a different attempt's file
	// that may have atomically overwritten completedPath.
	if !m.finalizeVerifiedDownload(fileID, mapping, generation, completedPath, verifiedInfo, sender) {
		return
	}

	log.Info().
		Str("file_id", logID(fileID.ID)).
		Str("path", completedPath).
		Msg("file_transfer: file verified and stored")
}

// finalizeVerifiedDownload is the post-rename tail of onDownloadComplete.
// It checks that the mapping is still owned by this verifier (state AND
// generation), transitions to receiverWaitingAck, and sends file_downloaded.
// Returns true if the transition and send were attempted, false if the
// verifier is stale (cancelled or superseded by a restart of the same
// fileID) and the completed file was cleaned up.
//
// Generation guard rationale: a concurrent CancelDownload resets the
// mapping to available and bumps Generation; the user may then restart
// the same fileID, and a new attempt can advance back to receiverVerifying.
// Without this guard a stale verifier goroutine would see the matching
// receiverVerifying state, overwrite CompletedPath with its old blob's
// path, transition the NEW attempt to waitingAck, and send file_downloaded
// for a file the user explicitly abandoned. The verify-failure path uses
// the same combined state+generation check via markReceiverFailed.
//
// File-identity cleanup rationale: cancel+restart of the same fileID
// resolves to the same completedPath (identical FileName+FileHash). If
// the stale verifier reaches the mismatch branch after a NEW attempt has
// already renamed its own verified file into place, a path-only unlink
// would delete the new attempt's legitimate file. verifiedInfo captures
// the inode identity of the file this verifier renamed; removeOwnedFile
// uses os.SameFile to only unlink when completedPath still points at our
// inode. If another attempt's atomic rename replaced our inode, we skip.
func (m *Manager) finalizeVerifiedDownload(
	fileID domain.MessageRef,
	mapping *receiverFileMapping,
	generation uint64,
	completedPath string,
	verifiedInfo os.FileInfo,
	sender domain.PeerIdentity,
) bool {
	m.mu.Lock()
	// Map-ownership check: the verifier captured `mapping` under the
	// mutex at the start of onDownloadComplete; while it ran outside
	// the lock (hash + rename), CleanupTransferByMessageID could have
	// removed receiverMaps[fileID] entirely. The State / Generation
	// fields on the stale pointer would still satisfy the equality
	// checks below — the verifier would happily transition state on
	// a dead pointer and dispatch file_downloaded for a transfer the
	// user already deleted.
	//
	// Guard against that by requiring receiverMaps[fileID] to still
	// hold the SAME pointer the verifier started with. If it does
	// not (entry deleted, or the entry has been replaced by a newer
	// register-receive for the same FileID), abort and clean the
	// file we already renamed.
	current, ok := m.receiverMaps[fileID]
	if !ok || current != mapping || mapping.State != receiverVerifying || mapping.Generation != generation {
		currentState := mapping.State
		currentGeneration := mapping.Generation
		m.mu.Unlock()
		log.Info().
			Str("file_id", logID(fileID.ID)).
			Bool("entry_present", ok).
			Bool("same_pointer", ok && current == mapping).
			Str("state", string(currentState)).
			Uint64("verifier_generation", generation).
			Uint64("current_generation", currentGeneration).
			Msg("file_transfer: verification completed but transfer was cancelled, deleted, or restarted, aborting")
		// The completed file was already renamed to completedPath. Clean it
		// up only if our inode is still there: a newer attempt may have
		// atomically overwritten completedPath with its own legitimately
		// verified file, in which case we must not delete it.
		if !m.removeOwnedFileInDownloadDir(completedPath, verifiedInfo, "post-verify cancel/delete cleanup") {
			// The file this verifier renamed is still there and nothing else
			// knows about it: the mapping is gone. Written down as work owed,
			// which is the one durable note this design allows, so the tick
			// and a restart can both finish it.
			m.mu.Lock()
			m.noteCleanupLocked(pendingCleanup{
				Ref:       fileID,
				Downloads: []pendingDownload{{Path: completedPath, Name: mapping.FileName, Hash: mapping.FileHash}},
				NotedAt:   time.Now(),
			})
			m.cleanupsDirty = true
			if err := m.saveMappingsLockedErr(); err != nil {
				log.Error().Err(err).Str("file_id", logID(fileID.ID)).
					Msg("file_transfer: could not record the erasure of a file left by a cancelled verifier")
			}
			m.mu.Unlock()
		}
		return false
	}
	mapping.State = receiverWaitingAck
	mapping.CompletedPath = completedPath
	mapping.DownloadedSentAt = time.Now()
	mapping.DownloadedBackoff = initialRetryTimeout

	if err := m.saveMappingsLockedErr(); err != nil {
		// Persist failed but the completed file is already durably stored at
		// completedPath. Rolling back to receiverVerifying would strand the
		// transfer for the entire session: tickReceiverMappings has no case
		// for receiverVerifying, and the .part file is gone after rename.
		//
		// Instead, keep the in-memory state at receiverWaitingAck and proceed
		// with sending file_downloaded. The mapping is live in memory and will
		// drive the ack retry cycle normally. If the process crashes before a
		// successful persist, reconcileVerifyingOnStartup Case 1 will find
		// the completed file and reconstruct waitingAck from disk.
		//
		// This mirrors PrepareAndSend where Commit failure after a sent DM
		// is non-fatal — the in-memory mapping serves the current session.
		log.Error().Err(err).
			Str("file_id", logID(fileID.ID)).
			Str("completed_path", completedPath).
			Msg("file_transfer: persist waiting_ack failed after rename — proceeding in memory, will reconcile on restart")
	}

	// Snapshot fields needed by the post-completion callback BEFORE
	// releasing the mutex — the mapping pointer is shared state and a
	// concurrent CleanupTransferByMessageID could race the callback
	// otherwise. Locking contract requires the callback itself to run
	// outside m.mu.
	completionEvent := ReceiverDownloadCompletedEvent{
		Ref:         fileID,
		FileID:      domain.FileID(fileID.ID),
		Sender:      sender,
		FileName:    mapping.FileName,
		FileSize:    mapping.FileSize,
		ContentType: mapping.ContentType,
	}
	cb := m.onReceiverDownloadComplete
	m.mu.Unlock()

	m.sendFileDownloaded(fileID, sender)

	// Notify subscribers (e.g. desktop UI playing a download-done audio
	// cue) AFTER persistence and the wire-side file_downloaded send so
	// the visible event "download finished" never precedes the durable
	// state transition. Failures inside the callback must not influence
	// this path — invoke it synchronously to keep ordering deterministic
	// for tests and let the subscriber decide whether to off-load to a
	// goroutine.
	if cb != nil {
		cb(completionEvent)
	}
	return true
}

// sendFileDownloaded sends a file_downloaded command to the sender. It
// attaches the ServingEpoch stashed on the receiver mapping from the most
// recent chunk_response; the sender uses this to reject stale replays from
// a prior serving run of the same FileID.
//
// The function verifies that the mapping is still in receiverWaitingAck
// and marshals the wire payload in a single lock acquisition. This
// guarantees that if CancelDownload (or any other state mutation) runs
// concurrently, it either completes before the lock — causing the guard
// to fail — or blocks until after the payload is committed. A generation
// check is not needed because CancelDownload rejects receiverWaitingAck
// (only downloading/verifying/waitingRoute are cancellable), so the state
// alone is a sufficient guard.
//
// If no mapping exists for fileID (cleanup race), the command is not sent.
// The epoch is 0 only when no chunk_response of this run carried one, which
// happens only when the sender's mapping has no recorded run either; the
// sender accepts the frame only while the epochs are equal.
func (m *Manager) sendFileDownloaded(fileID domain.MessageRef, sender domain.PeerIdentity) {
	m.mu.Lock()
	mapping, ok := m.receiverMaps[fileID]
	if !ok || mapping.State != receiverWaitingAck {
		m.mu.Unlock()
		return
	}
	epoch := mapping.ServingEpoch
	gen := mapping.Generation

	// Marshal under lock so the decision and the wire bytes are committed
	// atomically — no TOCTOU gap for concurrent state mutations.
	dlData, err := json.Marshal(domain.FileDownloadedPayload{
		FileID: domain.FileID(fileID.ID),
		Epoch:  epoch,
	})
	if err != nil {
		m.mu.Unlock()
		log.Error().Err(err).Msg("file_transfer: marshal file_downloaded failed")
		return
	}
	payload := domain.FileCommandPayload{
		Command: domain.FileActionDownloaded,
		Data:    dlData,
	}
	m.mu.Unlock()

	if err := m.sendPendingCommand(sender, payload); err != nil {
		log.Debug().Err(err).
			Str("file_id", logID(fileID.ID)).
			Uint64("serving_epoch", epoch).
			Uint64("generation", gen).
			Msg("file_transfer: send file_downloaded failed")
	}
}

// writeChunkToFile writes chunk data at the specified offset in the partial file.
// Validates that the resulting file size stays within maxPartialDownloadStorage
// to prevent denial-of-service via sparse file allocation.
//
// Symlink defense (two layers):
//
//  1. Kernel no-follow where available: openNoFollow uses O_NOFOLLOW on
//     platforms that support it, making the kernel reject the open with ELOOP
//     if the final path component is a symlink. This prevents the file at the
//     symlink target from being created or opened in the first place — closing
//     the window where O_CREATE would follow the symlink before any user-space
//     check could run.
//
//  2. verifyNotSymlink (defense in depth): after the open, Lstat on the path
//     is compared with Fstat on the fd. This catches the TOCTOU race where an
//     attacker replaces a regular file with a symlink between open and write.
func writeChunkToFile(path string, offset uint64, data []byte, expectedFileSize uint64) error {
	dataLen := uint64(len(data))

	// Guard against uint64 overflow: if offset + dataLen wraps around,
	// the sum will be smaller than either operand.
	if dataLen > 0 && offset > ^uint64(0)-dataLen {
		return fmt.Errorf("chunk offset+length overflows uint64: offset=%d len=%d", offset, dataLen)
	}

	endOffset := offset + dataLen
	if endOffset > expectedFileSize {
		return fmt.Errorf("chunk would exceed expected file size: offset=%d len=%d expected=%d", offset, len(data), expectedFileSize)
	}
	if endOffset > maxPartialDownloadStorage {
		return fmt.Errorf("chunk would exceed storage limit: %d > %d", endOffset, maxPartialDownloadStorage)
	}

	f, err := openNoFollow(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	// Defense in depth: even though openNoFollow already rejected symlinks
	// at the kernel level, verify inode identity to catch a TOCTOU swap
	// that occurred between open and this point (e.g. an attacker replaces
	// the regular file with a symlink after the open succeeded).
	if err := verifyNotSymlink(path, f); err != nil {
		return fmt.Errorf("partial file symlink check: %w", err)
	}

	if _, err := f.WriteAt(data, int64(offset)); err != nil {
		return err
	}
	// The durable offset must never run ahead of the actual file.
	if err := f.Sync(); err != nil {
		return err
	}
	if offset == 0 {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

// ---------------------------------------------------------------------------
// Receiver tick — periodic maintenance
// ---------------------------------------------------------------------------

// receiverTickAction describes a deferred side-effect collected during the
// locked scan phase of tickReceiverMappings. Actions that require I/O (network
// sends, file removal) are executed after the lock is released.
//
// requiredState is the receiver state that must still hold when the action
// executes. Between the snapshot (under lock) and execution (outside lock),
// CancelDownload or CleanupPeerTransfers may have changed or removed the
// mapping — the dispatch loop skips actions whose state no longer matches.
type receiverTickAction struct {
	partialPath   string
	kind          receiverTickActionKind
	requiredState receiverState
	generation    uint64 // mapping generation at snapshot time; stale actions are skipped
	fileID        domain.MessageRef
	sender        domain.PeerIdentity
	offset        uint64
	chunkSize     uint32
	snap          resumeSnapshot // only for actionResume
}

type receiverTickActionKind int

const (
	actionRetryChunk          receiverTickActionKind = iota // re-send chunk_request
	actionCleanupCancelled                                  // retry a cancelled partial
	actionCleanupFailed                                     // delete partial file after max retries
	actionRetryFileDownloaded                               // re-send file_downloaded
	actionResume                                            // resume downloading from waitingRoute
)

// tickReceiverMappings performs all periodic maintenance on receiver mappings
// in a single pass: stall detection for active downloads, ack retries with
// backoff, auto-resume for waiting_route transfers, and cleanup of completed
// entries. The single-pass design ensures that every state is handled exactly
// once and new per-state rules cannot be silently missed.
func (m *Manager) tickReceiverMappings() {
	m.refreshReceiverRoutes(domain.PeerIdentity{}, time.Time{})
}

// This predicate runs with m.mu held. The callback is a local read.
func (m *Manager) needsFileRoute(peer domain.PeerIdentity) bool {
	return m.peerReachable != nil && !m.peerReachable(peer)
}

// FileRouteChanged wakes only downloads already accepted by the user.
// A transient path disappearing must not reset offsets or consume retries.
func (m *Manager) FileRouteChanged(peer domain.PeerIdentity) {
	if !peer.IsZero() {
		m.refreshReceiverRoutes(peer, time.Time{})
	}
}

// RetryFirstMeshChunks covers a relay's first route publication. Only
// downloads already waiting for offset zero at the time of the notification
// may spend one of their usual retries. Later stalls keep the normal timeout.
func (m *Manager) RetryFirstMeshChunks(peer domain.PeerIdentity, resumed time.Time) {
	if !peer.IsZero() && !resumed.IsZero() {
		m.refreshReceiverRoutes(peer, resumed)
	}
}

func (m *Manager) refreshReceiverRoutes(peer domain.PeerIdentity, retryBefore time.Time) {
	now := time.Now()
	notify := !peer.IsZero()
	var missing []domain.PeerIdentity

	m.mu.Lock()

	var actions []receiverTickAction
	changed := false

	for id, rm := range m.receiverMaps {
		if notify && rm.Sender != peer {
			continue
		}
		if !retryBefore.IsZero() {
			if rm.State != receiverDownloading || rm.NextOffset != 0 || rm.ChunkRetries != 0 ||
				rm.LastChunkAt.After(retryBefore) {
				continue
			}
		} else if notify {
			switch rm.State {
			case receiverDownloading:
				if m.peerReachable != nil && !m.peerReachable(peer) {
					rm.State = receiverWaitingRoute
					changed = true
				}
				continue
			case receiverWaitingAck:
				if m.peerReachable != nil && m.peerReachable(peer) {
					actions = append(actions, receiverTickAction{kind: actionRetryFileDownloaded, requiredState: receiverWaitingAck, generation: rm.Generation, fileID: rm.Ref, sender: peer})
				}
				continue
			case receiverWaitingRoute:
				// Reuse the normal generation-checked resume below.
			default:
				continue
			}
		}
		switch rm.State {

		case receiverAvailable:
			if rm.cancelPending {
				actions = append(actions, receiverTickAction{
					kind:   actionCleanupCancelled,
					fileID: id, partialPath: rm.PartialPath, generation: rm.Generation,
				})
			}

		// --- Active download: stall detection ---
		case receiverDownloading:
			if retryBefore.IsZero() && now.Sub(rm.LastChunkAt) < chunkRequestStallTimeout {
				continue
			}

			// Sender unreachable → park in waitingRoute. The transfer
			// auto-resumes when routes recover.
			if m.peerReachable != nil && !m.peerReachable(rm.Sender) {
				rm.State = receiverWaitingRoute
				missing = append(missing, rm.Sender)
				changed = true
				log.Info().
					Str("file_id", logID(string(rm.FileID))).
					Str("sender", rm.Sender.String()).
					Msg("file_transfer: sender unreachable, pausing download")
				continue
			}

			rm.ChunkRetries++
			rm.LastChunkAt = now

			if rm.ChunkRetries > maxChunkRequestRetries {
				rm.State = receiverFailed
				rm.CompletedAt = now
				changed = true
				actions = append(actions, receiverTickAction{
					kind:          actionCleanupFailed,
					requiredState: receiverFailed,
					generation:    rm.Generation,
					fileID:        rm.Ref,
					partialPath:   rm.PartialPath,
				})
				continue
			}

			changed = true
			actions = append(actions, receiverTickAction{
				kind:          actionRetryChunk,
				requiredState: receiverDownloading,
				generation:    rm.Generation,
				fileID:        rm.Ref,
				partialPath:   rm.PartialPath,
				sender:        rm.Sender,
				offset:        rm.NextOffset,
				chunkSize:     rm.ChunkSize,
			})

		// --- Ack retry: advance counter unconditionally, send only when reachable ---
		case receiverWaitingAck:
			if now.Sub(rm.DownloadedSentAt) < rm.DownloadedBackoff {
				continue
			}

			// Counter and backoff advance regardless of sender reachability.
			// Without this, an offline sender would prevent the retry budget
			// from draining, leaving the transfer stuck forever.
			rm.DownloadedSentAt = now
			rm.DownloadedRetries++
			rm.DownloadedBackoff *= time.Duration(retryBackoffMultiplier)
			if rm.DownloadedBackoff > maxRetryTimeout {
				rm.DownloadedBackoff = maxRetryTimeout
			}
			changed = true

			if rm.DownloadedRetries > 20 {
				rm.State = receiverCompleted
				rm.CompletedAt = now
				log.Info().
					Str("file_id", logID(string(rm.FileID))).
					Str("sender", rm.Sender.String()).
					Msg("file_transfer: waiting_ack retries exhausted, completing locally")
				continue
			}

			// Skip the actual send when the sender is offline — the counter
			// still advanced above so the budget drains on schedule.
			if m.peerReachable != nil && !m.peerReachable(rm.Sender) {
				missing = append(missing, rm.Sender)
				continue
			}

			actions = append(actions, receiverTickAction{
				kind:          actionRetryFileDownloaded,
				requiredState: receiverWaitingAck,
				generation:    rm.Generation,
				fileID:        rm.Ref,
				partialPath:   rm.PartialPath,
				sender:        rm.Sender,
			})

		// --- Auto-resume: sender reappeared ---
		case receiverWaitingRoute:
			if m.needsFileRoute(rm.Sender) {
				missing = append(missing, rm.Sender)
				continue
			}

			snap := m.prepareResumeLocked(rm.Ref, rm)
			changed = true
			actions = append(actions, receiverTickAction{
				kind:          actionResume,
				requiredState: receiverDownloading,
				generation:    rm.Generation,
				fileID:        rm.Ref,
				partialPath:   rm.PartialPath,
				sender:        rm.Sender,
				snap:          snap,
			})

			log.Info().
				Str("file_id", logID(string(rm.FileID))).
				Str("sender", rm.Sender.String()).
				Uint64("offset", snap.startOffset).
				Msg("file_transfer: sender reachable again, resuming download")

		// --- TTL cleanup for a download that ended with nothing to show ---
		//
		// FAILED only. A COMPLETED mapping is the one thing that ties a message
		// to the file it delivered, and dropping it on an age alone leaves the
		// file on disk with nothing that can ever name it again: clearing that
		// chat months later erases the message and cannot erase its attachment.
		// It goes when the message goes (CleanupTransferByMessageID) or when
		// the contact does — never on a timer.
		case receiverFailed:
			if now.Sub(rm.CompletedAt) > tombstoneTTL {
				delete(m.receiverMaps, id)
				changed = true
			}
		}
	}

	if changed {
		m.saveMappingsLocked()
	}
	m.mu.Unlock()

	if !notify && m.discoverRoute != nil {
		for _, sender := range missing {
			if m.discoverRoute(sender) {
				break
			}
		}
	}
	// Execute deferred I/O actions outside the lock.
	// Each action carries requiredState+generation — the receiver state that
	// must still hold at execution time. Each action kind has its own guard
	// inside the dispatch method so the state check and the I/O commitment
	// are in the same call, minimising the TOCTOU window between check and send.
	for _, a := range actions {
		m.executeReceiverAction(a)
	}
}

// executeReceiverAction dispatches a single deferred receiver tick action.
// Called outside the lock after tickReceiverMappings has released m.mu.
//
// Actions that perform network I/O use guardedChunkRetry / guardedResume /
// sendFileDownloaded — each of which checks state+generation AND marshals
// the wire payload in a single lock acquisition, then sends outside the lock.
// This eliminates the TOCTOU gap that existed when receiverStateIs and the
// send were separate operations: CancelDownload can no longer sneak between
// the decision and the I/O because the payload is committed before the lock
// is released.
//
// actionCleanupFailed only touches a local file and is idempotent, so
// it does not need a state guard.
func (m *Manager) executeReceiverAction(a receiverTickAction) {
	switch a.kind {
	case actionRetryChunk:
		m.guardedChunkRetry(a)

	case actionCleanupCancelled:
		if err := m.finishCancellation(a.fileID, a.partialPath, a.generation); err != nil {
			log.Warn().Err(err).Str("file_id", logID(a.fileID.ID)).Msg("file_transfer: cancelled partial cleanup pending")
		}

	case actionCleanupFailed:
		log.Warn().Str("file_id", logID(a.fileID.ID)).Msg("file_transfer: download failed after max chunk retries")
		m.removeFailedPartial(a)

	case actionRetryFileDownloaded:
		m.sendFileDownloaded(a.fileID, a.sender)

	case actionResume:
		m.guardedResume(a)
	}
}

// guardedChunkRetry atomically validates receiver state+generation and
// marshals the chunk_request payload in a single lock acquisition. The
// network send happens after the lock is released, but the go/no-go
// decision and the wire bytes are committed while the mapping cannot
// change. This closes the TOCTOU that existed when receiverStateIs and
// requestNextChunk were separate unlocked calls.
func (m *Manager) guardedChunkRetry(a receiverTickAction) {
	m.mu.Lock()
	rm, ok := m.receiverMaps[a.fileID]
	if !ok || rm.State != a.requiredState || rm.Generation != a.generation || rm.NextOffset != a.offset {
		m.mu.Unlock()
		return
	}

	// Marshal the payload while the lock guarantees state consistency.
	payload, err := buildChunkRequestPayload(a.fileID, a.offset, a.chunkSize)
	m.mu.Unlock()

	if err != nil {
		log.Warn().Err(err).Str("file_id", logID(a.fileID.ID)).Msg("file_transfer: marshal stalled chunk retry failed")
		return
	}

	log.Info().
		Str("file_id", logID(a.fileID.ID)).
		Uint64("offset", a.offset).
		Msg("file_transfer: retrying stalled chunk request")

	if m.onChunkStall != nil {
		m.onChunkStall(a.sender, payload)
	}
	if err := m.sendPendingCommand(a.sender, payload); err != nil {
		log.Warn().Err(err).Str("file_id", logID(a.fileID.ID)).Msg("file_transfer: stalled chunk retry failed")
	}
}

// removeFailedPartial drops the .part of a download that ran out of retries.
//
// Under the file id's stripe and guarded by the generation the action was built
// for: the path is shared with any transfer registered for that id since, and
// this action is dispatched from a tick that may be several moments old.
func (m *Manager) removeFailedPartial(a receiverTickAction) {
	release := m.lockPartialPath(a.partialPath)
	defer release()

	m.mu.Lock()
	rm, ok := m.receiverMaps[a.fileID]
	stale := !ok || rm.Generation != a.generation
	m.mu.Unlock()
	if stale {
		log.Debug().Str("file_id", logID(a.fileID.ID)).
			Msg("file_transfer: a newer attempt owns this id; its partial is not the failed one's to remove")
		return
	}
	if err := os.Remove(a.partialPath); err != nil && !os.IsNotExist(err) {
		log.Warn().Err(err).Str("file_id", logID(a.fileID.ID)).
			Msg("file_transfer: remove partial file of a failed download failed")
	}
}

// guardedResume atomically validates receiver state+generation and marshals
// the chunk_request payload in a single lock acquisition, then sends outside
// the lock. On send failure, the rollback is also generation-guarded.
//
// truncatePartialFile runs before the guarded send, and carries the generation
// this action was built for: the file it removes is shared with whatever
// transfer holds the id now, so removing it is guarded, not idempotent.
func (m *Manager) guardedResume(a receiverTickAction) {
	if !m.truncatePartialFile(a.snap, a.generation) {
		// The snapshot this action was built from is behind: a chunk was
		// accepted after the tick decided to resume. Sending its request would
		// ask for bytes the transfer already has, and a failed send would roll
		// the offset back over them.
		return
	}

	m.mu.Lock()
	rm, ok := m.receiverMaps[a.fileID]
	if !ok || rm.State != a.requiredState || rm.Generation != a.generation || rm.NextOffset != a.snap.startOffset {
		m.mu.Unlock()
		return
	}

	payload, err := buildChunkRequestPayload(a.snap.fileID, a.snap.startOffset, a.snap.chunkSize)
	m.mu.Unlock()

	if err != nil {
		log.Warn().Err(err).Str("file_id", logID(a.fileID.ID)).Msg("file_transfer: marshal resume chunk request failed")
		return
	}

	if sendErr := m.sendPendingCommand(a.sender, payload); sendErr != nil {
		m.rollbackResume(a.snap)
		log.Warn().Err(sendErr).
			Str("file_id", logID(a.fileID.ID)).
			Uint64("offset", a.snap.startOffset).
			Msg("file_transfer: resume chunk request failed")
	}
}

// buildChunkRequestPayload marshals a chunk_request FileCommandPayload.
// Pure computation, safe to call under a mutex.
func buildChunkRequestPayload(fileID domain.MessageRef, offset uint64, size uint32) (domain.FileCommandPayload, error) {
	reqData, err := json.Marshal(domain.ChunkRequestPayload{
		FileID: domain.FileID(fileID.ID),
		Offset: offset,
		Size:   size,
	})
	if err != nil {
		return domain.FileCommandPayload{}, fmt.Errorf("marshal chunk request: %w", err)
	}
	return domain.FileCommandPayload{
		Command: domain.FileActionChunkReq,
		Data:    reqData,
	}, nil
}
