package filetransfer

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// ---------------------------------------------------------------------------
// State machine states
// ---------------------------------------------------------------------------

// senderState tracks a single file being served to a recipient.
type senderState string

const (
	senderAnnounced senderState = "announced" // file_announce sent, awaiting first chunk_request
	senderServing   senderState = "serving"   // actively sending chunks
	senderCompleted senderState = "completed" // file_downloaded received and acked
	senderTombstone senderState = "tombstone" // transfer expired/canceled, kept for dedup
	// senderAwaitingSend — the file_announce is held for the recipient's
	// post-quantum key and has not left yet. The mapping keeps the blob and
	// survives a restart, but nothing is served under it: the recipient has
	// not been told the file exists.
	senderAwaitingSend senderState = "awaiting_send"
)

// validSenderStates enumerates all known sender states. Used by loadMappings
// to reject persisted entries with corrupted or unknown state strings.
var validSenderStates = map[senderState]struct{}{
	senderAnnounced:    {},
	senderServing:      {},
	senderCompleted:    {},
	senderTombstone:    {},
	senderAwaitingSend: {},
}

// ---------------------------------------------------------------------------
// File mappings
// ---------------------------------------------------------------------------

// senderFileMapping tracks a file being sent to a specific recipient.
type senderFileMapping struct {
	Ref         domain.MessageRef
	FileID      domain.FileID
	FileHash    string
	FileName    string
	FileSize    uint64
	ContentType string
	Recipient   domain.PeerIdentity
	State       senderState
	// PreServeState is the state the mapping was in immediately before it
	// transitioned into senderServing for the current request. It is used
	// by tickSenderMappings to correctly restore the pre-serve state when
	// a stalled serving slot is reclaimed. Without it, a re-download that
	// started from senderCompleted would be downgraded to senderAnnounced
	// on stall reclaim — changing semantics visibly (live sender quota
	// accounting, active snapshots/UI) and losing the fact that the
	// original transfer had already completed.
	//
	// Only meaningful while State == senderServing. Reset (to empty string)
	// on every transition away from senderServing (completed/tombstone/
	// reclaim). An empty PreServeState on a senderServing mapping — e.g.
	// from older persisted JSON — is treated as senderAnnounced for
	// backwards compatibility.
	PreServeState senderState
	CreatedAt     time.Time
	CompletedAt   time.Time
	BytesServed   uint64    // cumulative bytes sent via chunk_response
	ProgressBytes uint64    // highest contiguous byte position ever served
	LastServedAt  time.Time // last time a chunk was successfully served
	TransmitPath  string    // internal-only, never exposed in RPC/protocol

	// ServingEpoch is a monotonic counter identifying the current serving
	// run of this FileID. It is bumped by validateChunkRequest on every
	// genuine transition from a non-serving state into senderServing and
	// is echoed in every outgoing chunk_response. When a delayed
	// file_downloaded from a previous completed run arrives during a
	// re-download (which reuses the same FileID), it carries the prior
	// epoch and HandleFileDownloaded rejects it — preventing the stale
	// replay from flipping the active re-download back to senderCompleted,
	// acking prematurely, and freeing the serving slot. A zero value means
	// no serving run has been recorded: the mapping has never served, or it
	// was persisted before the epoch existed and has not served since. The
	// gate is the same for it — the echoed epoch must equal this one — so
	// such a mapping completes only with a frame that carries no epoch either.
	ServingEpoch uint64

	// restored marks a mapping read back from disk at startup rather than
	// committed by this run. Not persisted. Only a restored held announce
	// can be an orphan of a crash between its commit and its message — one
	// committed by this run has its message written right after.
	restored bool
}

// ---------------------------------------------------------------------------
// Resource limits
// ---------------------------------------------------------------------------

const (
	maxPartialDownloadStorage uint64 = 1 << 30 // 1 GB
	maxFileMappings           int    = 256
	tombstoneTTL                     = 30 * 24 * time.Hour // 30 days
	initialRetryTimeout              = 60 * time.Second
	maxRetryTimeout                  = 600 * time.Second
	retryBackoffMultiplier           = 2
	chunkRequestStallTimeout         = 30 * time.Second
	maxChunkRequestRetries           = 10
	senderServingStallTimeout        = 10 * time.Minute // release abandoned serving runs
	// maxAwaitingSendMappings bounds the announces held for their
	// recipients' keys. Each one pins a transmit blob on disk until its key
	// arrives, which may be never; the bound is the same as for the active
	// mappings, so the held ones can at most double what the sender keeps.
	maxAwaitingSendMappings = 256
)

// ErrAwaitingSendLimitReached — maxAwaitingSendMappings announces are already
// held for their recipients' keys; another one is refused before anything
// is sent.
var ErrAwaitingSendLimitReached = errors.New("file transfer: too many file announces wait for their recipients' keys")

// ErrAwaitingSendMissing — there is no held announce under the reference:
// it was never held, it already left, or it was removed.
var ErrAwaitingSendMissing = errors.New("file transfer: no file announce waits under this reference")

// ---------------------------------------------------------------------------
// FileTransferManager
// ---------------------------------------------------------------------------

// Manager handles the application-level file transfer logic:
// chunk request/response, integrity verification, resume, and state machine
// transitions. It operates independently of the DM pipeline — file commands
// are never stored in chatlog.
//
// Persistence: sender and receiver mappings are persisted to a JSON file
// (<dataDir>/transfers-<identity_short>-<port>.json) after every state
// transition. On startup, the mappings are loaded from disk and the FileStore
// ref counts are rebuilt from active sender entries.
type Manager struct {
	mu           sync.Mutex
	senderMaps   map[domain.MessageRef]*senderFileMapping
	receiverMaps map[domain.MessageRef]*receiverFileMapping
	// pendingCleanups are the erasures a deletion still owes: the files
	// of a message whose mapping is already gone but whose bytes are not.
	// Persisted with the mappings, in the same write, and retried by the
	// maintenance tick. See cleanup_intents.go.
	pendingCleanups map[domain.MessageRef]*pendingCleanup
	// downloadNamespaceMu serialises the two operations that decide which file
	// sits at a download path: the erasure of a deleted message's download, and
	// the rename that lands a finished one.
	//
	// It exists because the pair "check that nobody owns this file" + "unlink
	// it" cannot be one step under m.mu — file I/O does not run under that
	// mutex here — and a rename landing between the two would have its file
	// erased a moment after it arrived. Both sides take THIS lock instead, so
	// one of them completes before the other begins.
	//
	// Lock order is partial stripe → downloadNamespaceMu → m.mu, never the
	// reverse.
	downloadNamespaceMu sync.Mutex
	// partialStripes serialise everything that creates, writes, renames or
	// removes ONE file id's .part.
	//
	// That path is derived from the id, so it is shared by a transfer, the
	// transfer that replaces it after a cancel, the verifier that renames it
	// away, and the erasure of a deleted message. Those live in four different
	// places and, until this lock, coordinated through four different pieces of
	// state — which is why every fix here produced another window: a chunk that
	// passed its ownership check could still create the file after an erasure
	// had looked for it and found nothing.
	//
	// Striped rather than one lock per id: a map of locks needs its own
	// lifecycle, and one global lock would serialise the chunk writes of
	// unrelated downloads. Collisions cost a little serialisation and nothing
	// else.
	partialStripes [64]sync.Mutex
	// runningCleanups are the erasures with an attempt in flight.
	//
	// An erasure runs its unlinks outside m.mu and then writes the outcome
	// back. Two attempts at the same intent — the one a deletion starts
	// immediately and the one the maintenance tick starts while it is still
	// going — would write their outcomes back in whatever order they finished,
	// so a slow FAILED attempt could restore an intent a fast successful one
	// had just retired, putting the record of a finished deletion back on disk.
	// One attempt per intent removes the question.
	runningCleanups map[domain.MessageRef]struct{}
	// cleanupsDirty means the intents in memory are ahead of the file. No
	// file may be unlinked while it is set: the whole guarantee is that
	// the record of what must be erased reaches the disk BEFORE the
	// erasure that makes the files unreachable.
	cleanupsDirty      bool
	pendingSenderSlots int    // sender slots reserved via PrepareFileAnnounce but not yet committed; protected by mu
	nextGeneration     uint64 // monotonic counter for receiver mapping generations; protected by mu
	store              *FileStore
	downloadDir        string
	startupErr         error
	mappingsPath       string // path to persisted transfers JSON
	localID            *identity.Identity
	sendCommand        func(dst domain.PeerIdentity, payload domain.FileCommandPayload) error
	peerBoxKey         func(domain.PeerIdentity) (string, bool) // returns base64 box key
	discoverRoute      func(domain.PeerIdentity) bool
	onChunkStall       func(peer domain.PeerIdentity, payload domain.FileCommandPayload)
	peerReachable      func(domain.PeerIdentity) bool // local check only, including live file streams
	// onReceiverDownloadComplete is invoked exactly once per successful
	// receiver-side verification, right after the mapping transitions from
	// receiverVerifying into receiverWaitingAck and the file is durably
	// stored at CompletedPath. Always called WITHOUT holding m.mu so the
	// callback may publish to ebus or call back into the node without
	// risking re-entrant deadlocks on the manager.
	//
	// Optional. nil disables the notification path entirely. Wired in
	// production from node.Service.initFileTransfer to publish
	// ebus.TopicFileDownloadCompleted, which the desktop UI subscribes
	// to in order to play the download-done audio cue.
	onReceiverDownloadComplete func(ReceiverDownloadCompletedEvent)
	stopCh                     chan struct{}
	// retryDone is closed when retryLoop exits; Stop joins on it so
	// callers (Service.Run teardown → NodeRuntime.Wait on the desktop
	// shutdown path) know no transfer-mapping writes or partial-file
	// operations are still running when they proceed to close storage.
	retryDone chan struct{}
	started   bool

	unknownMappingOrSender atomic.Uint64
	wrongEpoch             atomic.Uint64
}

// ReceiverDownloadCompletedEvent is the payload of the
// OnReceiverDownloadComplete callback. Carries enough context for a
// subscriber to identify the transfer without re-querying the manager.
type ReceiverDownloadCompletedEvent struct {
	Ref         domain.MessageRef
	FileID      domain.FileID
	Sender      domain.PeerIdentity
	FileName    string
	FileSize    uint64
	ContentType string
}

// ErrSendUnconfirmed means a command may already be on the wire. Retain the
// serving epoch or download state for late replies and normal timed retries.
// A transport may wrap this error to preserve the original diagnostic.
var ErrSendUnconfirmed = errors.New("file command send outcome unknown")

// Config holds dependencies for Manager.
type Config struct {
	Store        *FileStore
	DownloadDir  string
	MappingsPath string // path to persisted transfers JSON; empty disables persistence
	LocalID      *identity.Identity
	SendCommand  func(dst domain.PeerIdentity, payload domain.FileCommandPayload) error
	PeerBoxKey   func(domain.PeerIdentity) (string, bool)
	// DiscoverRoute schedules a lookup after releasing the manager mutex.
	DiscoverRoute func(domain.PeerIdentity) bool
	// OnChunkStall runs outside the manager lock before a timed-out chunk retry.
	OnChunkStall  func(peer domain.PeerIdentity, payload domain.FileCommandPayload)
	PeerReachable func(domain.PeerIdentity) bool // local check only, including live file streams
	// OnReceiverDownloadComplete fires exactly once per successful
	// receiver-side verification, immediately after the mapping enters
	// receiverWaitingAck and the verified file is on disk. Optional.
	// See Manager.onReceiverDownloadComplete for the locking contract.
	OnReceiverDownloadComplete func(ReceiverDownloadCompletedEvent)
}

// NewFileTransferManager creates a new manager. It loads persisted mappings
// from disk (if the file exists) and rebuilds FileStore ref counts from
// active sender entries. Call Start() to begin background goroutines.
func NewFileTransferManager(cfg Config) *Manager {
	m := &Manager{
		senderMaps:                 make(map[domain.MessageRef]*senderFileMapping),
		receiverMaps:               make(map[domain.MessageRef]*receiverFileMapping),
		store:                      cfg.Store,
		downloadDir:                cfg.DownloadDir,
		mappingsPath:               cfg.MappingsPath,
		localID:                    cfg.LocalID,
		sendCommand:                cfg.SendCommand,
		peerBoxKey:                 cfg.PeerBoxKey,
		onChunkStall:               cfg.OnChunkStall,
		peerReachable:              cfg.PeerReachable,
		discoverRoute:              cfg.DiscoverRoute,
		onReceiverDownloadComplete: cfg.OnReceiverDownloadComplete,
		stopCh:                     make(chan struct{}),
		retryDone:                  make(chan struct{}),
	}

	// Restore persisted state and rebuild FileStore ref counts.
	// Blob cleanup is NOT performed at startup — transmit blobs are
	// deleted only when identity or message is removed.
	activeHashes := m.loadMappings()
	if cfg.Store != nil && m.startupErr == nil {
		cfg.Store.ValidateOnStartup(activeHashes)
	}

	return m
}

// Start launches background goroutines for periodic maintenance.
func (m *Manager) Start() {
	if m.startupErr != nil {
		return
	}
	m.started = true
	go func() {
		defer close(m.retryDone)
		m.retryLoop()
	}()
}

// Stop terminates background goroutines and waits for them to exit, so
// the caller can rely on no further transfer-mapping writes or
// partial-file operations happening after it returns. The join is
// prompt: retryLoop selects on stopCh. No-op join when Start was never
// called.
func (m *Manager) Stop() {
	close(m.stopCh)
	if m.started {
		<-m.retryDone
	}
	// The last thing this manager does is forget the erasures it finished.
	// Without it, a user who deletes a message with an attachment and closes
	// the application leaves the intent — the message id, the files' paths, the
	// moment of deletion — in the mappings file until some later session's
	// maintenance tick happens to rewrite it.
	m.mu.Lock()
	m.flushCleanupsLocked()
	m.mu.Unlock()
}

// ---------------------------------------------------------------------------
// Sender-side operations
// ---------------------------------------------------------------------------

// SenderAnnounceToken is an opaque handle returned by PrepareFileAnnounce.
// It holds a reserved sender slot and a transmit-file pending reservation.
// The caller MUST call either Commit (on success) or Rollback (on failure).
// Rollback is idempotent and safe to defer unconditionally — it is a no-op
// after Commit.
type SenderAnnounceToken struct {
	manager     *Manager
	fileHash    string
	fileName    string
	fileSize    uint64
	contentType string
	committed   bool
}

// CommitRef turns the reservation into a real sender mapping. fileID is the
// reference of the DM that was successfully sent; recipient is the peer
// the DM was addressed to.
func (t *SenderAnnounceToken) CommitRef(fileID domain.MessageRef, recipient domain.PeerIdentity) error {
	return t.commit(fileID, recipient, senderAnnounced)
}

// CommitAwaitingRef turns the reservation into the mapping of an announce
// held for the recipient's post-quantum key: it keeps the blob and is
// persisted like any mapping, but is served only after
// Manager.ActivateAwaitingSendRef, once the announce has left.
func (t *SenderAnnounceToken) CommitAwaitingRef(fileID domain.MessageRef, recipient domain.PeerIdentity) error {
	return t.commit(fileID, recipient, senderAwaitingSend)
}

func (t *SenderAnnounceToken) commit(fileID domain.MessageRef, recipient domain.PeerIdentity, state senderState) error {
	if err := t.manager.validateRef(fileID, true); err != nil {
		return err
	}
	if fileID.Recipient != recipient.String() {
		return fmt.Errorf("sender announce recipient differs from message reference")
	}
	if t.committed {
		return fmt.Errorf("sender announce token already committed")
	}
	if recipient.IsZero() {
		return fmt.Errorf("sender announce token: zero recipient identity")
	}

	t.manager.mu.Lock()
	defer t.manager.mu.Unlock()

	if _, exists := t.manager.senderMaps[fileID]; exists {
		return fmt.Errorf("file mapping already exists for %s", fileID.ID)
	}

	if err := t.manager.store.Acquire(t.fileHash); err != nil {
		return fmt.Errorf("transmit file not available for hash %s: %w", t.fileHash, err)
	}

	t.manager.senderMaps[fileID] = &senderFileMapping{
		Ref:         fileID,
		FileID:      domain.FileID(fileID.ID),
		FileHash:    t.fileHash,
		FileName:    t.fileName,
		FileSize:    t.fileSize,
		ContentType: t.contentType,
		Recipient:   recipient,
		State:       state,
		CreatedAt:   time.Now(),
	}

	// Mark committed and release the pending slot before attempting persist.
	// The in-memory mapping and Acquire'd ref must survive even if the disk
	// write fails — the caller (PrepareAndSend) may have already sent the
	// DM to the recipient, who now holds a file card. Rolling back the
	// mapping here would leave the recipient with an unserviceable announce
	// and trigger defer Rollback (committed=false) which would also remove
	// the transmit blob. Keeping the mapping in memory lets the transfer
	// work for the current session; reconciliation on restart handles the
	// rest.
	t.committed = true

	// Release the pending slot — the committed ref in senderMaps now
	// occupies the quota instead.
	if t.manager.pendingSenderSlots > 0 {
		t.manager.pendingSenderSlots--
	}

	// Release the FileStore pending reservation — Acquire has already
	// incremented the committed ref count, so RemoveUnreferenced will
	// respect that ref. Without this, pending[hash] leaks forever and
	// blocks transmit-file cleanup after the transfer completes.
	t.manager.store.ReleasePending(t.fileHash)

	if err := t.manager.saveMappingsLockedErr(); err != nil {
		log.Error().Err(err).
			Str("file_id", logID(fileID.ID)).
			Str("file_hash", t.fileHash).
			Str("state", string(state)).
			Msg("file_transfer: sender mapping committed in memory but persist failed — transfer may not survive restart")
		return fmt.Errorf("%w: %w", ErrSenderMappingPersist, err)
	}

	log.Info().
		Str("file_id", logID(fileID.ID)).
		Str("recipient", recipient.String()).
		Str("file_name", t.fileName).
		Uint64("file_size", t.fileSize).
		Str("state", string(state)).
		Msg("file_transfer: registered sender mapping")

	return nil
}

// ActivateAwaitingSendRef moves the mapping of a held announce that has
// just left into announced, from where the recipient may download it. It
// does not count against the active quota at admission: the announce was
// admitted when it was composed, and refusing it now would leave a file
// card nobody can serve.
func (m *Manager) ActivateAwaitingSendRef(ref domain.MessageRef) error {
	if err := m.validateRef(ref, true); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mapping, exists := m.senderMaps[ref]
	if !exists || mapping.State != senderAwaitingSend {
		return fmt.Errorf("%w: %s", ErrAwaitingSendMissing, logID(ref.ID))
	}
	mapping.State = senderAnnounced
	if err := m.saveMappingsLockedErr(); err != nil {
		return fmt.Errorf("%w: %w", ErrSenderMappingPersist, err)
	}
	log.Info().Str("file_id", logID(ref.ID)).Str("recipient", mapping.Recipient.String()).
		Msg("file_transfer: held announce left, mapping announced")
	return nil
}

// RestoredAwaitingSendRefs lists the held announces read back from disk at
// startup, for the caller that owns their messages to reconcile each with
// its message: activate the one whose announce left, drop the one whose
// message is gone.
func (m *Manager) RestoredAwaitingSendRefs() []domain.MessageRef {
	m.mu.Lock()
	defer m.mu.Unlock()
	var refs []domain.MessageRef
	for ref, sm := range m.senderMaps {
		if sm.restored && sm.State == senderAwaitingSend {
			refs = append(refs, ref)
		}
	}
	return refs
}

// AwaitingSendReady reports whether the announce held under ref may leave:
// its mapping still waits and its blob is still on disk. A mapping lost or
// tombstoned meanwhile — the blob vanished before a restart — is not.
func (m *Manager) AwaitingSendReady(ref domain.MessageRef) bool {
	if m.validateRef(ref, true) != nil || m.store == nil {
		return false
	}
	m.mu.Lock()
	mapping, exists := m.senderMaps[ref]
	waiting := exists && mapping.State == senderAwaitingSend
	hash := ""
	if waiting {
		hash = mapping.FileHash
	}
	m.mu.Unlock()
	return waiting && m.store.HasFile(hash)
}

// Rollback releases the reserved sender slot and transmit-file pending
// reservation, then removes the orphaned transmit blob if no other mapping
// or reservation references it. Safe to call multiple times; no-op after
// Commit.
func (t *SenderAnnounceToken) Rollback() {
	if t.committed {
		return
	}

	t.manager.mu.Lock()
	if t.manager.pendingSenderSlots > 0 {
		t.manager.pendingSenderSlots--
	}
	t.manager.mu.Unlock()

	// Release pending BEFORE RemoveUnreferenced — otherwise the pending
	// counter blocks deletion.
	t.manager.store.ReleasePending(t.fileHash)
	t.manager.store.RemoveUnreferenced(t.fileHash)

	t.committed = true // prevent double-rollback
}

// awaitingSendCountLocked returns the number of announces held for their
// recipients' keys. Caller must hold m.mu.
func (m *Manager) awaitingSendCountLocked() int {
	n := 0
	for _, sm := range m.senderMaps {
		if sm.State == senderAwaitingSend {
			n++
		}
	}
	return n
}

// activeSenderCountLocked returns the number of sender mappings that
// occupy a live quota slot: announced and serving. Terminal states
// (completed, tombstone) are kept for dedup/history until tombstoneTTL
// but must not block new file announces.
//
// Caller must hold m.mu.
func (m *Manager) activeSenderCountLocked() int {
	n := 0
	for _, sm := range m.senderMaps {
		if sm.State == senderAnnounced || sm.State == senderServing {
			n++
		}
	}
	return n
}

// PrepareFileAnnounce atomically validates that a file announce can proceed
// and reserves all necessary resources (sender quota slot + transmit-file
// StoreFileForTransmit copies the source file into the transmit directory
// with content-addressed naming, without incrementing the ref count.
// The ref is acquired later by PrepareFileAnnounce → Commit → Acquire.
// Between EnsureStored and Acquire, the pending counter protects the blob
// from premature deletion.
func (m *Manager) StoreFileForTransmit(sourcePath string) (string, error) {
	if m.startupErr != nil {
		return "", m.startupErr
	}
	if m.store == nil {
		return "", fmt.Errorf("transmit store unavailable: sender operations require a configured file store")
	}
	return m.store.EnsureStored(sourcePath)
}

// TransmitFileSize returns the byte size of the stored transmit blob for the
// given hash. The size comes from the persisted copy in the transmit directory,
// not from the original source file — so it always matches the hash.
func (m *Manager) TransmitFileSize(fileHash string) (uint64, error) {
	if m.store == nil {
		return 0, fmt.Errorf("transmit store unavailable: sender operations require a configured file store")
	}
	return m.store.FileSize(fileHash)
}

// RemoveUnreferencedTransmitFile deletes the transmit blob for the given hash
// only if no active sender mapping or pending announce references it. This is
// the cleanup entry point for callers that placed a blob via StoreFileForTransmit
// (EnsureStored) but never reached PrepareFileAnnounce, so no token exists to
// Rollback.
func (m *Manager) RemoveUnreferencedTransmitFile(fileHash string) {
	if m.startupErr != nil {
		return
	}
	if m.store == nil {
		return
	}
	m.store.RemoveUnreferenced(fileHash)
}

// pending reservation). Returns a token that the caller uses to either
// Commit (after DM sent successfully) or Rollback (on any failure).
//
// This encapsulates the entire transmit-file and sender-mapping lifecycle
// so that dm_router only deals with sending the DM.
func (m *Manager) PrepareFileAnnounce(
	fileHash, fileName, contentType string,
	fileSize uint64,
) (*SenderAnnounceToken, error) {
	if m.startupErr != nil {
		return nil, m.startupErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.store == nil {
		return nil, fmt.Errorf("transmit store unavailable: sender operations require a configured file store")
	}

	if m.activeSenderCountLocked()+m.pendingSenderSlots >= maxFileMappings {
		return nil, fmt.Errorf("file mapping limit reached (%d)", maxFileMappings)
	}
	// Whether this announce will be held is decided only when it is sent,
	// so its reservation counts against both bounds: a commit into either
	// state then never exceeds its own.
	if m.awaitingSendCountLocked()+m.pendingSenderSlots >= maxAwaitingSendMappings {
		return nil, fmt.Errorf("%w (%d)", ErrAwaitingSendLimitReached, maxAwaitingSendMappings)
	}

	// Atomically verify the transmit blob exists and place the pending
	// reservation. This eliminates the TOCTOU window where a concurrent
	// Rollback could delete the file between HasFile and ReservePending.
	if !m.store.ReservePendingIfExists(fileHash) {
		return nil, fmt.Errorf("transmit file not found for hash %s", fileHash)
	}

	m.pendingSenderSlots++

	return &SenderAnnounceToken{
		manager:     m,
		fileHash:    fileHash,
		fileName:    fileName,
		fileSize:    fileSize,
		contentType: contentType,
	}, nil
}

// chunkServePrep holds the validated, immutable parameters captured under
// lock for a single chunk_request → chunk_response cycle. Separating the
// locked validation from the unlocked I/O keeps the critical section small
// and ensures every guard runs under the same defer Unlock.
type chunkServePrep struct {
	mapping   *senderFileMapping
	started   time.Time
	fileHash  string
	fileSize  uint64
	chunkSize uint32
	offset    uint64
	prevState senderState
	recipient domain.PeerIdentity
	// epoch is the sender's ServingEpoch captured at validation time. It is
	// written verbatim into the outgoing chunk_response so the receiver can
	// stash it and later echo it in file_downloaded for replay defense.
	epoch uint64
}

var errPersistServing = errors.New("persist serving transition")

// validateChunkRequest performs all pre-I/O validation for a chunk_request.
// Must be called with m.mu held; the caller is responsible for unlocking
// (via defer m.mu.Unlock()). On success it transitions the mapping to
// senderServing and returns the chunkServePrep. On failure it returns a
// non-nil error — the caller must not proceed with I/O.
func (m *Manager) validateChunkRequest(
	senderIdentity domain.PeerIdentity,
	req domain.ChunkRequestPayload,
) (chunkServePrep, error) {
	mapping, ok := m.senderMaps[m.senderRef(req.FileID, senderIdentity)]
	if !ok || senderIdentity != mapping.Recipient {
		m.unknownMappingOrSender.Add(1)
		return chunkServePrep{}, fmt.Errorf("unknown file or sender")
	}
	if m.store == nil {
		return chunkServePrep{}, fmt.Errorf("transmit store unavailable")
	}

	// The announce of a held mapping has not left: nobody was told the file
	// exists, so a request for it is not one this node answers.
	if mapping.State == senderAwaitingSend {
		return chunkServePrep{}, fmt.Errorf("file announce has not been sent yet")
	}

	if req.Offset >= mapping.FileSize {
		return chunkServePrep{}, fmt.Errorf("offset %d out of range (file size %d)", req.Offset, mapping.FileSize)
	}

	before := *mapping
	// Gate revivals of terminal mappings on the file mapping quota.
	// Terminal states (completed, tombstone) are kept on disk for
	// tombstoneTTL (30 days) and excluded from activeSenderCountLocked,
	// so without this gate an authorised peer could batch-revive an
	// unbounded number of old transfers and exceed maxFileMappings
	// simultaneously. The check runs before tombstone resurrection so a
	// rejected request does not Acquire a transmit-blob ref it never
	// gets to use. Continuation (serving → serving) and first-time
	// download (announced → serving) skip the gate: the active count
	// does not increase on those transitions.
	if mapping.State == senderCompleted || mapping.State == senderTombstone {
		if active := m.activeSenderCountLocked(); active+m.pendingSenderSlots >= maxFileMappings {
			return chunkServePrep{}, fmt.Errorf("file mapping quota reached (%d), refusing re-download", maxFileMappings)
		}
	}

	// The filesystem is the source of truth for serveability, not the
	// state field. A tombstoned mapping whose blob reappeared on disk
	// (re-send of same content, manual restore, etc.) is resurrected
	// to completed so the file can be served without waiting for restart.
	// Acquire is atomic (lock + stat + ref increment) — no TOCTOU window.
	if mapping.State == senderTombstone {
		if err := m.store.Acquire(mapping.FileHash); err != nil {
			return chunkServePrep{}, fmt.Errorf("tombstone: blob not available: %w", err)
		}
		log.Info().
			Str("file_id", logID(string(req.FileID))).
			Str("file_hash", mapping.FileHash).
			Msg("file_transfer: tombstone sender has blob on disk, resurrecting to completed")
		mapping.State = senderCompleted
		// Reset CompletedAt so the 30-day tombstoneTTL in
		// tickSenderMappings restarts from the resurrection moment.
		// Without this, an old tombstone resurrected at runtime would
		// be purged on the next tick.
		mapping.CompletedAt = time.Now()
	}

	// senderCompleted is re-servable: the transmit blob is kept on disk
	// so the same file can be re-downloaded (new device, retry, etc.).
	// The mapping transitions back to senderServing for the duration of
	// the re-download and will return to senderCompleted on the next
	// file_downloaded.

	// --- Validation passed — transition to serving. ---

	prevState := mapping.State
	// Persist the pre-serve state on the mapping so tickSenderMappings can
	// restore it on stall reclaim. Only record it on genuine transitions
	// into serving — if the mapping was already senderServing this is a
	// continuation of the same re-download and PreServeState must not be
	// overwritten (otherwise the first in-flight chunk's senderCompleted
	// origin would be lost on the second chunk's self-transition).
	//
	// ServingEpoch is bumped on the same condition: a genuine transition
	// into serving starts a new serving run and must be distinguishable
	// from prior runs of the same FileID. Continuations (chunk N+1 of the
	// same run) keep the existing epoch so the receiver's echoed value
	// stays consistent across chunks.
	if prevState != senderServing {
		mapping.PreServeState = prevState
		mapping.ServingEpoch++
	}
	mapping.State = senderServing
	mapping.LastServedAt = time.Now()

	// Publish the new epoch durably before any response can escape. On
	// continuation the epoch is already committed and progress is recorded
	// after the send. Resurrection and first serve share one disk write.
	if prevState != senderServing {
		if err := m.saveMappingsLockedErr(); err != nil {
			*mapping = before
			if before.State == senderTombstone {
				m.store.DropRef(mapping.FileHash)
			}
			return chunkServePrep{}, fmt.Errorf("%w: %w", errPersistServing, err)
		}
	}

	// Clamp chunk size to the remaining bytes.
	chunkSize := req.Size
	if chunkSize == 0 || chunkSize > domain.DefaultChunkSize {
		chunkSize = domain.DefaultChunkSize
	}
	remaining := mapping.FileSize - req.Offset
	if uint64(chunkSize) > remaining {
		chunkSize = uint32(remaining)
	}

	return chunkServePrep{
		mapping:   mapping,
		started:   mapping.LastServedAt,
		fileHash:  mapping.FileHash,
		fileSize:  mapping.FileSize,
		chunkSize: chunkSize,
		offset:    req.Offset,
		prevState: prevState,
		recipient: senderIdentity,
		epoch:     mapping.ServingEpoch,
	}, nil
}

// HandleChunkRequest processes a chunk_request from the receiver.
// The flow is: lock → validate → unlock → I/O → lock → update.
func (m *Manager) HandleChunkRequest(
	senderIdentity domain.PeerIdentity,
	req domain.ChunkRequestPayload,
) CommandResult {
	// Phase 1: validate under lock.
	m.mu.Lock()
	prep, err := m.validateChunkRequest(senderIdentity, req)
	m.mu.Unlock()

	if err != nil {
		log.Debug().Err(err).
			Str("file_id", logID(string(req.FileID))).
			Str("sender", senderIdentity.String()).
			Msg("file_transfer: chunk_request rejected")
		if errors.Is(err, errPersistServing) {
			return CommandFailed
		}
		return CommandRejected
	}

	// rollbackState restores the mapping to its pre-serving state so the
	// serving slot is freed when a transient I/O or send error occurs.
	rollbackState := func() {
		m.mu.Lock()
		if sm, ok := m.senderMaps[m.senderRef(req.FileID, senderIdentity)]; ok && sm == prep.mapping && sm.State == senderServing && sm.LastServedAt.Equal(prep.started) {
			sm.State = prep.prevState
			// Only clear PreServeState if we are actually transitioning out
			// of serving. For an in-flight continuation (prep.prevState ==
			// senderServing, i.e. chunk N+1 of the same re-download failed)
			// the serving run is still live and its original pre-serve
			// origin (e.g. senderCompleted) must be preserved so a later
			// stall reclaim still restores the correct state.
			if prep.prevState != senderServing {
				sm.PreServeState = ""
			}
			m.saveMappingsLocked()
		}
		m.mu.Unlock()
	}

	// Phase 2: I/O without lock.
	data, err := m.store.ReadChunk(prep.fileHash, prep.offset, prep.chunkSize)
	if err != nil {
		log.Error().Err(err).Str("file_id", logID(string(req.FileID))).Msg("file_transfer: read chunk failed")
		rollbackState()
		return CommandAccepted
	}

	log.Info().
		Str("file_id", logID(string(req.FileID))).
		Str("receiver", senderIdentity.String()).
		Uint64("offset", prep.offset).
		Int("chunk_bytes", len(data)).
		Msg("file_transfer: serving chunk_response")

	respData, err := json.Marshal(domain.ChunkResponsePayload{
		FileID: req.FileID,
		Offset: prep.offset,
		Data:   base64.RawURLEncoding.EncodeToString(data),
		Epoch:  prep.epoch,
	})
	if err != nil {
		log.Error().Err(err).Msg("file_transfer: marshal chunk response failed")
		rollbackState()
		return CommandAccepted
	}

	if err := m.sendCommand(senderIdentity, domain.FileCommandPayload{
		Command: domain.FileActionChunkResp,
		Data:    respData,
	}); err != nil {
		// A late file_downloaded may still arrive for this serving epoch.
		// Do not release the slot or count bytes whose send is uncertain.
		if errors.Is(err, ErrSendUnconfirmed) {
			return CommandAccepted
		}
		log.Warn().Err(err).
			Str("file_id", logID(string(req.FileID))).
			Str("receiver", senderIdentity.String()).
			Msg("file_transfer: send chunk_response failed")
		rollbackState()
		return CommandAccepted
	}

	// Phase 3: update served bytes under lock.
	m.mu.Lock()
	if sm, ok := m.senderMaps[m.senderRef(req.FileID, senderIdentity)]; ok && sm == prep.mapping && sm.ServingEpoch == prep.epoch {
		sm.BytesServed += uint64(len(data))
		endOffset := prep.offset + uint64(len(data))
		if endOffset > sm.ProgressBytes {
			sm.ProgressBytes = endOffset
		}
		sm.LastServedAt = time.Now()
		m.saveMappingsLocked()
	}
	m.mu.Unlock()
	return CommandAccepted
}

// frameBelongsToServingRun reports whether a completion-edge frame
// (file_downloaded or file_downloaded_ack) names the serving run the local
// mapping is in. The epoch travels from the sender in chunk_response and
// comes back verbatim in file_downloaded and then in its ack, so the frame
// of the current run carries exactly that run's epoch. Zero gets no special
// meaning on either side: a frame without an epoch belongs to no recorded
// run, and a mapping without one (persisted before the epoch existed) is
// matched only by a frame that has none either.
func frameBelongsToServingRun(frameEpoch, runEpoch uint64) bool {
	return frameEpoch == runEpoch
}

// HandleFileDownloaded processes a file_downloaded from the receiver.
// Marks the mapping as completed and sends file_downloaded_ack.
//
// Epoch gating: a re-download reuses the same FileID as the prior completed
// run, so a delayed file_downloaded from that prior run (retry, buffered
// frame, etc.) would otherwise be indistinguishable from a legitimate
// completion of the current run and could prematurely flip the active
// serving back to senderCompleted, ack, and free the slot. To defend
// against this replay, every chunk_response carries the sender's
// ServingEpoch (bumped on every genuine transition into senderServing) and
// the receiver echoes that epoch in file_downloaded. Here we require the
// echoed epoch to match the sender's current ServingEpoch before acting.
// A frame without an epoch (0 on the wire) gets no exemption: every
// receiver stamps the epoch its chunk_responses carried, so a missing one
// does not name the current run and is dropped like any other mismatch.
func (m *Manager) HandleFileDownloaded(
	senderIdentity domain.PeerIdentity,
	downloaded domain.FileDownloadedPayload,
) CommandResult {
	m.mu.Lock()
	mapping, ok := m.senderMaps[m.senderRef(downloaded.FileID, senderIdentity)]
	if !ok || senderIdentity != mapping.Recipient {
		m.unknownMappingOrSender.Add(1)
		m.mu.Unlock()
		return CommandRejected
	}

	// State guard: file_downloaded is the completion edge of a serving run.
	// Accept only from senderServing (normal completion) or senderCompleted
	// (idempotent re-ack when the receiver retries because it missed the ack).
	// Reject from senderAnnounced (no chunk was served yet — a premature
	// file_downloaded would hide a still-unsent transfer) and senderTombstone
	// (blob gone, cannot confirm anything meaningful).
	if mapping.State != senderServing && mapping.State != senderCompleted {
		currentState := mapping.State
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(downloaded.FileID))).
			Str("recipient", senderIdentity.String()).
			Str("state", string(currentState)).
			Msg("file_transfer: file_downloaded rejected — sender not in serving or completed state")
		return CommandRejected
	}

	// Epoch gating: reject frames of any run other than the current one.
	// Strictly-lesser epochs are the stale replay this defense targets,
	// strictly-greater ones indicate state corruption or a spoofed future
	// epoch, and a missing epoch names no run at all.
	if !frameBelongsToServingRun(downloaded.Epoch, mapping.ServingEpoch) {
		m.wrongEpoch.Add(1)
		currentEpoch := mapping.ServingEpoch
		currentState := mapping.State
		m.mu.Unlock()
		log.Warn().
			Str("file_id", logID(string(downloaded.FileID))).
			Str("recipient", senderIdentity.String()).
			Uint64("received_epoch", downloaded.Epoch).
			Uint64("current_epoch", currentEpoch).
			Str("current_state", string(currentState)).
			Msg("file_transfer: file_downloaded epoch mismatch — not the current serving run, dropping")
		return CommandRejected
	}

	// Idempotent: re-send ack without side effects on duplicate.
	wasAlreadyCompleted := mapping.State == senderCompleted
	if !wasAlreadyCompleted {
		before := *mapping
		mapping.State = senderCompleted
		// Clear the pre-serve origin: the current serving run reached a
		// clean completion, so any later stall reclaim (which anyway
		// cannot fire from senderCompleted) has nothing to restore.
		mapping.PreServeState = ""
		mapping.CompletedAt = time.Now()
		if err := m.saveMappingsLockedErr(); err != nil {
			*mapping = before
			m.mu.Unlock()
			log.Error().Err(err).Msg("file_transfer: persist file_downloaded failed")
			return CommandFailed
		}

		// The transmit blob is NOT released here. The blob must remain on
		// disk as long as the DM message referencing this file exists —
		// another device or a re-download from the same receiver may request
		// the file again. The ref is released only when the identity is
		// removed (CleanupPeerTransfers) or the mapping expires after
		// tombstoneTTL (tickSenderMappings).
	}
	m.mu.Unlock()

	// Send file_downloaded_ack — echoes the same epoch back so the
	// receiver can also ignore stale acks from prior runs. The direct
	// type conversion relies on FileDownloadedAckPayload being layout-
	// compatible with FileDownloadedPayload (both carry FileID + Epoch).
	ackData, err := json.Marshal(domain.FileDownloadedAckPayload(downloaded))
	if err != nil {
		log.Error().Err(err).Msg("file_transfer: marshal file_downloaded_ack failed")
		return CommandAccepted
	}

	payload := domain.FileCommandPayload{
		Command: domain.FileActionDownloadedAck,
		Data:    ackData,
	}

	if err := m.sendCommand(senderIdentity, payload); err != nil && !errors.Is(err, ErrSendUnconfirmed) {
		log.Debug().Err(err).Str("file_id", logID(string(downloaded.FileID))).Msg("file_transfer: send file_downloaded_ack failed")
	}

	if !wasAlreadyCompleted {
		log.Info().
			Str("file_id", logID(string(downloaded.FileID))).
			Str("recipient", senderIdentity.String()).
			Msg("file_transfer: transfer completed (sender)")
	}
	return CommandAccepted
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// lockPartial takes the stripe that guards this file id's .part and returns
// its release. Everything that creates, writes, renames or removes that file
// holds it — see partialStripes.
//
// Callers MUST NOT hold m.mu or downloadNamespaceMu: the order is stripe →
// downloadNamespaceMu → m.mu.
func (m *Manager) lockPartialPath(path string) func() {
	stripe := &m.partialStripes[partialStripePathIndex(filepath.Clean(path))]
	stripe.Lock()
	return stripe.Unlock
}

// partialStripeIndex spreads file ids over the stripes. FNV-1a over the id,
// which is a UUID string: cheap and even enough for a lock table.
func partialStripePathIndex(key string) int {
	hash := uint32(2166136261)
	for i := range len(key) {
		hash ^= uint32(key[i])
		hash *= 16777619
	}
	return int(hash % 64)
}

// removeOwnedFileInDownloadDir removes a file only if it is still the same
// inode as the caller's captured identity. This is the file-identity-aware
// counterpart to safeRemoveInDownloadDir and is required whenever the same
// on-disk path may be rewritten by a concurrent attempt (e.g. cancel+restart
// of a receiver transfer resolves to the same completedPath for matching
// FileName+FileHash).
//
// If path currently points at a file with a different inode — because
// another goroutine's atomic os.Rename replaced ours — this helper logs and
// skips the unlink rather than deleting the replacement. If the file is
// already gone, it is a no-op. expected must be the os.FileInfo captured
// from the fd the caller verified and renamed; os.Rename preserves inode on
// POSIX so this identity matches whatever the caller's rename produced.
//
// Held under downloadNamespaceMu for the whole check-and-unlink: the identity
// test and the os.Remove are two syscalls, and a newer attempt renaming its own
// file onto the path between them would be deleted by an identity check that
// had already passed. Callers MUST NOT hold m.mu (lock order is
// downloadNamespaceMu → m.mu) and MUST NOT hold downloadNamespaceMu either.
func (m *Manager) removeOwnedFileInDownloadDir(path string, expected os.FileInfo, context string) bool {
	m.downloadNamespaceMu.Lock()
	defer m.downloadNamespaceMu.Unlock()
	return m.removeOwnedFileHeld(path, expected, context)
}

// removeOwnedFileHeld is removeOwnedFileInDownloadDir for a caller that already
// holds downloadNamespaceMu.
func (m *Manager) removeOwnedFileHeld(path string, expected os.FileInfo, context string) bool {
	if path == "" || expected == nil {
		return true
	}
	if err := ensureWithinDir(m.downloadDir, path); err != nil {
		log.Warn().Err(err).Str("path", path).
			Msgf("file_transfer: %s skipped — path escapes download dir", context)
		return true
	}
	current, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return true
		}
		log.Warn().Err(err).Str("path", path).
			Msgf("file_transfer: %s stat failed", context)
		return false
	}
	// Symlink at this location means somebody put something there that is
	// not a regular file we own. Never follow, never delete.
	if current.Mode()&os.ModeSymlink != 0 {
		log.Warn().Str("path", path).
			Msgf("file_transfer: %s skipped — path is a symlink", context)
		return true
	}
	if !os.SameFile(expected, current) {
		// Another attempt's atomic rename replaced our inode. Skip — the
		// file at this path is not ours to delete.
		log.Info().Str("path", path).
			Msgf("file_transfer: %s skipped — file identity changed (another attempt owns this path)", context)
		return true
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		log.Warn().Err(err).Str("path", path).
			Msgf("file_transfer: %s failed", context)
		return false
	}
	// The unlink reaches the disk when the directory entry does, and the caller
	// drops the last thing that knew about this file when it hears "removed".
	if err := syncDirectory(filepath.Dir(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Warn().Err(err).Str("path", path).
			Msgf("file_transfer: %s did not reach the disk", context)
		return false
	}
	return true
}

// activeServingCountLocked returns the number of sender mappings in the
// serving state. Must be called with m.mu held.
func (m *Manager) activeServingCountLocked() int {
	count := 0
	for _, sm := range m.senderMaps {
		if sm.State == senderServing {
			count++
		}
	}
	return count
}

// ---------------------------------------------------------------------------
// Background loops
// ---------------------------------------------------------------------------

// retryLoop performs all periodic maintenance on file transfer mappings.
// Every tick it runs a single pass over sender mappings (stall reclaim,
// tombstone cleanup) and a single pass over receiver mappings (chunk stall
// detection, ack retries, auto-resume, completed cleanup).
func (m *Manager) retryLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.tickSenderMappings()
			m.tickReceiverMappings()
			m.tickPendingCleanups()
		case <-m.stopCh:
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Unified sender tick — single pass over senderMaps
// ---------------------------------------------------------------------------

// tickSenderMappings performs all periodic maintenance on sender mappings in a
// single pass: reclaims stalled serving slots and removes expired tombstones.
// Combining these into one scan eliminates the class of bugs where a new
// state-dependent rule is added in one scan but forgotten in the other.
func (m *Manager) tickSenderMappings() {
	now := time.Now()

	m.mu.Lock()
	defer m.mu.Unlock()

	changed := false

	for id, sm := range m.senderMaps {
		switch sm.State {
		case senderServing:
			// Reclaim abandoned slots: if no chunk was served within the
			// stall timeout, the receiver likely disappeared. Restore the
			// state the mapping was in before the current serving run
			// started so a re-download that originated from senderCompleted
			// returns to senderCompleted (not senderAnnounced) — preserving
			// live sender quota accounting, active snapshot semantics, and
			// the fact that the original transfer had already completed.
			//
			// PreServeState is cleared on reclaim: the next chunk_request
			// will re-capture the correct origin state under lock. An empty
			// PreServeState (e.g. from older persisted JSON before this
			// field existed) falls back to senderAnnounced, matching the
			// prior behaviour for non-re-download cases.
			if now.Sub(sm.LastServedAt) >= senderServingStallTimeout {
				reclaimedState := sm.PreServeState
				if reclaimedState == "" {
					reclaimedState = senderAnnounced
				}
				sm.State = reclaimedState
				sm.PreServeState = ""
				changed = true
				log.Info().
					Str("file_id", logID(string(sm.FileID))).
					Str("recipient", sm.Recipient.String()).
					Str("restored_state", string(reclaimedState)).
					Dur("stalled_for", now.Sub(sm.LastServedAt)).
					Msg("file_transfer: reclaimed stalled serving slot")
			}

		case senderTombstone, senderCompleted:
			if now.Sub(sm.CompletedAt) > tombstoneTTL {
				// Only senderCompleted owns a transmit file ref. Tombstones
				// are ref-less by construction: RemoveSenderMapping skips
				// Release for tombstones, and load-time tombstones created
				// for missing blobs are not added to activeHashes. Releasing
				// a tombstone here would decrement the ref count of another
				// live mapping that reintroduced the same hash via a new send.
				if m.store != nil && sm.State == senderCompleted {
					// In-memory only under the mutex; the erasure itself
					// is the intent's, on the next pass of this same tick.
					m.store.DropRef(sm.FileHash)
					m.noteCleanupLocked(pendingCleanup{
						Ref: id, TransmitHashes: []string{sm.FileHash}, NotedAt: now,
					})
					m.cleanupsDirty = true
				}
				delete(m.senderMaps, id)
				changed = true
			}
		}
	}

	if changed {
		m.saveMappingsLocked()
	}
}

// ---------------------------------------------------------------------------
// Command dispatch (called by FileRouter for local delivery)
// ---------------------------------------------------------------------------

// CommandRefusals returns cumulative admission failures across both transports
// for this manager. An unknown file and a file owned by a different peer are
// indistinguishable: only the exact message reference is looked up.
func (m *Manager) CommandRefusals() (unknownMappingOrSender, wrongEpoch uint64) {
	return m.unknownMappingOrSender.Load(), m.wrongEpoch.Load()
}

// CommandResult reports the primary local effect, independently of any
// follow-up send. The file manager owns retries of those later actions.
type CommandResult uint8

const (
	CommandRejected CommandResult = iota // invalid input, owner, state, epoch or offset
	CommandAccepted                      // authoritative transition committed, or idempotent re-ack
	CommandFailed                        // storage failed before the transition could commit
)

func (m *Manager) observeDownload(peer domain.PeerIdentity, id domain.FileID, observe func(time.Duration), apply func() CommandResult) CommandResult {
	m.mu.Lock()
	var elapsed time.Duration
	if rm := m.receiverMaps[m.receiverRef(id, peer)]; rm != nil && !rm.downloadStarted.IsZero() {
		elapsed = time.Since(rm.downloadStarted)
	}
	m.mu.Unlock()
	result := apply()
	if result == CommandAccepted && elapsed > 0 {
		observe(elapsed)
	}
	return result
}

// HandleLocalFileCommand dispatches a decrypted file command payload to the
// appropriate handler based on the command type.
func (m *Manager) HandleLocalFileCommand(senderIdentity domain.PeerIdentity, payload *domain.FileCommandPayload) CommandResult {
	return m.HandleObservedFileCommand(senderIdentity, payload, nil)
}

// HandleObservedFileCommand reports the time from local download start to
// arrival of the first accepted chunk or final ACK. The callback runs after
// commit, outside the manager lock. A process restart discards the clock.
func (m *Manager) HandleObservedFileCommand(
	senderIdentity domain.PeerIdentity,
	payload *domain.FileCommandPayload,
	observe func(time.Duration),
) CommandResult {
	if payload == nil {
		return CommandRejected
	}
	if senderIdentity.IsZero() {
		m.unknownMappingOrSender.Add(1)
		return CommandRejected
	}
	switch payload.Command {
	case domain.FileActionChunkReq:
		var req domain.ChunkRequestPayload
		if err := json.Unmarshal(payload.Data, &req); err != nil {
			log.Debug().Err(err).Msg("file_transfer: unmarshal chunk_request failed")
			return CommandRejected
		}
		return m.HandleChunkRequest(senderIdentity, req)

	case domain.FileActionChunkResp:
		var resp domain.ChunkResponsePayload
		if err := json.Unmarshal(payload.Data, &resp); err != nil {
			log.Debug().Err(err).Msg("file_transfer: unmarshal chunk_response failed")
			return CommandRejected
		}
		if resp.Offset == 0 && observe != nil {
			return m.observeDownload(senderIdentity, resp.FileID, observe, func() CommandResult { return m.HandleChunkResponse(senderIdentity, resp) })
		}
		return m.HandleChunkResponse(senderIdentity, resp)

	case domain.FileActionDownloaded:
		var dl domain.FileDownloadedPayload
		if err := json.Unmarshal(payload.Data, &dl); err != nil {
			log.Debug().Err(err).Msg("file_transfer: unmarshal file_downloaded failed")
			return CommandRejected
		}
		return m.HandleFileDownloaded(senderIdentity, dl)

	case domain.FileActionDownloadedAck:
		var ack domain.FileDownloadedAckPayload
		if err := json.Unmarshal(payload.Data, &ack); err != nil {
			log.Debug().Err(err).Msg("file_transfer: unmarshal file_downloaded_ack failed")
			return CommandRejected
		}
		if observe != nil {
			return m.observeDownload(senderIdentity, ack.FileID, observe, func() CommandResult { return m.HandleFileDownloadedAck(senderIdentity, ack) })
		}
		return m.HandleFileDownloadedAck(senderIdentity, ack)

	default:
		log.Debug().Str("command", string(payload.Command)).Msg("file_transfer: unknown command")
	}
	return CommandRejected
}

// ---------------------------------------------------------------------------
// Query methods (for RPC observability)
// ---------------------------------------------------------------------------

// SenderMappingCount returns the number of active sender file mappings.
func (m *Manager) SenderMappingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.senderMaps)
}

// ReceiverMappingCount returns the number of active receiver file mappings.
func (m *Manager) ReceiverMappingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.receiverMaps)
}

// ActiveServingCount returns the number of files currently being served.
func (m *Manager) ActiveServingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeServingCountLocked()
}

// ActiveDownloadCount returns the number of files currently being downloaded.
func (m *Manager) ActiveDownloadCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeDownloadCountLocked()
}

// RemoveSenderMapping removes a single sender mapping by fileID, releasing
// the transmit file ref if the mapping is not in a terminal state. Returns
// true if the mapping existed and was removed.
//
// Use this for targeted cleanup when a specific committed mapping must be
// revoked (e.g. stale goroutine detected post-Commit). Prefer this over
// CleanupPeerTransfers when only one mapping is orphaned — the broad
// peer-level cleanup would destroy legitimate transfers for the same peer.
func (m *Manager) RemoveSenderMappingRef(fileID domain.MessageRef) bool {
	m.mu.Lock()

	mapping, exists := m.senderMaps[fileID]
	if !exists {
		m.mu.Unlock()
		return false
	}

	// All states except tombstone hold a ref to the transmit blob.
	// Tombstone mappings either lost their blob (crash recovery) or were
	// explicitly released, so no ref to drop.
	var releaseHash string
	if mapping.State != senderTombstone {
		releaseHash = mapping.FileHash
	}

	delete(m.senderMaps, fileID)
	intent := pendingCleanup{Ref: fileID, NotedAt: time.Now()}
	if releaseHash != "" {
		intent.TransmitHashes = []string{releaseHash}
	}
	if releaseHash != "" && m.store != nil {
		m.store.DropRef(releaseHash)
	}
	if releaseHash != "" {
		m.noteCleanupLocked(intent)
	}
	// Same ordering rule as the deletion paths: nothing is erased until
	// the record of what has to be erased is on disk.
	persisted := m.saveMappingsLockedErr()
	if persisted != nil {
		m.cleanupsDirty = true
	}
	m.mu.Unlock()

	if persisted != nil {
		log.Error().Err(persisted).Str("file_id", logID(fileID.ID)).
			Msg("file_transfer: could not record the erasure of an orphaned mapping; deferring it to the maintenance tick")
		return true
	}

	if releaseHash != "" {
		if remaining, done, ran := m.attemptCleanup(intent); ran {
			m.mu.Lock()
			m.settleCleanupLocked(remaining, done)
			m.flushCleanupsLocked()
			m.mu.Unlock()
		}
	}

	log.Info().
		Str("file_id", logID(fileID.ID)).
		Msg("file_transfer: removed orphaned sender mapping")

	return true
}

// ErrNoLocalCopy is returned by DeleteLocalCopy when the transfer holds
// nothing on this node's disk to delete: no mapping at all, or one in a
// state where the file has not been written (or has already gone).
//
// A sentinel rather than a formatted error because the UI has to tell it
// from a real failure — it means "there was nothing to do", which for a
// delete is success as far as the user is concerned.
var ErrNoLocalCopy = errors.New("file_transfer: no local copy to delete")

// ErrOutgoingCopy is returned by DeleteLocalCopy for a file this node SENT.
//
// The sender's copy is not a copy the sender may throw away: it is the
// transmit blob, the only thing a re-download can be served from, and
// nothing can bring it back — this node has no way to ask the recipient for
// its own file. Worse, that blob is shared by content: two messages
// carrying the same picture reference one file, so "deleting" it for one of
// them either erases the other message's attachment or — because the store
// keeps a file something still references — erases nothing at all, and the
// picture the user just deleted comes back the next time the list is built.
//
// Deleting an outgoing image is therefore the message's own delete, which
// takes the attachment with it and drops the ref along the way.
var ErrOutgoingCopy = errors.New("file_transfer: an outgoing file's copy is the transmit blob and cannot be deleted on its own")

// DeleteLocalCopy erases THIS node's copy of a transferred file and keeps
// everything else: the mapping stays, and so does the message that carries
// it, which then shows the attachment without a preview.
//
// It is the difference between "I do not want this file on my disk" and "I
// want this message gone", and the two must not be the same button. Deleting
// the message asks the peer to delete their copy too; this asks nothing of
// anybody.
//
// Receiver side: the mapping goes back to available, so the file can be
// downloaded from the peer again — senderCompleted is re-servable and keeps
// the transmit blob (see validateChunkRequest). Resetting it is also what
// makes the erasure possible at all: pathOwnershipLocked refuses to unlink a
// file a mapping still points at, and until CompletedPath is cleared the
// mapping pointing at it is this one.
//
// Sender side: refused (ErrOutgoingCopy). What this node holds for a file it
// SENT is the transmit blob every re-download is served from, it is shared
// between messages carrying the same content, and nothing can restore it.
//
// Erasing files goes through the same durable intent as every other deletion
// in this subsystem: the record of what must be gone is persisted BEFORE the
// first unlink is attempted, and retried until the file is actually gone.
func (m *Manager) DeleteLocalCopyRef(fileID domain.MessageRef) error {
	// The .part stripe, for the same reason CancelDownload takes it: the
	// mapping is about to advertise that a new download may start, and that
	// download writes the very path this call is clearing out.
	m.mu.Lock()
	owned, ok := m.receiverMaps[fileID]
	if _, sender := m.senderMaps[fileID]; sender && ok {
		m.mu.Unlock()
		return domain.ErrAmbiguousMessage
	}
	if !ok {
		_, outgoing := m.senderMaps[fileID]
		m.mu.Unlock()
		if outgoing {
			return ErrOutgoingCopy
		}
		return ErrNoLocalCopy
	}
	partialPath, generation := owned.PartialPath, owned.Generation
	m.mu.Unlock()
	release := m.lockPartialPath(partialPath)
	defer release()
	m.mu.Lock()
	current, ok := m.receiverMaps[fileID]
	if !ok || current.Generation != generation || current.PartialPath != partialPath {
		m.mu.Unlock()
		return ErrNoLocalCopy
	}

	intent := pendingCleanup{Ref: fileID, NotedAt: time.Now()}

	if mapping, ok := m.receiverMaps[fileID]; ok {
		// Exactly the two states in which a verified file is on disk — the
		// same pair ReceiverFilePath answers for.
		if mapping.State == receiverCompleted || mapping.State == receiverWaitingAck {
			// Name AND hash go in beside the path: the path can be empty for
			// a mapping persisted before the field existed, and those two are
			// what finds the file then.
			intent.Downloads = []pendingDownload{{
				Path: m.backfillCompletedPath(mapping),
				Name: mapping.FileName,
				Hash: mapping.FileHash,
			}}
			// From waitingAck this also abandons the file_downloaded the
			// receiver still owes the sender: both that send and the ack that
			// answers it are guarded on the state, so they become no-ops. The
			// sender reclaims its stalled serving slot on its own tick and
			// keeps the blob, which is what the re-download needs.
			m.resetReceiverToAvailableLocked(mapping)
		}
	}

	if _, ok := m.senderMaps[fileID]; ok && intent.empty() {
		// Nothing was found on the receiving side, so what this file id
		// names here is our own transmit blob. See ErrOutgoingCopy.
		m.mu.Unlock()
		return ErrOutgoingCopy
	}

	if intent.empty() {
		m.mu.Unlock()
		return ErrNoLocalCopy
	}

	m.noteCleanupLocked(intent)
	if err := m.saveMappingsLockedErr(); err != nil {
		// Nothing may be erased before the record of the erasure is durable:
		// a crash here must not leave a file nobody remembers deleting.
		m.cleanupsDirty = true
		m.mu.Unlock()
		log.Error().Err(err).Str("file_id", logID(fileID.ID)).
			Msg("file_transfer: could not record the erasure of a deleted local copy; deferring it to the maintenance tick")
		return fmt.Errorf("record local-copy deletion: %w", err)
	}
	m.mu.Unlock()

	erased := false
	if remaining, done, ran := m.attemptCleanup(intent); ran {
		erased = done
		m.mu.Lock()
		m.settleCleanupLocked(remaining, done)
		m.flushCleanupsLocked()
		m.mu.Unlock()
	}

	deletionLog().Info().
		Str("file_id", logID(fileID.ID)).
		Bool("download_removed", len(intent.Downloads) > 0).
		Bool("erased", erased).
		Msg("file_transfer: local copy deleted, mapping kept")
	return nil
}

// CleanupTransferByMessageID releases all file-transfer state attached
// to a single DM (sender mapping, receiver mapping, transmit-blob ref,
// partial/completed downloaded files). Called by the DM-router delete
// hook (FileTransferBridge.OnMessageDeleted) after a chatlog row has
// been removed locally — either via SendMessageDelete on this side or
// via handleInboundMessageDelete on the other.
//
// Idempotent: a fileID with no mapping is a silent no-op. Safe to call
// for every deleted DM regardless of whether it was a file_announce.
func (m *Manager) CleanupTransferByMessageRef(fileID domain.MessageRef) {
	m.mu.Lock()

	// Sender side. Tracked by senderFound (any sender state, including
	// tombstone) AND releaseHash (only states that hold a transmit-blob
	// ref). The two are independent: a tombstone removal still mutates
	// the in-memory map and so MUST be persisted, even though no ref
	// drop is needed. Without senderFound the previous code only saved
	// when releaseHash was non-empty and silently lost the tombstone
	// removal across restart.
	var releaseHash string
	var senderFound bool
	if mapping, ok := m.senderMaps[fileID]; ok {
		senderFound = true
		if mapping.State != senderTombstone {
			releaseHash = mapping.FileHash
		}
		delete(m.senderMaps, fileID)
	}

	// Receiver side. Capture the on-disk paths to clean up before
	// dropping the map entry; the actual file unlinks happen outside
	// the mutex (file I/O must never run under m.mu).
	var receiverPartialPath string
	var receiverCompletedPath string
	var receiverFileName string
	var receiverFileHash string
	var receiverFound bool
	if mapping, ok := m.receiverMaps[fileID]; ok {
		receiverPartialPath = mapping.PartialPath
		receiverCompletedPath = m.backfillCompletedPath(mapping)
		receiverFileName = mapping.FileName
		receiverFileHash = mapping.FileHash
		receiverFound = true
		delete(m.receiverMaps, fileID)
		// Whether this file may actually be unlinked — one file can belong to
		// several messages — is decided by the erasure itself, on every
		// attempt, not here: see pathOwnershipLocked. Deciding it once, when
		// the work is written down, is deciding it about a state that will have
		// changed by the time the unlink runs.
	}

	// The erasure the unlinks below still owe is written HERE, in the same
	// persisted state that drops the mappings. Dropping a mapping is what
	// makes the files unreachable, so if the write that erases them then
	// fails, this intent is the only thing left that knows they should be
	// gone — and it outlives the process, unlike the unlink about to be
	// attempted.
	intent := pendingCleanup{Ref: fileID, NotedAt: time.Now()}
	if releaseHash != "" {
		intent.TransmitHashes = []string{releaseHash}
	}
	if receiverFound {
		// Name and hash go in even when the path is known: a download still
		// being verified has no path yet, and they are what finds the file if
		// its verifier renames it after this mapping is gone.
		intent.Downloads = []pendingDownload{{
			Path: receiverCompletedPath,
			Name: receiverFileName,
			Hash: receiverFileHash,
		}}
		intent.Partials = []string{receiverPartialPath}
	}
	if !senderFound && !receiverFound {
		m.mu.Unlock()
		return
	}
	if releaseHash != "" && m.store != nil {
		// The ref count drops HERE, with the mapping, because both are
		// in-memory: a persist that fails leaves them consistent, and a
		// restart rebuilds the table from the mappings it restores.
		// Erasing files is the intent's job, and it uses
		// PurgeUnreferenced, which is safe to repeat.
		m.store.DropRef(releaseHash)
	}
	m.noteCleanupLocked(intent)
	if err := m.saveMappingsLockedErr(); err != nil {
		// The record did not reach the disk, so nothing may be erased:
		// unlinking now would make the files unreachable with only an
		// in-memory note that they should be gone, and a crash would lose
		// that note while restoring the mappings and the files it names.
		// Both halves stay in memory — the mappings are already dropped
		// there, and the tick re-persists before it touches a file.
		m.cleanupsDirty = true
		m.mu.Unlock()
		log.Error().Err(err).Str("file_id", logID(fileID.ID)).
			Msg("file_transfer: could not record the erasure of a deleted message; deferring it to the maintenance tick")
		return
	}
	m.mu.Unlock()

	erased := false
	if remaining, done, ran := m.attemptCleanup(intent); ran {
		erased = done
		m.mu.Lock()
		m.settleCleanupLocked(remaining, done)
		// Written through NOW, not at the next maintenance tick: the intent
		// that just went names the deleted message and the files it carried,
		// and until this write the disk still holds it.
		m.flushCleanupsLocked()
		m.mu.Unlock()
	}

	// Same gate as every other "a deletion finished" line: the digest keeps the
	// id out of the file, but the line itself still says that an attachment of
	// this conversation was destroyed, and when.
	deletionLog().Info().
		Str("file_id", logID(fileID.ID)).
		Bool("sender_removed", senderFound).
		Bool("sender_ref_released", releaseHash != "").
		Bool("receiver_removed", receiverFound).
		Bool("erased", erased).
		Msg("file_transfer: transfer cleaned up by message id")
}

// CleanupPeerTransfers removes all sender and receiver mappings associated
// with the given peer identity. For sender mappings where the peer is the
// recipient, the transmit file ref count is released (and the file deleted
// if no other mapping references it). For receiver mappings where the peer
// is the sender, completed downloads and partial files are deleted.
//
// Called when a chat/identity is deleted from the UI.
func (m *Manager) CleanupPeerTransfers(peer domain.PeerIdentity) {
	m.mu.Lock()

	// Collect sender mappings to remove.
	var senderHashes []string
	var senderIDs []domain.MessageRef
	intents := make(map[domain.MessageRef]pendingCleanup)
	notedAt := time.Now()
	for id, mapping := range m.senderMaps {
		if mapping.Recipient == peer {
			// All states except tombstone hold a ref to the transmit blob.
			if mapping.State != senderTombstone {
				senderHashes = append(senderHashes, mapping.FileHash)
				intents[id] = pendingCleanup{Ref: id, TransmitHashes: []string{mapping.FileHash}, NotedAt: notedAt}
			}
			senderIDs = append(senderIDs, id)
		}
	}

	// Collect receiver mappings to remove.
	type receiverCleanup struct {
		fileID        domain.MessageRef
		partialPath   string
		completedPath string
		fileName      string
		fileHash      string
		state         receiverState
	}
	var receiverEntries []receiverCleanup
	for id, mapping := range m.receiverMaps {
		if mapping.Sender == peer {
			receiverEntries = append(receiverEntries, receiverCleanup{
				fileID:        id,
				partialPath:   mapping.PartialPath,
				completedPath: m.backfillCompletedPath(mapping),
				fileName:      mapping.FileName,
				fileHash:      mapping.FileHash,
				state:         mapping.State,
			})
		}
	}

	// Remove from maps.
	for _, id := range senderIDs {
		delete(m.senderMaps, id)
	}
	for _, entry := range receiverEntries {
		delete(m.receiverMaps, entry.fileID)
	}
	for _, entry := range receiverEntries {
		intent := intents[entry.fileID]
		intent.Ref = entry.fileID
		intent.NotedAt = notedAt
		intent.Downloads, _ = addDownload(intent.Downloads, pendingDownload{
			Path: entry.completedPath,
			Name: entry.fileName,
			Hash: entry.fileHash,
		})
		intent.Partials, _ = addString(intent.Partials, entry.partialPath)
		intents[entry.fileID] = intent
	}

	changed := len(senderIDs) > 0 || len(receiverEntries) > 0
	if !changed {
		m.mu.Unlock()
		return
	}
	// Same rule as the per-message cleanup: what the unlinks below owe is
	// durable BEFORE they are attempted, because dropping the mapping is
	// what makes the files unreachable.
	if m.store != nil {
		for _, hash := range senderHashes {
			m.store.DropRef(hash)
		}
	}
	for _, intent := range intents {
		m.noteCleanupLocked(intent)
	}
	if err := m.saveMappingsLockedErr(); err != nil {
		m.cleanupsDirty = true
		m.mu.Unlock()
		log.Error().Err(err).Str("peer", peer.String()).
			Msg("file_transfer: could not record the erasures of a removed peer; deferring them to the maintenance tick")
		return
	}
	m.mu.Unlock()

	// One write for the whole peer, not one per attachment: the file is
	// rewritten whole either way.
	settled := make([]pendingCleanup, 0, len(intents))
	outcomes := make([]bool, 0, len(intents))
	for _, intent := range intents {
		remaining, done, ran := m.attemptCleanup(intent)
		if !ran {
			continue
		}
		settled = append(settled, remaining)
		outcomes = append(outcomes, done)
	}
	m.mu.Lock()
	for i, remaining := range settled {
		m.settleCleanupLocked(remaining, outcomes[i])
	}
	m.flushCleanupsLocked()
	m.mu.Unlock()

	log.Info().
		Str("peer", peer.String()).
		Int("sender_removed", len(senderIDs)).
		Int("receiver_removed", len(receiverEntries)).
		Msg("file_transfer: peer transfers cleaned up")
}

// SenderProgress returns the transfer progress for an outgoing file.
// Returns zeros and found=false if the file ID is not tracked.
func (m *Manager) SenderProgressRef(fileID domain.MessageRef) (bytesServed, totalSize uint64, state string, found bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	mapping, ok := m.senderMaps[fileID]
	if !ok {
		return 0, 0, "", false
	}
	return mapping.ProgressBytes, mapping.FileSize, string(mapping.State), true
}

// ReceiverProgress returns the download progress for an incoming file.
// Returns zeros and found=false if the file ID is not tracked.
func (m *Manager) ReceiverProgressRef(fileID domain.MessageRef) (bytesReceived, totalSize uint64, state string, found bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	mapping, ok := m.receiverMaps[fileID]
	if !ok {
		return 0, 0, "", false
	}
	return mapping.BytesReceived, mapping.FileSize, string(mapping.State), true
}

// SenderFilePath returns the on-disk path of a file being served (sender side).
// Returns empty string if the file ID is unknown or the store cannot resolve
// the hash. The path points to the content-addressed blob in the transmit
// directory.
func (m *Manager) SenderFilePathRef(fileID domain.MessageRef) string {
	m.mu.Lock()
	mapping, ok := m.senderMaps[fileID]
	if !ok {
		m.mu.Unlock()
		return ""
	}
	hash := mapping.FileHash
	m.mu.Unlock()

	if m.store == nil {
		return ""
	}
	path, err := m.store.ResolvePath(hash)
	if err != nil {
		return ""
	}
	return path
}

// ReceiverFilePath returns the on-disk path of a completed download (receiver
// side). Returns empty string if the file ID is unknown OR the download is
// not in a state that has a resolvable on-disk file (anything other than
// receiverCompleted / receiverWaitingAck).
//
// Falls back to backfillCompletedPath when the in-memory CompletedPath is
// empty but the mapping is in a state where a file SHOULD be on disk —
// that covers legacy entries persisted before the field was added and
// any post-restart window where the verifier ran but the path didn't
// round-trip through saveMappingsLocked. Without this, the chat-thread
// "Show in Folder / Open / Delete" action row would silently disappear
// for users whose downloads completed under an older build.
func (m *Manager) ReceiverFilePathRef(fileID domain.MessageRef) string {
	m.mu.Lock()
	defer m.mu.Unlock()

	mapping, ok := m.receiverMaps[fileID]
	if !ok {
		return ""
	}
	if mapping.CompletedPath != "" {
		return mapping.CompletedPath
	}
	// Defensive backfill — only meaningful for completed / waiting_ack
	// states; backfillCompletedPath returns "" for everything else.
	return m.backfillCompletedPath(mapping)
}
