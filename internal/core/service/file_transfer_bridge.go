package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service/filetransfer"
)

// FileTransferBridge owns file transfer orchestration: preparing sender
// announcements, committing/rolling back sender mappings, registering
// incoming transfers, and proxying download control. DMRouter delegates
// all file-transfer concerns here so it can remain a pure message router.
type FileTransferBridge struct {
	client *DesktopClient
	// senders is the sender side of the file manager: the client, which
	// reaches the node's manager, in production.
	senders fileAnnounceSenders
	// registerIncomingFn is the receiver-side registration call. In
	// production it points at client.RegisterIncomingFileTransfer
	// (which delegates through the embedded node.Service to
	// FileTransferManager.RegisterFileReceive). Tests can override
	// via setRegisterIncomingForTest to drive RegisterIncoming
	// against an in-process Manager without standing up a full
	// node.Service.
	registerIncomingFn func(ref domain.MessageRef, fileHash, fileName, contentType string, fileSize uint64, sender domain.PeerIdentity) error
}

// fileAnnounceSenders is the sender side of the file manager the bridge
// drives: the reservation and the mapping of an announce, including one
// held for its recipient's post-quantum key.
type fileAnnounceSenders interface {
	PrepareFileAnnounce(fileHash, fileName, contentType string, fileSize uint64) (*filetransfer.SenderAnnounceToken, error)
	RemoveUnreferencedTransmitFile(fileHash string)
	RemoveSenderMappingRef(ref domain.MessageRef) bool
	ActivateAwaitingSendRef(ref domain.MessageRef) error
	AwaitingSendReady(ref domain.MessageRef) bool
	RestoredAwaitingSendRefs() []domain.MessageRef
}

// NewFileTransferBridge creates a bridge backed by the given client.
// The default registrar dispatches through client.RegisterIncomingFileTransfer
// (errNoLocalNode in standalone-RPC mode).
func NewFileTransferBridge(client *DesktopClient) *FileTransferBridge {
	b := &FileTransferBridge{client: client, senders: client}
	b.registerIncomingFn = b.defaultRegisterIncoming
	return b
}

// defaultRegisterIncoming routes the registration through the embedded
// DesktopClient — extracted as a method so the constructor's bound
// method value remains valid even after tests override
// registerIncomingFn (the override does not modify the default).
func (b *FileTransferBridge) defaultRegisterIncoming(ref domain.MessageRef, fileHash, fileName, contentType string, fileSize uint64, sender domain.PeerIdentity) error {
	return b.client.RegisterIncomingFileTransferRef(ref, fileHash, fileName, contentType, fileSize, sender)
}

// AnnounceResult is returned by PrepareAndSend on success. It contains
// everything the caller (DMRouter) needs to update its UI state.
type AnnounceResult struct {
	Ref    domain.MessageRef
	Sent   *DirectMessage
	FileID domain.FileID
}

// PrepareAndSend validates the transmit file, reserves a sender quota slot,
// registers the sender mapping and sends the file_announce DM. On any
// failure the reservation and the mapping are rolled back.
//
// The mapping is registered before the send, as held (awaiting_send), under
// the id the announce will carry: an announce held for the recipient's
// post-quantum key is written into the queue by the send itself, and the
// queue may reach it at once — it must find the mapping already there. An
// announce that leaves at once is activated right after. A crash between
// the two is reconciled once the mapping is read back after the restart
// (ReconcileRestoredAnnounces).
//
// The method is synchronous and blocking (up to sendTimeout). The caller
// is responsible for running it in a goroutine if async behavior is needed.
func (b *FileTransferBridge) PrepareAndSend(
	ctx context.Context,
	to domain.PeerIdentity,
	msg domain.OutgoingDM,
	meta domain.FileAnnouncePayload,
) (*AnnounceResult, error) {
	token, err := b.senders.PrepareFileAnnounce(
		meta.FileHash, meta.FileName, meta.ContentType, meta.FileSize,
	)
	if err != nil {
		// EnsureStored placed the blob on disk without a ref or pending
		// reservation. If PrepareFileAnnounce fails before creating a
		// token (e.g. maxFileMappings), no Rollback exists to clean up.
		// RemoveUnreferencedTransmitFile deletes the blob only when
		// refs=0 AND pending=0, so concurrent senders of the same
		// content are safe.
		b.senders.RemoveUnreferencedTransmitFile(meta.FileHash)

		log.Warn().Err(err).
			Str("file_hash", meta.FileHash).
			Str("file_name", meta.FileName).
			Msg("file_transfer_bridge: preparation failed")
		return nil, fmt.Errorf("prepare file announce: %w", err)
	}
	defer token.Rollback() // no-op after Commit

	if msg.PresetID == "" {
		id, err := protocol.NewMessageID()
		if err != nil {
			return nil, fmt.Errorf("file announce id: %w", err)
		}
		msg.PresetID = domain.MessageID(id)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(msg.PresetID), Sender: b.client.id.Address, Recipient: to.String()}
	if err := b.commitHeldMapping(token, ref, to); err != nil {
		return nil, err
	}

	sent, err := b.client.SendDirectMessage(ctx, to, msg)
	if err == nil && sent == nil {
		err = errors.New("no message returned")
	}
	if err != nil {
		// Nothing was stored for the announce, so its mapping has nothing
		// to wait for; dropping it also erases the blob nobody else holds.
		b.senders.RemoveSenderMappingRef(ref)
		return nil, fmt.Errorf("send file announce DM: %w", err)
	}
	if !sentHeld(sent) {
		b.activateHeldMapping(ref)
	}
	return &AnnounceResult{Sent: sent, FileID: domain.FileID(sent.ID), Ref: directMessageRef(*sent)}, nil
}

// commitHeldMapping registers the announce's mapping as held. A failure to
// persist it keeps the mapping in memory: the transfer works for this run,
// and the announce is not refused for a disk write that may succeed later.
func (b *FileTransferBridge) commitHeldMapping(token *filetransfer.SenderAnnounceToken, ref domain.MessageRef, to domain.PeerIdentity) error {
	err := token.CommitAwaitingRef(ref, to)
	if err == nil {
		return nil
	}
	if !errors.Is(err, filetransfer.ErrSenderMappingPersist) {
		return fmt.Errorf("commit file announce mapping: %w", err)
	}
	log.Error().Err(err).Str("file_id", logID(ref.ID)).
		Msg("file_transfer_bridge: commit persist failed — mapping live in memory, transfer may not survive restart")
	return nil
}

// activateHeldMapping makes the mapping of an announce that has left
// servable. A failure is logged and left to the reconciliation after the
// next start: the announce is out, and it is not taken back.
func (b *FileTransferBridge) activateHeldMapping(ref domain.MessageRef) {
	err := b.senders.ActivateAwaitingSendRef(ref)
	switch {
	case err == nil:
	case errors.Is(err, filetransfer.ErrAwaitingSendMissing):
		// Already activated by the other path that saw the announce leave
		// (the drain and the startup reconciliation), or removed with its
		// message: nothing is waiting any more.
		log.Debug().Err(err).Str("file_id", logID(ref.ID)).Msg("file_transfer_bridge: held announce mapping no longer waits")
	default:
		log.Error().Err(err).Str("file_id", logID(ref.ID)).
			Msg("file_transfer_bridge: announce left but its mapping was not activated")
	}
}

// sentHeld reports whether the send answered that the message waits for
// the recipient's key instead of leaving.
func sentHeld(sent *DirectMessage) bool {
	outcome, answered := sent.SendOutcome.Get()
	return answered && outcome == domain.SendProtectionAwaitingKey
}

// HeldAnnounceReady reports whether the held announce under ref may leave:
// its mapping still waits and its file is still on disk.
func (b *FileTransferBridge) HeldAnnounceReady(ref domain.MessageRef) bool {
	return b.senders.AwaitingSendReady(ref)
}

// HeldAnnounceLeft activates the mapping of a held announce the queue has
// just sent.
func (b *FileTransferBridge) HeldAnnounceLeft(ref domain.MessageRef) {
	b.activateHeldMapping(ref)
}

// HeldAnnounceSettled drops the mapping of a held announce that will never
// leave, and with it the blob nobody else holds. A message that carried no
// file has no mapping, and nothing happens.
func (b *FileTransferBridge) HeldAnnounceSettled(ref domain.MessageRef) {
	b.senders.RemoveSenderMappingRef(ref)
}

// heldAnnounceFate is what the reconciliation does with the mapping of an
// announce held before the restart, by its message's state.
type heldAnnounceFate uint8

const (
	// heldAnnounceKept — the message still waits; so does the mapping.
	heldAnnounceKept heldAnnounceFate = iota + 1
	// heldAnnounceActivated — the message left before the restart, the
	// mapping's activation did not.
	heldAnnounceActivated
	// heldAnnounceDropped — the message is gone or will never leave.
	heldAnnounceDropped
)

var heldAnnounceFateNames = map[heldAnnounceFate]string{
	heldAnnounceKept:      "kept",
	heldAnnounceActivated: "activated",
	heldAnnounceDropped:   "dropped",
}

func (f heldAnnounceFate) String() string {
	if name, ok := heldAnnounceFateNames[f]; ok {
		return name
	}
	return fmt.Sprintf("invalid(%d)", uint8(f))
}

// heldAnnounceFates maps the status of an announce's message to the fate of
// its mapping; a status not listed means the message left.
var heldAnnounceFates = map[domain.DeliveryStatus]heldAnnounceFate{
	domain.DeliveryStatusAwaitingKey:   heldAnnounceKept,
	domain.DeliveryStatusUndeliverable: heldAnnounceDropped,
}

// ReconcileRestoredAnnounces settles every held announce the file manager
// read back at startup against its message: kept while the message waits,
// activated when it left, dropped when it is gone or settled. A crash
// between the mapping's commit and the message's write, or between the
// send and the activation, leaves exactly such a pair. It runs with every
// pass of the queue over the store, so a message the store cannot read now
// is reconciled by a later pass, and a mapping kept is listed again.
func (b *FileTransferBridge) ReconcileRestoredAnnounces(ctx context.Context, store *chatlog.Store) {
	if store == nil {
		return
	}
	for _, ref := range b.senders.RestoredAwaitingSendRefs() {
		entry, found, err := store.EntryByRef(ctx, ref)
		if err != nil {
			log.Warn().Err(err).Str("file_id", logID(ref.ID)).Msg("file_transfer_bridge: held announce not reconciled")
			continue
		}
		fate := heldAnnounceDropped
		if found {
			fate = heldAnnounceActivated
			if known, listed := heldAnnounceFates[entry.DeliveryStatus]; listed {
				fate = known
			}
		}
		switch fate {
		case heldAnnounceKept:
			continue
		case heldAnnounceActivated:
			b.activateHeldMapping(ref)
		case heldAnnounceDropped:
			b.senders.RemoveSenderMappingRef(ref)
		}
		log.Info().Str("file_id", logID(ref.ID)).Str("fate", fate.String()).Msg("file_transfer_bridge: held announce reconciled")
	}
}

// RollbackMapping removes a single committed sender mapping that became
// orphaned (e.g. peer removed after Commit). Targeted cleanup — does not
// affect other mappings for the same peer.
func (b *FileTransferBridge) RollbackMapping(fileID domain.FileID) {
	b.client.RemoveSenderMapping(fileID)
}

// RegisterIncoming registers a receiver-side mapping for a file_announce DM.
// Parses the announce payload from the message and delegates to the
// FileTransferManager.
//
// Returns nil on successful (or idempotent) registration, a non-nil
// error on every failure path so the caller can decide whether to
// publish downstream events. Failure modes:
//
//   - msg is not a file_announce or has empty CommandData → ignored
//     and returns nil; this is the legitimate non-file-announce
//     pass-through, not an error.
//   - JSON parse failure → returns the unmarshal error; no mapping
//     was created.
//   - DesktopClient.RegisterIncomingFileTransfer error (errNoLocalNode
//     in standalone-RPC mode, manager-side validation rejection,
//     etc.) → returns the underlying error verbatim.
//
// The caller (DMRouter.tryRegisterFileReceive) gates TopicFileReceived
// publication on a nil return so subscribers never see "registered"
// events for transfers that AllTransfersSnapshot will never list.
func (b *FileTransferBridge) RegisterIncoming(msg DirectMessage) error {
	if msg.Command != domain.DMCommandFileAnnounce || msg.CommandData == "" {
		return nil
	}

	var payload domain.FileAnnouncePayload
	if err := json.Unmarshal([]byte(msg.CommandData), &payload); err != nil {
		log.Warn().Err(err).Str("msg_id", msg.ID).
			Msg("file_transfer_bridge: failed to parse file_announce payload")
		return fmt.Errorf("parse file_announce payload: %w", err)
	}

	fileID := domain.FileID(msg.ID)
	if err := b.registerIncomingFn(
		directMessageRef(msg), payload.FileHash, payload.FileName, payload.ContentType,
		payload.FileSize, msg.Sender,
	); err != nil {
		log.Warn().Err(err).
			Str("file_id", string(fileID)).
			Str("sender", msg.Sender.String()).
			Msg("file_transfer_bridge: rejected file_announce with invalid metadata")
		return fmt.Errorf("register receiver mapping: %w", err)
	}
	return nil
}

// StartDownload begins downloading a previously announced file.
func (b *FileTransferBridge) StartDownload(fileID domain.FileID) error {
	return b.client.StartFileDownload(fileID)
}

// CancelDownload aborts an active download.
func (b *FileTransferBridge) CancelDownload(fileID domain.FileID) error {
	return b.client.CancelFileDownload(fileID)
}

// RestartDownload resets a failed download back to available for re-download.
func (b *FileTransferBridge) RestartDownload(fileID domain.FileID) error {
	return b.client.RestartFileDownload(fileID)
}

// Progress returns the transfer progress for a file.
func (b *FileTransferBridge) Progress(fileID domain.FileID, isSender bool) (bytesTransferred, totalSize uint64, state string, found bool) {
	return b.client.FileTransferProgress(fileID, isSender)
}

// AllTransfers returns every sender/receiver mapping (active and
// terminal) as typed snapshots. The desktop file tab uses this to
// render the full transfer history. Order is undefined — callers are
// expected to sort by created_at or any other field they need.
//
// Returns an empty non-nil slice when the file-transfer subsystem is
// not available (standalone-RPC desktop, embedded node not started).
func (b *FileTransferBridge) AllTransfers() []filetransfer.TransferSnapshot {
	if b.client == nil {
		return []filetransfer.TransferSnapshot{}
	}
	return b.client.AllFileTransfers()
}

// FilePath returns the on-disk path for a transferred file. For the sender
// it points to the transmit blob; for the receiver to the completed download.
// Returns empty string if the file is not available on disk.
func (b *FileTransferBridge) FilePath(fileID domain.FileID, isSender bool) string {
	return b.client.FileTransferFilePath(fileID, isSender)
}

// DeleteLocalCopy erases this node's copy of a transferred file and leaves
// the mapping and the message alone — the attachment then shows without a
// preview, and a received file can be downloaded from the peer again.
//
// This is deliberately NOT OnMessageDeleted: that one is the cleanup of a
// message that no longer exists, this one is a file the user no longer wants
// on their disk.
func (b *FileTransferBridge) DeleteLocalCopy(fileID domain.FileID) error {
	if b.client == nil {
		return errNoLocalNode
	}
	return b.client.DeleteLocalFileCopy(fileID)
}

// CleanupPeer removes all file transfer mappings for the given peer.
// Called when a peer is removed from the sidebar.
func (b *FileTransferBridge) CleanupPeer(peer domain.PeerIdentity) {
	b.client.CleanupPeerTransfers(peer)
}

// OnMessageDeleted is the cleanup hook invoked by DMRouter when a DM
// row has been removed from chatlog (locally on the sender side via
// SendMessageDelete, or remotely on the recipient side via
// handleInboundMessageDelete). For file_announce messages this drops
// the matching sender or receiver mapping, releases the transmit-blob
// ref count (sender side), and deletes partial / completed files in
// the download directory (receiver side).
//
// Idempotency contract: a MessageID with no associated mapping is a
// silent no-op inside FileTransferManager. The hook is safe to call
// for every deleted message regardless of whether it was a
// file_announce.
//
// FileID == MessageID by construction (see domain/file_transfer.go).
// The conversion is a typed-string alias change; no runtime cost.
func (b *FileTransferBridge) OnMessageDeleted(messageID domain.MessageID) {
	if b.client == nil {
		return
	}
	b.client.CleanupTransferByMessageID(domain.FileID(messageID))
}

// sendTimeout is the default timeout for sending a file announce DM.
const sendTimeout = 3 * time.Second

func (b *FileTransferBridge) RollbackMappingRef(ref domain.MessageRef) {
	if b.client != nil {
		b.client.RemoveSenderMappingRef(ref)
	}
}
func (b *FileTransferBridge) OnMessageDeletedRef(ref domain.MessageRef) {
	if b.client != nil {
		b.client.CleanupTransferByMessageRef(ref)
	}
}
func (b *FileTransferBridge) StartDownloadRef(ref domain.MessageRef) error {
	return b.client.StartFileDownloadRef(ref)
}
func (b *FileTransferBridge) CancelDownloadRef(ref domain.MessageRef) error {
	return b.client.CancelFileDownloadRef(ref)
}
func (b *FileTransferBridge) RestartDownloadRef(ref domain.MessageRef) error {
	return b.client.RestartFileDownloadRef(ref)
}
func (b *FileTransferBridge) ProgressRef(ref domain.MessageRef, isSender bool) (uint64, uint64, string, bool) {
	return b.client.FileTransferProgressRef(ref, isSender)
}
func (b *FileTransferBridge) FilePathRef(ref domain.MessageRef, isSender bool) string {
	return b.client.FileTransferFilePathRef(ref, isSender)
}
func (b *FileTransferBridge) DeleteLocalCopyRef(ref domain.MessageRef) error {
	if b.client == nil {
		return errNoLocalNode
	}
	return b.client.DeleteLocalFileCopyRef(ref)
}
