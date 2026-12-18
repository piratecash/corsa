package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/service/filetransfer"
)

// dm_outbox_file_recovery_test.go runs the two remaining entries of the
// queue of messages held for a recipient's layer key: the file announce,
// whose sender mapping waits with it, and the decrypt-recovery re-send,
// which joins the queue by its original's time and never leaves classic
// for a layered original.

// heldFileFixture is a gated client whose router drives a real file
// manager over temporary directories.
type heldFileFixture struct {
	g           gatedClient
	r           *DMRouter
	online      interface{ Store(bool) }
	files       *filetransfer.Manager
	filesConfig filetransfer.Config
	transmitDir string
}

func newHeldFileFixture(t *testing.T) heldFileFixture {
	t.Helper()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	bridge := NewFileTransferBridge(g.client)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New(), FileBridge: bridge})
	dir := t.TempDir()
	transmitDir := filepath.Join(dir, "transmit")
	if err := os.MkdirAll(transmitDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := filetransfer.NewFileStore(transmitDir)
	if err != nil {
		t.Fatal(err)
	}
	filesConfig := filetransfer.Config{
		Store: store, DownloadDir: filepath.Join(dir, "downloads"),
		MappingsPath: filepath.Join(dir, "transfers.json"), LocalID: g.self,
	}
	files := filetransfer.NewFileTransferManager(filesConfig)
	bridge.senders = files
	return heldFileFixture{g: g, r: r, online: online, files: files, filesConfig: filesConfig, transmitDir: transmitDir}
}

// announce stores a blob and sends its file announce through the router,
// returning the announce's payload once the router's goroutine settled it.
func (f heldFileFixture) announce(t *testing.T, content string) domain.FileAnnouncePayload {
	t.Helper()
	source := filepath.Join(t.TempDir(), "photo.jpg")
	if err := os.WriteFile(source, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	hash, err := f.files.StoreFileForTransmit(source)
	if err != nil {
		t.Fatal(err)
	}
	meta := domain.FileAnnouncePayload{FileName: "photo.jpg", FileSize: uint64(len(content)), ContentType: "image/jpeg", FileHash: hash}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	settled := make(chan bool, 1)
	if err := f.r.SendFileAnnounceFromComposerDone(f.g.peer(), domain.OutgoingDM{
		Body: domain.FileDMBodySentinel, Command: domain.DMCommandFileAnnounce, CommandData: string(data),
	}, meta, func() { settled <- false }, func() { settled <- true }, f.r.peerStampOf(f.g.peer()).gen); err != nil {
		t.Fatal(err)
	}
	select {
	case ok := <-settled:
		if !ok {
			t.Fatalf("file announce failed: %s", f.r.Snapshot().SendStatus)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("file announce never settled")
	}
	return meta
}

func (f heldFileFixture) senderState(t *testing.T, id string) (string, bool) {
	t.Helper()
	_, _, state, found := f.files.SenderProgressRef(f.announceRef(id))
	return state, found
}

func (f heldFileFixture) announceRef(id string) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: id, Sender: f.g.self.Address, Recipient: f.g.recipient.Address}
}

// holdMappingOnly registers a held mapping for an announce under id without
// any message, as a crash right after the bridge's commit leaves it.
func (f heldFileFixture) holdMappingOnly(t *testing.T, id string, meta domain.FileAnnouncePayload) {
	t.Helper()
	token, err := f.files.PrepareFileAnnounce(meta.FileHash, meta.FileName, meta.ContentType, meta.FileSize)
	if err != nil {
		t.Fatal(err)
	}
	if err := token.CommitAwaitingRef(f.announceRef(id), f.g.peer()); err != nil {
		t.Fatal(err)
	}
}

// restartFiles replaces the bridge's file manager with one read back from
// the same disk, as the next start does.
func (f *heldFileFixture) restartFiles() {
	f.files = filetransfer.NewFileTransferManager(f.filesConfig)
	f.r.fileBridge.senders = f.files
}

// §14 "order" for the file announce: an announce composed while a message
// to the recipient waits is held behind it — its mapping kept, unserved —
// and the drain sends both, head first, after which the file is served.
func TestHeldFileAnnounceWaitsBehindTheQueueAndIsServedOnceItLeaves(t *testing.T) {
	t.Parallel()
	f := newHeldFileFixture(t)
	if err := f.r.SendMessageAsync(f.g.peer(), domain.OutgoingDM{Body: "m1"}); err != nil {
		t.Fatal(err)
	}
	awaitPendingRows(t, f.g, 1)
	awaitNoLayerLookup(t, f.g)
	f.online.Store(true)
	f.g.liftLookupPause()
	if answer := f.g.client.dm.awaitLayerLookup(context.Background(), f.g.peer()); answer != layerLookupFinished {
		t.Fatalf("the key was not resolved: %d", answer)
	}

	f.announce(t, "a photo of a cat")
	queue := awaitPendingRows(t, f.g, 2)
	announceID := queue[1].ID
	if state, found := f.senderState(t, announceID); !found || state != "awaiting_send" {
		t.Fatalf("held announce mapping = %q (found %v), want awaiting_send", state, found)
	}
	if shown := historyMessage(t, f.g, announceID); shown.Command != domain.DMCommandFileAnnounce || shown.CommandData == "" {
		t.Fatalf("held announce reads as %+v, want a file announce", shown)
	}

	if got := f.r.drainPendingTo(context.Background(), outboxDrainRequest{peer: f.g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	m1, announce := storedRow(t, f.g, queue[0].ID), storedRow(t, f.g, announceID)
	if m1.DeliveryStatus != domain.DeliveryStatusSent || announce.DeliveryStatus != domain.DeliveryStatusSent || m1.RowID >= announce.RowID {
		t.Fatalf("after the drain: m1 %s/%d, announce %s/%d", m1.DeliveryStatus, m1.RowID, announce.DeliveryStatus, announce.RowID)
	}
	if state, _ := f.senderState(t, announceID); state != "announced" {
		t.Fatalf("mapping after the announce left = %q, want announced", state)
	}
	if shown := historyMessage(t, f.g, announceID); shown.Command != domain.DMCommandFileAnnounce {
		t.Fatalf("sent announce reads as %+v, want a file announce", shown)
	}
}

// A held announce whose blob is gone by the time its key arrives ends as
// undeliverable(file_missing): nothing is sealed or sent, its mapping is
// dropped, and the queue moves on.
func TestHeldFileAnnounceWithoutItsBlobSettlesFileMissing(t *testing.T) {
	t.Parallel()
	f := newHeldFileFixture(t)
	f.announce(t, "a photo of a dog")
	held := awaitPendingRows(t, f.g, 1)[0]
	if err := f.r.SendMessageAsync(f.g.peer(), domain.OutgoingDM{Body: "after the file"}); err != nil {
		t.Fatal(err)
	}
	queue := awaitPendingRows(t, f.g, 2)
	entries, err := os.ReadDir(f.transmitDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(f.transmitDir, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	awaitNoLayerLookup(t, f.g)
	f.online.Store(true)
	f.g.liftLookupPause()

	if got := f.r.drainPendingTo(context.Background(), outboxDrainRequest{peer: f.g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	row := storedRow(t, f.g, held.ID)
	reason, settled, err := chatlog.UndeliverableReasonFromMetadata(row.Metadata)
	if err != nil || row.DeliveryStatus != domain.DeliveryStatusUndeliverable || !settled || reason != domain.UndeliverableFileMissing {
		t.Fatalf("announce without its blob: %s, reason %s (%v, %v); want undeliverable(file_missing)", row.DeliveryStatus, reason, settled, err)
	}
	if _, found := f.senderState(t, held.ID); found {
		t.Fatal("the mapping of the settled announce is still there")
	}
	if next := storedRow(t, f.g, queue[1].ID); next.DeliveryStatus != domain.DeliveryStatusSent {
		t.Fatalf("the message behind the settled announce is %s, want sent", next.DeliveryStatus)
	}
}

// A crash between a held announce's mapping and its message, or between the
// announce leaving and its mapping's activation, leaves a mapping that does
// not match its message. The queue's pass reconciles every mapping read back
// at startup with its message — kept while it waits, activated once it left,
// dropped when there is none — and never touches a mapping of the current
// run, whose send may still be in flight.
func TestHeldAnnounceMappingsReadBackAtStartFollowTheirMessages(t *testing.T) {
	t.Parallel()
	f := newHeldFileFixture(t)
	meta := f.announce(t, "a photo of a bird")
	waiting := awaitPendingRows(t, f.g, 1)[0].ID
	left, unwritten := testUUID(0xA1), testUUID(0xA2)
	f.holdMappingOnly(t, left, meta)
	ownClassicOriginal(t, f.g, left, "an announce that left", time.Now().UTC().Truncate(time.Second))
	f.holdMappingOnly(t, unwritten, meta)

	if _, err := f.r.pendingRecipients(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{waiting, left, unwritten} {
		if state, found := f.senderState(t, id); !found || state != "awaiting_send" {
			t.Fatalf("a mapping of this run was reconciled: %s is %q (found %v)", id, state, found)
		}
	}

	f.restartFiles()
	if _, err := f.r.pendingRecipients(context.Background()); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{waiting: "awaiting_send", left: "announced"} {
		if state, found := f.senderState(t, id); !found || state != want {
			t.Fatalf("after the restart %s is %q (found %v), want %s", id, state, found, want)
		}
	}
	if state, found := f.senderState(t, unwritten); found {
		t.Fatalf("the mapping of an announce never written is still there: %q", state)
	}
}

// ownClassicOriginal appends a classic message of the gated client's own,
// composed at createdAt, and returns its id.
func ownClassicOriginal(t *testing.T, g gatedClient, id, body string, createdAt time.Time) {
	t.Helper()
	sealed, err := directmsg.EncryptForMessage(g.self, domain.DMRecipient{
		Address: g.peer(), BoxKeyBase64: identity.BoxPublicKeyBase64(g.recipient.BoxPublicKey),
	}, domain.OutgoingDM{Body: body, CreatedAt: domain.TimeOf(createdAt)}, "dm", id)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.client.chatLog.Append(context.Background(), "dm", g.peer(), chatlog.Entry{
		ID: id, Sender: g.self.Address, Recipient: g.recipient.Address, Body: sealed, CreatedAt: createdAt.Format(time.RFC3339),
	}); err != nil {
		t.Fatal(err)
	}
}

// queueResendForTest admits a re-send of root and grants its proof, as the
// notice and the identity resolution would.
func queueResendForTest(t *testing.T, r *DMRouter, g gatedClient, root, replacement string) domain.MessageRef {
	t.Helper()
	peer := g.recipient.Address
	admitTestResendIntent(t, g.client.chatLog, chatlog.ResendIntent{
		Root: root, OriginalID: root, Peer: peer, ReplacementID: replacement, CreatedAt: time.Now().UTC(),
	})
	ref := r.recovery.resendRef(peer, root)
	r.recovery.mu.Lock()
	r.recovery.pendingResends[ref] = recoveryResend{originalID: root, peer: peer, replacementID: replacement}
	r.recovery.proofs[recoveryProofKey{peer: peer, scope: root}] = recoveryProofRequest{resolutionID: "r-" + root, granted: true}
	r.recovery.mu.Unlock()
	return ref
}

// §14 "order" for the recovery re-send: it joins the recipient's queue at
// its original's time — ahead of a message composed after the original —
// and the recovery is finished with it: the original is superseded, the
// intent released, the replacement waits in the queue.
func TestRecoveryResendJoinsTheQueueByTheOriginalsTime(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	root, replacement := testUUID(0xA0), testUUID(0xA1)
	composed := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	ownClassicOriginal(t, g, root, "resend me", composed)
	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "composed later"}); err != nil {
		t.Fatal(err)
	}
	later := awaitPendingRows(t, g, 1)[0]

	r.recovery.tryResend(queueResendForTest(t, r, g, root, replacement))

	queue := awaitPendingRows(t, g, 2)
	if queue[0].ID != replacement || queue[1].ID != later.ID {
		t.Fatalf("queue = [%s %s], want the re-send %s ahead of %s", queue[0].ID, queue[1].ID, replacement, later.ID)
	}
	if queue[0].CreatedAt != composed.Format(time.RFC3339) {
		t.Fatalf("re-send created_at = %s, want its original's %s", queue[0].CreatedAt, composed.Format(time.RFC3339))
	}
	marks, _, err := g.client.chatLog.EntryRecoveryMarksRef(context.Background(), domain.MessageRef{Topic: "dm", ID: root, Sender: g.self.Address, Recipient: g.recipient.Address})
	if err != nil || marks.SupersededBy != replacement {
		t.Fatalf("original superseded by %q (%v), want %s", marks.SupersededBy, err, replacement)
	}
	if _, intact, err := g.client.chatLog.ResendIntentByRoot(context.Background(), root); err != nil || intact {
		t.Fatalf("intent kept = %v (%v) after the re-send joined the queue", intact, err)
	}

	awaitNoLayerLookup(t, g)
	online.Store(true)
	g.liftLookupPause()
	if got := r.drainPendingTo(context.Background(), outboxDrainRequest{peer: g.peer()}); got != outboxDrained {
		t.Fatalf("drain = %s, want %s", got, outboxDrained)
	}
	if shown := historyMessage(t, g, replacement); shown.Body != "resend me" || shown.RetryOf != domain.MessageID(root) {
		t.Fatalf("re-send reads as %q retry_of %q", shown.Body, shown.RetryOf)
	}
}

// ownLayeredOriginal sends one message to the gated client's recipient
// under both layers and returns its row.
func ownLayeredOriginal(t *testing.T, g gatedClient, body string) chatlog.Entry {
	t.Helper()
	sent, err := g.client.SendDirectMessage(context.Background(), g.peer(), domain.OutgoingDM{Body: body})
	if err != nil {
		t.Fatal(err)
	}
	if !underLayer(sent.Protection) {
		t.Fatalf("test setup: the original went out under %v", sent.Protection)
	}
	return storedRow(t, g, sent.ID)
}

func underLayer(protection interface {
	LayerProfile() (domain.LayerProfileID, bool)
}) bool {
	_, layered := protection.LayerProfile()
	return layered
}

func outerOpenedNotice(t *testing.T, id string) string {
	t.Helper()
	payload, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(id), LayerOutcome: domain.LayerOpenOuterOpened})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// envelopeProtection is what an own stored row was sealed under.
func envelopeProtection(t *testing.T, g gatedClient, row chatlog.Entry) domain.EnvelopeProtection {
	t.Helper()
	inspection, err := directmsg.InspectEnvelope(g.self.Address, identity.PublicKeyBase64(g.self.PublicKey), row.Recipient, row.Body)
	if err != nil {
		t.Fatal(err)
	}
	return inspection.Protection
}

// §14 "recovery": a recipient whose box key changed (a bare Ed25519 import)
// still opens the outer layer, and its notice says outer_opened. The
// author answers it with a re-send under both layers.
func TestOuterOpenedNoticeIsAnsweredUnderBothLayers(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	online.Store(true)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the key was not resolved: %d", answer)
	}
	original := ownLayeredOriginal(t, g, "under both layers")

	r.handleInboundDecryptFailed(g.recipient.Address, outerOpenedNotice(t, original.ID))

	intent, intact, err := g.client.chatLog.ResendIntentByRoot(context.Background(), original.ID)
	if err != nil || !intact {
		t.Fatalf("outer_opened admitted no re-send of a layered original: %v", err)
	}
	r.recovery.mu.Lock()
	r.recovery.proofs[recoveryProofKey{peer: g.recipient.Address, scope: original.ID}] = recoveryProofRequest{resolutionID: "r-layered", granted: true}
	ref := r.recovery.resendRef(g.recipient.Address, original.ID)
	r.recovery.pendingResends[ref] = recoveryResend{originalID: original.ID, peer: g.recipient.Address, replacementID: intent.ReplacementID}
	r.recovery.mu.Unlock()
	r.recovery.tryResend(ref)

	resent := storedRow(t, g, intent.ReplacementID)
	if resent.DeliveryStatus != domain.DeliveryStatusSent || !underLayer(envelopeProtection(t, g, resent)) {
		t.Fatalf("re-send: %s under %v, want sent under both layers", resent.DeliveryStatus, envelopeProtection(t, g, resent))
	}
}

// A layered original is never re-sent classic, even when the contact's
// stored state would now seal a new message classic: its re-send waits in
// the queue for the layer and stays there through a drain.
func TestResendOfALayeredOriginalNeverLeavesClassic(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	var oldBuild bool
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			if !oldBuild {
				return g.liveAnswer(t), nil
			}
			now := time.Now().UTC()
			return recordOnly(domain.VerifiedRecordView{
				Peer: g.peer(), Seq: 3, LayerKeys: domain.AbsentRecordLayerKeys(), StoredAt: now, LiveAnswer: domain.TimeOf(now),
			}), node.ErrLayerKeyNotAnnounced
		}).Maybe()
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the key was not resolved: %d", answer)
	}
	original := ownLayeredOriginal(t, g, "under both layers")
	// The contact rolls back to a build without the layer, and the user
	// releases the requirement: a new message would now go out classic.
	oldBuild = true
	g.liftLookupPause()
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the old build's answer was not stored: %d", answer)
	}
	key, err := g.client.dm.protection.requirementKey(g.peer())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.client.dm.protection.resolution.recorder.ReleaseRequirement(context.Background(), key, 3); err != nil {
		t.Fatal(err)
	}
	if probe, err := g.client.SendDirectMessage(context.Background(), g.peer(), domain.OutgoingDM{Body: "a new message"}); err != nil || !probe.Protection.IsClassic() {
		t.Fatalf("test setup: a new message went out as %+v, %v; want classic", probe, err)
	}

	r.handleInboundDecryptFailed(g.recipient.Address, outerOpenedNotice(t, original.ID))
	intent, intact, err := g.client.chatLog.ResendIntentByRoot(context.Background(), original.ID)
	if err != nil || !intact {
		t.Fatalf("outer_opened admitted no re-send: %v", err)
	}
	r.recovery.tryResend(queueResendForTest(t, r, g, original.ID, intent.ReplacementID))

	held := storedRow(t, g, intent.ReplacementID)
	if held.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		t.Fatalf("re-send of a layered original = %s, want it held for the layer", held.DeliveryStatus)
	}
	if got := r.drainPendingTo(context.Background(), outboxDrainRequest{peer: g.peer()}); got != outboxWaitingForKey {
		t.Fatalf("drain = %s, want %s", got, outboxWaitingForKey)
	}
	if still := storedRow(t, g, intent.ReplacementID); still.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		t.Fatalf("after the drain the re-send is %s, want still held", still.DeliveryStatus)
	}
}

// §14 "recovery", the recipient's half of a bare Ed25519 import: the
// restored identity has the address and the layer key but not the box key,
// so it opens the outer layer of a message sealed to the old box key and
// reports outer_opened; the messages it held for its own recipients open,
// because their seal rests on the identity seed alone.
func TestBareEd25519ImportOpensTheOuterLayerAndPendingMessages(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	online := g.switchableRecipient(t)
	online.Store(true)
	if answer := g.client.dm.awaitLayerLookup(context.Background(), g.peer()); answer != layerLookupFinished {
		t.Fatalf("the key was not resolved: %d", answer)
	}
	original := ownLayeredOriginal(t, g, "before the import")
	restored, err := identity.ImportLegacyEd25519(base64.StdEncoding.EncodeToString(g.recipient.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	if restored.Identity.Address != g.recipient.Address || string(restored.Identity.BoxPublicKey) == string(g.recipient.BoxPublicKey) {
		t.Fatal("test setup: the import kept the box key")
	}
	network := g.client.localNode.LayerNetwork()
	reader, err := directmsg.NewEnvelopeReader(network)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.DecryptForMessage(restored.Identity, domain.MessageRef{Topic: "dm", ID: original.ID, Sender: original.Sender, Recipient: original.Recipient},
		identity.PublicKeyBase64(g.self.PublicKey), original.Body)
	if outcome, unreadable := directmsg.SealedUnreadableOutcome(err); !unreadable || outcome != domain.LayerOpenOuterOpened {
		t.Fatalf("restored recipient reads the message: %v; want outer_opened", err)
	}

	decision, err := domain.NewPendingDMDecision(domain.DefaultDMProtectionPolicy, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	pending := identity.PendingMessage{
		Network: network, Recipient: domain.PeerIdentityFromWire(g.self.Address), ID: domain.MessageID(testUUID(0xB0)),
		CreatedAt: time.Now().UTC().Truncate(time.Second), Decision: decision,
	}
	sealed, err := g.recipient.SealPending(pending, []byte(`{"body":"held before the import"}`))
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := restored.Identity.OpenPending(pending, sealed); err != nil || string(opened) != `{"body":"held before the import"}` {
		t.Fatalf("restored identity opens its pending message: %q, %v", opened, err)
	}
}
