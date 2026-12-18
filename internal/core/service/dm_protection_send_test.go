package service

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/storage"
)

// dm_protection_send_test.go runs the gate through the send paths that use
// it: the router's send, which waits for a contact's layer outside the
// conversation's wipe barrier, and the recovery re-send, for which a held
// message is a wait and not a failure.

// gatedClient is a client over the node harness whose gate asks a mock
// instead of the network, so a test decides when and what the resolution
// answers.
type gatedClient struct {
	client    *DesktopClient
	self      *identity.Identity
	recipient *identity.Identity
	resolver  *MockLayerKeyResolver
	// noStoredRecord is the node's default answer that it holds no record
	// of the recipient; a test that answers otherwise unsets it first.
	noStoredRecord *MockLayerKeyResolver_VerifiedRecord_Call
	db             storage.Executor
}

func newGatedClient(t *testing.T) gatedClient {
	t.Helper()
	return newGatedClientAt(t, filepath.Join(t.TempDir(), "state.db"))
}

// newGatedClientAt is newGatedClient over the state database at dbPath.
func newGatedClientAt(t *testing.T, dbPath string) gatedClient {
	t.Helper()
	client, self, db := newTestDesktopClientWithNodeAt(t, dbPath)
	client.localNode.RegisterMessageStore(client)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContact(t, client, recipient)
	resolver := NewMockLayerKeyResolver(t)
	noStoredRecord := expectNoStoredRecord(resolver)
	authorKey, err := client.localNode.OwnLayerKey()
	if err != nil {
		t.Fatal(err)
	}
	protection, err := NewDMProtection(DMProtectionOpts{
		Resolver: resolver, Requirements: client.layerRequirements, Identity: self,
		AuthorLayerKey: authorKey, Network: client.localNode.LayerNetwork(),
		Policy: domain.DefaultDMProtectionPolicy, Clock: func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		t.Fatal(err)
	}
	client.dm.protection = protection
	g := gatedClient{client: client, self: self, recipient: recipient, resolver: resolver, noStoredRecord: noStoredRecord, db: db}
	// The gate never waits for a resolution it starts, so a test can end
	// with one still writing the state database; it must finish before the
	// test's temporary directory is removed (cleanups run last-in first-out).
	t.Cleanup(func() { awaitNoLayerLookup(t, g) })
	return g
}

// awaitNoLayerLookup waits until no resolution of the recipient runs; each
// is bounded by its own budget.
func awaitNoLayerLookup(t *testing.T, g gatedClient) {
	t.Helper()
	deadline := time.Now().Add(2 * layerLookupBudget)
	for g.client.dm.protection.lookups.inFlight(g.peer()) {
		if time.Now().After(deadline) {
			t.Error("a resolution of the recipient outlived the test")
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (g gatedClient) peer() domain.PeerIdentity {
	return domain.PeerIdentityFromWire(g.recipient.Address)
}

// liveAnswer is the recipient's own node answering with its record and its
// key, as a contact of this build does.
func (g gatedClient) liveAnswer(t *testing.T) domain.LayerKeyResult {
	t.Helper()
	key, err := g.recipient.LayerEncapsulationKey(g.client.localNode.LayerNetwork(), domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	return recordAndKey(domain.VerifiedRecordView{
		Peer:       g.peer(),
		Seq:        2,
		LayerKeys:  domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{announcementOfKey(key)}, nil),
		StoredAt:   now,
		LiveAnswer: domain.TimeOf(now),
	}, key)
}

// blockLookup makes the next resolution wait for release and report when it
// has started.
func (g gatedClient) blockLookup(t *testing.T, answer domain.LayerKeyResult, answerErr error) (entered, release chan struct{}) {
	t.Helper()
	entered, release = make(chan struct{}), make(chan struct{})
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
			close(entered)
			<-release
			return answer, answerErr
		}).Once()
	return entered, release
}

func inflightSends(r *DMRouter, peer domain.PeerIdentity) int {
	r.convDeleteRetry.mu.Lock()
	defer r.convDeleteRetry.mu.Unlock()
	return r.convDeleteRetry.inflight[peer]
}

func waitEntered(t *testing.T, entered chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the send never asked for the contact's layer")
	}
}

// The first message to a contact nothing is known about waits for the
// contact's resolution — without its place under the wipe barrier — and
// then goes out under both layers.
func TestFirstMessageWaitsForTheLayerOutsideTheWipeBarrier(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "first"}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitEntered(t, entered)
	if held := inflightSends(r, g.peer()); held != 0 {
		t.Fatalf("the send holds %d places under the barrier while it waits for the key", held)
	}
	close(release)

	waitUntil(t, "the message is stored", func() bool {
		history, err := g.client.dm.FetchConversation(context.Background(), g.peer())
		return err == nil && len(history) == 1
	})
	history, err := g.client.dm.FetchConversation(context.Background(), g.peer())
	if err != nil {
		t.Fatal(err)
	}
	requireLayered(t, history[0].Protection)
	waitUntil(t, "the send released its place", func() bool { return inflightSends(r, g.peer()) == 0 })
}

// A wipe that starts while the message waits for the key keeps the message
// out of the history it clears: the send does not go on.
func TestWipeDuringTheLayerWaitKeepsTheMessageOut(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	entered, release := g.blockLookup(t, g.liveAnswer(t), nil)
	bus := ebus.New()
	failed := make(chan error, 1)
	bus.Subscribe(ebus.TopicMessageSendFailed, func(result ebus.MessageSendFailedResult) { failed <- result.Err })
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: bus})

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "before the wipe"}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	waitEntered(t, entered)
	r.convDeleteRetry.mu.Lock()
	r.convDeleteRetry.entries[g.peer()] = &pendingConversationDelete{}
	r.convDeleteRetry.mu.Unlock()
	close(release)

	select {
	case err := <-failed:
		if !errors.Is(err, ErrConversationDeleteInflight) {
			t.Fatalf("send failed with %v, want ErrConversationDeleteInflight", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the send neither failed nor finished")
	}
	history, err := g.client.dm.FetchConversation(context.Background(), g.peer())
	if err != nil || len(history) != 0 {
		t.Fatalf("history = %v, %v; want the message kept out", history, err)
	}
}

// A contact that answers nothing: the message is not failed back to the
// composer but kept as a pending row, sealed locally, and the bubble says
// it awaits the key.
func TestUnresolvedContactHoldsTheMessageAsPending(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Maybe()
	bus := ebus.New()
	failed := make(chan error, 1)
	bus.Subscribe(ebus.TopicMessageSendFailed, func(result ebus.MessageSendFailedResult) { failed <- result.Err })
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: bus})

	if err := r.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "to nobody yet", FromComposer: true}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	row := awaitPendingRows(t, g, 1)[0]
	if !strings.HasPrefix(row.Body, mainnetPendingPrefix) {
		t.Fatalf("pending row body is not sealed: %.12q", row.Body)
	}
	select {
	case err := <-failed:
		t.Fatalf("a held message was failed back: %v", err)
	default:
	}
	if restore := r.ConsumePendingActions().ComposerRestore; len(restore) != 0 {
		t.Fatalf("composer restore = %+v; a held message stays in the conversation", restore)
	}
}

// A recovery re-send to a contact whose key is still being resolved joins
// the recipient's queue: the recovery is finished with it, and the queue
// sends it once the key is known.
func TestRecoveryResendWaitingForTheLayerKeyJoinsTheQueue(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Maybe()
	router := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	peer := g.recipient.Address
	root := testUUID(0xE0)
	ownCopy, err := directmsg.EncryptForMessage(g.self, domain.DMRecipient{
		Address: g.peer(), BoxKeyBase64: identity.BoxPublicKeyBase64(g.recipient.BoxPublicKey),
	}, domain.OutgoingDM{Body: "resend me", CreatedAt: domain.TimeOf(time.Now().UTC())}, "dm", root)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.client.chatLog.Append(context.Background(), "dm", g.peer(), chatlog.Entry{
		ID: root, Sender: g.self.Address, Recipient: peer, Body: ownCopy, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	admitTestResendIntent(t, g.client.chatLog, chatlog.ResendIntent{
		Root: root, OriginalID: root, Peer: peer, ReplacementID: testUUID(0xE1), CreatedAt: time.Now().UTC(),
	})
	ref := router.recovery.resendRef(peer, root)
	router.recovery.mu.Lock()
	router.recovery.pendingResends[ref] = recoveryResend{originalID: root, peer: peer, replacementID: testUUID(0xE1)}
	router.recovery.proofs[recoveryProofKey{peer: peer, scope: root}] = recoveryProofRequest{resolutionID: "r-local", granted: true}
	router.recovery.mu.Unlock()

	router.recovery.tryResend(ref)

	router.recovery.mu.Lock()
	_, queued := router.recovery.pendingResends[ref]
	router.recovery.mu.Unlock()
	_, intact, err := g.client.chatLog.ResendIntentByRoot(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	if queued || intact {
		t.Fatalf("after the re-send joined the queue: queued=%v intent=%v, want the recovery finished", queued, intact)
	}
	if held := storedRow(t, g, testUUID(0xE1)); held.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		t.Fatalf("re-send = %s, want it waiting in the queue", held.DeliveryStatus)
	}
}

// TestLayeredSizeBoundaryThroughTheSendPath measures the boundary on the
// envelope the send path actually builds: the largest body the gate seals
// gives an envelope of exactly 65 535 bytes, which the node stores; one
// byte more is refused as too large — and not sealed classic instead,
// which would still fit.
func TestLayeredSizeBoundaryThroughTheSendPath(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	client, _ := newTestDesktopClientWithNode(t)
	client.localNode.RegisterMessageStore(client)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	trust(t, client, recipient)
	peer := domain.PeerIdentityFromWire(recipient.Address)
	to := domain.DMRecipient{Address: peer, BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey)}
	seal := func(n int) (sealedDM, error) {
		return client.dm.protection.sealDirectMessage(ctx, to, domain.OutgoingDM{
			Body: strings.Repeat("a", n), CreatedAt: domain.TimeOf(time.Now().UTC().Truncate(time.Second)),
		}, protectionTestID)
	}

	// The envelope grows with the body; the largest body that seals is the
	// boundary.
	low, high := 1, 64*1024
	for low < high {
		mid := (low + high + 1) / 2
		if _, err := seal(mid); err == nil {
			low = mid
		} else {
			high = mid - 1
		}
	}
	fits, err := seal(low)
	if err != nil || len(fits.ciphertext) != 65535 {
		t.Fatalf("largest sealed envelope = %d bytes, %v; want 65 535", len(fits.ciphertext), err)
	}
	requireLayered(t, fits.protection)
	t.Logf("the largest body that seals: %d bytes", low)
	if over, err := seal(low + 1); !errors.Is(err, directmsg.ErrEnvelopeTooLarge) || over.ciphertext != "" {
		t.Fatalf("one byte over = %d bytes, %v; want ErrEnvelopeTooLarge", len(over.ciphertext), err)
	}

	sent, err := client.SendDirectMessage(ctx, peer, domain.OutgoingDM{Body: strings.Repeat("a", low)})
	if err != nil {
		t.Fatalf("send at the boundary: %v", err)
	}
	row, err := client.chatLog.ReadLastEntry(ctx, "dm", peer)
	if err != nil || row == nil || row.ID != sent.ID || len(row.Body) != 65535 {
		t.Fatalf("stored boundary row = %+v, %v; want the 65 535-byte envelope", row, err)
	}
	if _, err := client.SendDirectMessage(ctx, peer, domain.OutgoingDM{Body: strings.Repeat("a", low+1)}); !errors.Is(err, directmsg.ErrEnvelopeTooLarge) {
		t.Fatalf("send one byte over = %v, want ErrEnvelopeTooLarge", err)
	}
	if last, err := client.chatLog.ReadLastEntry(ctx, "dm", peer); err != nil || last == nil || last.ID != sent.ID {
		t.Fatalf("the refused message was stored: %+v %v", last, err)
	}
}

// The dm-v2 QA branch seals the classic layer alone, so a send through it
// to a contact the post-quantum layer is required for is refused before
// anything is sealed or stored.
func TestClassicOnlyBranchIsRefusedForARequiredContact(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	client, _ := newTestDesktopClientWithNode(t)
	client.localNode.RegisterMessageStore(client)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	trust(t, client, recipient)
	peer := domain.PeerIdentityFromWire(recipient.Address)
	client.dm.dmV2SendTTL = time.Minute

	if _, err := client.SendDirectMessage(ctx, peer, domain.OutgoingDM{Body: "classic only"}); !errors.Is(err, ErrClassicRefusedForRequiredLayer) {
		t.Fatalf("classic-only send to a required contact = %v, want ErrClassicRefusedForRequiredLayer", err)
	}
	if row, err := client.chatLog.ReadLastEntry(ctx, "dm", peer); err != nil || row != nil {
		t.Fatalf("a refused message was stored: %+v %v", row, err)
	}
}

func TestMainnetPendingRowsKeepLegacyReadDomain(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	g.resolver.EXPECT().EnsureLayerKey(mock.Anything, mock.Anything).Return(domain.LayerKeyResult{}, node.ErrLayerKeyRecordUnknown).Maybe()
	router := newRouterForTest(t, g.client, DMRouterOpts{EventBus: ebus.New()})
	if err := router.SendMessageAsync(g.peer(), domain.OutgoingDM{Body: "waiting"}); err != nil {
		t.Fatal(err)
	}
	entry := awaitPendingRows(t, g, 1)[0]
	dm := g.client.dm
	row, err := dm.openPendingRow(entry)
	if err != nil || row.text.Body != "waiting" || !strings.HasPrefix(entry.Body, mainnetPendingPrefix) {
		t.Fatalf("new pending row: %v", err)
	}
	legacy, err := dm.id.SealPending(identity.PendingMessage{
		Network: domain.LegacyMainnetID, Recipient: row.to, ID: domain.MessageID(entry.ID),
		CreatedAt: row.createdAt, Decision: row.decision,
	}, []byte(`{"body":"before upgrade","require_layer":true}`))
	if err != nil {
		t.Fatal(err)
	}
	old := entry
	old.Body = string(legacy)
	recovered, err := dm.openPendingRow(old)
	if err != nil || recovered.text.Body != "before upgrade" || !recovered.text.RequireLayer {
		t.Fatalf("legacy pending row lost its text or protection requirement: %v", err)
	}
	entry.Body = identity.PendingSealPrefix + strings.TrimPrefix(entry.Body, mainnetPendingPrefix)
	old.Body = mainnetPendingPrefix + strings.TrimPrefix(old.Body, identity.PendingSealPrefix)
	for _, swapped := range []chatlog.Entry{old, entry} {
		if _, err := dm.openPendingRow(swapped); !errors.Is(err, identity.ErrPendingOpenFailed) {
			t.Fatalf("relabelled pending row: %v", err)
		}
	}
}
