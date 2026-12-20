package service

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layerNoticeNetwork is the network the node harness binds its reader to.
const layerNoticeNetwork = domain.NetworkID(domain.MainnetID)

func layerKeyOfForTest(t *testing.T, owner *identity.Identity) domain.LayerPublicKey {
	t.Helper()
	key, err := owner.LayerEncapsulationKey(layerNoticeNetwork, domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// sealLayeredForServiceTest seals a profile-1 message from author to
// recipient. recipientBoxKey is the box key the inner layer is sealed to:
// the recipient's own, or a key it no longer holds.
func sealLayeredForServiceTest(t *testing.T, author, recipient *identity.Identity, recipientBoxKey, id, body string) string {
	t.Helper()
	sealed, err := directmsg.EncryptLayeredForMessage(author, domain.DMRecipient{
		Address:      domain.PeerIdentityFromWire(recipient.Address),
		BoxKeyBase64: recipientBoxKey,
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC().Truncate(time.Second)), Body: body}, directmsg.LayeredMessageOpts{
		Network: layerNoticeNetwork, MessageID: domain.MessageID(id),
		RecipientLayerKey: layerKeyOfForTest(t, recipient), AuthorLayerKey: layerKeyOfForTest(t, author),
	})
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func importContactForTest(t *testing.T, into *DesktopClient, of *identity.Identity) {
	t.Helper()
	reply, err := into.rpc.LocalRequestFrame(protocol.Frame{
		Type: "import_contacts",
		Contacts: []protocol.ContactFrame{{
			Address: of.Address,
			PubKey:  identity.PublicKeyBase64(of.PublicKey),
			BoxKey:  identity.BoxPublicKeyBase64(of.BoxPublicKey),
			BoxSig:  identity.SignBoxKeyBinding(of),
		}},
	})
	if err != nil || reply.Type != "contacts_imported" {
		t.Fatalf("import contact: %v %v", reply.Type, err)
	}
}

func appendRowForTest(t *testing.T, store *chatlog.Store, self domain.PeerIdentity, id, sender, recipient, body string) {
	t.Helper()
	if err := store.Append(context.Background(), "dm", self, chatlog.Entry{
		ID: id, Sender: sender, Recipient: recipient, Body: body, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatalf("append %s: %v", id, err)
	}
}

// TestUnreadableRowsRecordTheirLayerOutcome: every path of this build that
// flags a row unreadable — the live arrival and the history read — stores
// the outcome its reader learned, and the decrypt_failed notice copies it:
// outer_opened for a profile-1 row, not_layered for a classic one.
func TestUnreadableRowsRecordTheirLayerOutcome(t *testing.T) {
	t.Parallel()
	routerB, clientB, idB := newRecoveryRouter(t)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, clientB, author)
	selfB := domain.PeerIdentityFromWire(idB.Address)
	staleBox := throwawayBoxKey(t)

	classicID, layeredLiveID, layeredHistoryID := testUUID(0xC1), testUUID(0xC2), testUUID(0xC3)
	classic, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{Address: selfB, BoxKeyBase64: staleBox}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic"})
	if err != nil {
		t.Fatal(err)
	}
	layeredLive := sealLayeredForServiceTest(t, author, idB, staleBox, layeredLiveID, "layered, live")
	layeredHistory := sealLayeredForServiceTest(t, author, idB, staleBox, layeredHistoryID, "layered, history")
	for id, body := range map[string]string{classicID: classic, layeredLiveID: layeredLive, layeredHistoryID: layeredHistory} {
		appendRowForTest(t, clientB.chatLog, selfB, id, author.Address, idB.Address, body)
	}

	for id, body := range map[string]string{classicID: classic, layeredLiveID: layeredLive} {
		if msg := clientB.dm.DecryptIncomingMessage(context.Background(), protocol.LocalChangeEvent{
			Type: protocol.LocalChangeNewMessage, Topic: "dm", MessageID: id, Sender: author.Address, Recipient: idB.Address,
			Body: body, CreatedAt: time.Now().UTC().Format(time.RFC3339),
		}); msg != nil {
			t.Fatalf("test setup: %s decrypted", id)
		}
	}
	history := decryptDirectMessagesWithOpener(idB, clientB.dm.applicationOpener(),
		map[string]Contact{author.Address: {PubKey: identity.PublicKeyBase64(author.PublicKey)}},
		[]MessageRecord{{ID: layeredHistoryID, Timestamp: time.Now().UTC(), Sender: author.Address, Recipient: idB.Address, Body: layeredHistory}},
		nil, nil, routerB.recovery.Report, nil)
	if len(history) != 0 {
		t.Fatalf("test setup: history decrypted %+v", history)
	}

	want := map[string]domain.LayerOpenOutcome{
		classicID:        domain.LayerOpenNotLayered,
		layeredLiveID:    domain.LayerOpenOuterOpened,
		layeredHistoryID: domain.LayerOpenOuterOpened,
	}
	flagged, err := clientB.chatLog.DecryptFailedEntries(context.Background(), author.Address, idB.Address, 10)
	if err != nil || len(flagged) != len(want) {
		t.Fatalf("flagged rows = %d, %v; want %d", len(flagged), err, len(want))
	}
	for _, entry := range flagged {
		stored, ok, err := chatlog.LayerOpenOutcomeFromMetadata(entry.Metadata)
		if err != nil || !ok || stored != want[entry.ID] {
			t.Fatalf("%s: stored outcome = %s (%v, %v); want %s", entry.ID, stored, ok, err, want[entry.ID])
		}
		notice, err := routerB.recovery.decryptFailedNoticeFor(entry)
		if err != nil || notice.MessageID != domain.MessageID(entry.ID) || notice.LayerOutcome != want[entry.ID] {
			t.Fatalf("%s: notice = %+v, %v; want outcome %s", entry.ID, notice, err, want[entry.ID])
		}
	}
}

// TestNoticeOfARowFlaggedByAnOlderBuild: a row flagged before the outcome
// was stored still gets an explicit outcome in the notice when the row
// itself shows it — a classic envelope has no layer — and no notice at all
// when it does not.
func TestNoticeOfARowFlaggedByAnOlderBuild(t *testing.T) {
	t.Parallel()
	router, client, id := newRecoveryRouter(t)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, client, author)
	self := domain.PeerIdentityFromWire(id.Address)
	staleBox := throwawayBoxKey(t)
	classic, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{Address: self, BoxKeyBase64: staleBox}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "old flag"})
	if err != nil {
		t.Fatal(err)
	}
	layered := sealLayeredForServiceTest(t, author, id, staleBox, testUUID(0xC5), "old flag, layered")
	legacyFlag := `{"decrypt_failed":true,"decrypt_state":"pending_notice"}`

	notice, err := router.recovery.decryptFailedNoticeFor(chatlog.Entry{ID: testUUID(0xC4), Sender: author.Address, Recipient: id.Address, Body: classic, Metadata: legacyFlag})
	if err != nil || notice.LayerOutcome != domain.LayerOpenNotLayered {
		t.Fatalf("classic row flagged by an older build: notice = %+v, %v; want not_layered", notice, err)
	}
	if notice, err := router.recovery.decryptFailedNoticeFor(chatlog.Entry{ID: testUUID(0xC5), Sender: author.Address, Recipient: id.Address, Body: layered, Metadata: legacyFlag}); err == nil {
		t.Fatalf("layered row flagged by an older build: notice = %+v; its outcome was never observed", notice)
	}
}

// TestDecryptFailedNeverResendsALayeredOriginalAsClassic: a message sent in
// two layers is never re-sent classic, whatever the notice says. The
// notice is refused at admission (no durable intent, no queued resend),
// and a task that reached the queue anyway retires without a send. A
// classic original is admitted as before.
func TestDecryptFailedNeverResendsALayeredOriginalAsClassic(t *testing.T) {
	t.Parallel()
	router, client, id := newRecoveryRouter(t)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	self := domain.PeerIdentityFromWire(id.Address)
	layeredID, classicID := testUUID(0xE1), testUUID(0xE2)
	appendRowForTest(t, client.chatLog, self, layeredID, id.Address, recipient.Address,
		sealLayeredForServiceTest(t, id, recipient, identity.BoxPublicKeyBase64(recipient.BoxPublicKey), layeredID, "two layers"))
	classic, err := directmsg.EncryptForParticipants(id, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic"})
	if err != nil {
		t.Fatal(err)
	}
	appendRowForTest(t, client.chatLog, self, classicID, id.Address, recipient.Address, classic)

	notice := func(rowID string, outcome domain.LayerOpenOutcome) string {
		t.Helper()
		if outcome == domain.LayerOpenAbsent {
			return `{"message_id":"` + rowID + `"}`
		}
		payload, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(rowID), LayerOutcome: outcome})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	intent := func(rowID string) bool {
		t.Helper()
		_, intact, err := client.chatLog.ResendIntentByRoot(context.Background(), rowID)
		if err != nil {
			t.Fatal(err)
		}
		return intact
	}

	// outer_opened is answered under the layer
	// (TestOuterOpenedNoticeIsAnsweredUnderBothLayers); any other outcome
	// names a recipient that could not read a layered re-send either.
	for _, outcome := range []domain.LayerOpenOutcome{domain.LayerOpenAbsent, domain.LayerOpenNotLayered} {
		router.handleInboundDecryptFailed(recipient.Address, notice(layeredID, outcome))
		router.recovery.pass(context.Background())
		if intent(layeredID) {
			t.Fatalf("decrypt_failed (%s) admitted a re-send of a layered original", outcome)
		}
	}
	router.handleInboundDecryptFailed(recipient.Address, notice(classicID, domain.LayerOpenNotLayered))
	if !intent(classicID) {
		t.Fatal("a classic original was not admitted for a re-send")
	}

	admitTestResendIntent(t, client.chatLog, chatlog.ResendIntent{
		Root: layeredID, OriginalID: layeredID, Peer: recipient.Address,
		ReplacementID: testUUID(0xE3), CreatedAt: time.Now().UTC(),
	})
	ref := router.recovery.resendRef(recipient.Address, layeredID)
	proof := recoveryProofKey{peer: recipient.Address, scope: layeredID}
	router.recovery.mu.Lock()
	router.recovery.pendingResends[ref] = recoveryResend{originalID: layeredID, peer: recipient.Address, replacementID: testUUID(0xE3)}
	router.recovery.proofs[proof] = recoveryProofRequest{resolutionID: "r-layered", granted: true}
	router.recovery.mu.Unlock()

	router.recovery.tryResend(ref)

	replacement, found, err := client.chatLog.EntryByRef(context.Background(), domain.MessageRef{Topic: "dm", ID: testUUID(0xE3), Sender: id.Address, Recipient: recipient.Address})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return
	}
	if replacement.DeliveryStatus == domain.DeliveryStatusAwaitingKey {
		return
	}
	inspection, err := directmsg.InspectEnvelope(id.Address, identity.PublicKeyBase64(id.PublicKey), recipient.Address, replacement.Body)
	if err != nil || inspection.Protection.IsClassic() {
		t.Fatalf("the re-send of a layered original went out as %v (%v)", inspection.Protection, err)
	}
}

// layerRejectionFixture is an author with three rows towards one recipient:
// its own layered message, its own classic message, and a message it
// received from the recipient.
type layerRejectionFixture struct {
	router                        *DMRouter
	client                        *DesktopClient
	author, recipient, stranger   *identity.Identity
	layeredID, classicID, inboxID string
	layeredFP, classicFP          domain.EnvelopeFingerprint
}

func newLayerRejectionFixture(t *testing.T) layerRejectionFixture {
	t.Helper()
	router, client, author := newRecoveryRouter(t)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, client, recipient)
	importContactForTest(t, client, stranger)
	self := domain.PeerIdentityFromWire(author.Address)
	f := layerRejectionFixture{router: router, client: client, author: author, recipient: recipient, stranger: stranger,
		layeredID: testUUID(0xF1), classicID: testUUID(0xF2), inboxID: testUUID(0xF3)}
	recipientBox := identity.BoxPublicKeyBase64(recipient.BoxPublicKey)
	layered := sealLayeredForServiceTest(t, author, recipient, recipientBox, f.layeredID, "refused by the recipient")
	classic, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: recipientBox}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic"})
	if err != nil {
		t.Fatal(err)
	}
	inbox, err := directmsg.EncryptForParticipants(recipient, domain.DMRecipient{Address: self, BoxKeyBase64: identity.BoxPublicKeyBase64(author.BoxPublicKey)}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "inbox"})
	if err != nil {
		t.Fatal(err)
	}
	appendRowForTest(t, client.chatLog, self, f.layeredID, author.Address, recipient.Address, layered)
	appendRowForTest(t, client.chatLog, self, f.classicID, author.Address, recipient.Address, classic)
	appendRowForTest(t, client.chatLog, self, f.inboxID, recipient.Address, author.Address, inbox)
	authorKey := identity.PublicKeyBase64(author.PublicKey)
	for body, fp := range map[string]*domain.EnvelopeFingerprint{layered: &f.layeredFP, classic: &f.classicFP} {
		inspection, err := directmsg.InspectEnvelope(author.Address, authorKey, recipient.Address, body)
		if err != nil {
			t.Fatal(err)
		}
		*fp = inspection.Fingerprint
	}
	return f
}

func layerRejectedPayloadForTest(t *testing.T, id string, fp domain.EnvelopeFingerprint) string {
	t.Helper()
	payload, err := domain.MarshalLayerRejectedPayload(domain.LayerRejectedPayload{MessageID: domain.MessageID(id), Fingerprint: fp})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// TestLayerRejectedAcceptedOnlyForTheExactEnvelope: the author accepts a
// layer_rejected only from the recipient of its own layered message and
// only for the envelope it stored under that id. A notice from anybody
// else, about another envelope, about a message it received, about a
// classic message or about nothing is refused.
func TestLayerRejectedAcceptedOnlyForTheExactEnvelope(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	recipient := domain.PeerIdentityFromWire(f.recipient.Address)
	foreignFP := f.layeredFP
	foreignFP[0] ^= 0xFF

	refused := map[string]struct {
		sender  domain.PeerIdentity
		payload string
	}{
		"from somebody who is not the recipient": {domain.PeerIdentityFromWire(f.stranger.Address), layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP)},
		"about another envelope under the id":    {recipient, layerRejectedPayloadForTest(t, f.layeredID, foreignFP)},
		"about a message the author received":    {recipient, layerRejectedPayloadForTest(t, f.inboxID, f.layeredFP)},
		"about a classic message":                {recipient, layerRejectedPayloadForTest(t, f.classicID, f.classicFP)},
		"about an unknown id":                    {recipient, layerRejectedPayloadForTest(t, testUUID(0xFE), f.layeredFP)},
		"malformed":                              {recipient, `{"message_id":"` + f.layeredID + `"}`},
	}
	for name, tc := range refused {
		acceptedBefore, refusedBefore := layerRejectionCountsForTest(f.router)
		f.router.handleInboundLayerRejected(tc.sender, tc.payload)
		acceptedAfter, refusedAfter := layerRejectionCountsForTest(f.router)
		if acceptedAfter != acceptedBefore || refusedAfter != refusedBefore+1 {
			t.Fatalf("%s: accepted %d -> %d, refused %d -> %d; want one more refusal", name, acceptedBefore, acceptedAfter, refusedBefore, refusedAfter)
		}
	}

	f.router.handleInboundLayerRejected(recipient, layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP))
	if accepted, refusedCount := layerRejectionCountsForTest(f.router); accepted != 1 || refusedCount != uint64(len(refused)) {
		t.Fatalf("after the genuine notice: %d accepted, %d refused; want 1 accepted, %d refused", accepted, refusedCount, len(refused))
	}
}

// layerRejectionCountsForTest reads the author's notice counters.
func layerRejectionCountsForTest(r *DMRouter) (accepted, refused uint64) {
	return r.layerRejections.accepted.Load(), r.layerRejections.refused.Load()
}

// controlEventForTest is the control DM the node hands the application:
// sealed by sender for the author, on the control topic.
func controlEventForTest(t *testing.T, sender, author *identity.Identity, command domain.DMCommand, payload string) protocol.LocalChangeEvent {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	body, err := directmsg.EncryptForMessage(sender, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(author.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(author.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Command: command, CommandData: payload}, protocol.TopicControlDM, string(id))
	if err != nil {
		t.Fatal(err)
	}
	return protocol.LocalChangeEvent{
		Type: protocol.LocalChangeNewControlMessage, Topic: protocol.TopicControlDM, MessageID: string(id),
		Sender: sender.Address, Recipient: author.Address, Body: body, CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}
}

// TestControlDispatchOfLayerRejected: the control dispatcher routes the
// command to its handler, and a command this build does not know is
// dropped before any handler runs — which is what a build that predates
// layer_rejected does with it.
func TestControlDispatchOfLayerRejected(t *testing.T) {
	t.Parallel()
	f := newLayerRejectionFixture(t)
	f.router.onControlMessage(controlEventForTest(t, f.recipient, f.author, "layer_rejected_v2",
		layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP)))
	if accepted, refused := layerRejectionCountsForTest(f.router); accepted != 0 || refused != 0 {
		t.Fatalf("an unknown command reached a handler: %d accepted, %d refused", accepted, refused)
	}
	f.router.onControlMessage(controlEventForTest(t, f.recipient, f.author, domain.DMCommandLayerRejected,
		layerRejectedPayloadForTest(t, f.layeredID, f.layeredFP)))
	if accepted, _ := layerRejectionCountsForTest(f.router); accepted != 1 {
		t.Fatalf("layer_rejected was not dispatched: %d accepted", accepted)
	}
}

// flaggedRowForTest appends a row that is already flagged unreadable, with
// the given layer outcome recorded or, for outcome "", without one — the
// shape a build that predates the stored outcome left behind.
func flaggedRowForTest(t *testing.T, store *chatlog.Store, self domain.PeerIdentity, id, sender, body string, createdAt time.Time, outcome string) {
	t.Helper()
	metadata := `{"decrypt_failed":true,"decrypt_state":"pending_notice"}`
	if outcome != "" {
		metadata = `{"decrypt_failed":true,"decrypt_state":"pending_notice","layer_open_outcome":"` + outcome + `"}`
	}
	if err := store.Append(context.Background(), "dm", self, chatlog.Entry{
		ID: id, Sender: sender, Recipient: self.String(), Body: body,
		CreatedAt: createdAt.UTC().Format(time.RFC3339Nano), Metadata: metadata,
	}); err != nil {
		t.Fatalf("append %s: %v", id, err)
	}
}

// openRecoveryJobForTest opens the receiver-side job of peer and returns
// it as the scheduler would hand it over.
func openRecoveryJobForTest(t *testing.T, store *chatlog.Store, peer string) chatlog.RecoveryJob {
	t.Helper()
	now := time.Now().UTC()
	if err := store.UpsertRecoveryJob(context.Background(), peer, now, now.Add(time.Hour)); err != nil {
		t.Fatalf("open job: %v", err)
	}
	jobs, err := store.RecoveryJobs(context.Background())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %v, %v", jobs, err)
	}
	return jobs[0]
}

func grantJobProofForTest(router *DMRouter, peer string) {
	router.recovery.mu.Lock()
	router.recovery.proofs[recoveryProofKey{peer: peer, scope: recoveryProofScopeJob}] = recoveryProofRequest{resolutionID: "r-granted", granted: true}
	router.recovery.mu.Unlock()
}

func jobProofArmedForTest(router *DMRouter, peer string) bool {
	router.recovery.mu.Lock()
	defer router.recovery.mu.Unlock()
	_, armed := router.recovery.proofs[recoveryProofKey{peer: peer, scope: recoveryProofScopeJob}]
	return armed
}

// TestNoticeSkipsARowWhoseOutcomeWasNeverObserved: an oldest flagged row
// whose outcome nobody observed gets no notice, and does not stop the
// notice a younger row with a known outcome is owed.
func TestNoticeSkipsARowWhoseOutcomeWasNeverObserved(t *testing.T) {
	t.Parallel()
	router, client, id := newRecoveryRouter(t)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, client, author)
	self := domain.PeerIdentityFromWire(id.Address)
	staleBox := throwawayBoxKey(t)
	classic, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{Address: self, BoxKeyBase64: staleBox}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic"})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(-time.Minute)
	flaggedRowForTest(t, client.chatLog, self, testUUID(0xD1), author.Address, sealLayeredForServiceTest(t, author, id, staleBox, testUUID(0xD1), "never observed"), at, "")
	flaggedRowForTest(t, client.chatLog, self, testUUID(0xD2), author.Address, classic, at.Add(time.Second), "not_layered")
	job := openRecoveryJobForTest(t, client.chatLog, author.Address)
	grantJobProofForTest(router, author.Address)

	router.recovery.attemptNotice(context.Background(), client.chatLog, job)

	jobs, err := client.chatLog.RecoveryJobs(context.Background())
	if err != nil || len(jobs) != 1 || jobs[0].NoticeAttempts != 1 {
		t.Fatalf("jobs = %+v, %v; want one notice sent for the row with a known outcome", jobs, err)
	}
	if jobProofArmedForTest(router, author.Address) {
		t.Fatal("the grant was not spent on the notice")
	}
}

// TestClassicNoticeWaitsForTheLookupWhenTheSenderKeyIsUnknown: a classic
// row flagged by an older build is classified from its envelope, which
// needs the sender's key. A key this node does not know yet is what the
// job's own lookup brings, so the job asks for it and sends the notice
// once the lookup has answered — as it did before the outcome existed.
func TestClassicNoticeWaitsForTheLookupWhenTheSenderKeyIsUnknown(t *testing.T) {
	t.Parallel()
	router, client, id := newRecoveryRouter(t)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	self := domain.PeerIdentityFromWire(id.Address)
	classic, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{Address: self, BoxKeyBase64: throwawayBoxKey(t)}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "classic, older flag"})
	if err != nil {
		t.Fatal(err)
	}
	flaggedRowForTest(t, client.chatLog, self, testUUID(0xD3), author.Address, classic, time.Now(), "")
	job := openRecoveryJobForTest(t, client.chatLog, author.Address)

	router.recovery.attemptNotice(context.Background(), client.chatLog, job)
	if !jobProofArmedForTest(router, author.Address) {
		t.Fatal("a classic row with an unknown sender key did not ask for the lookup that brings the key")
	}

	importContactForTest(t, client, author)
	grantJobProofForTest(router, author.Address)
	jobs, err := client.chatLog.RecoveryJobs(context.Background())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %+v, %v", jobs, err)
	}
	router.recovery.attemptNotice(context.Background(), client.chatLog, jobs[0])

	jobs, err = client.chatLog.RecoveryJobs(context.Background())
	if err != nil || len(jobs) != 1 || jobs[0].NoticeAttempts != 1 {
		t.Fatalf("jobs = %+v, %v; want the notice sent once the lookup answered", jobs, err)
	}
}

// TestDecryptFailedAboutAV2OriginalIsNamedAsV2: a dm-v2 message is not a
// dm-v1 envelope at all, so a decrypt_failed about one is held as what it
// is — not as an envelope that failed to classify, nor as a layered one —
// and is never answered with a classic re-send, at admission or from a
// queued task. Not parallel: the package logger is swapped.
func TestDecryptFailedAboutAV2OriginalIsNamedAsV2(t *testing.T) {
	var captured bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&captured).Level(zerolog.DebugLevel)
	t.Cleanup(func() { log.Logger = restore })

	router, client, id := newRecoveryRouter(t)
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	v2ID := testUUID(0xE5)
	now := time.Now().UTC().Truncate(time.Second)
	sealed, err := directmsg.SealV2(id, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, directmsg.V2Metadata{
		V2Binding: directmsg.V2Binding{Network: string(layerNoticeNetwork), ID: v2ID, Topic: "dm",
			Flag: string(protocol.MessageFlagAnyDelete), Sender: id.Address, Recipient: recipient.Address},
		CreatedAt: now.Unix(), ExpiresAt: now.Add(time.Hour).Unix(),
	}, directmsg.PlainMessage{Body: "v2"})
	if err != nil {
		t.Fatal(err)
	}
	appendRowForTest(t, client.chatLog, domain.PeerIdentityFromWire(id.Address), v2ID, id.Address, recipient.Address, sealed)
	payload, err := domain.MarshalDecryptFailedPayload(domain.DecryptFailedPayload{MessageID: domain.MessageID(v2ID), LayerOutcome: domain.LayerOpenNotLayered})
	if err != nil {
		t.Fatal(err)
	}

	router.handleInboundDecryptFailed(recipient.Address, payload)
	if _, intact, err := client.chatLog.ResendIntentByRoot(context.Background(), v2ID); err != nil || intact {
		t.Fatalf("a dm-v2 original was admitted for a classic re-send: intact=%v err=%v", intact, err)
	}

	admitTestResendIntent(t, client.chatLog, chatlog.ResendIntent{
		Root: v2ID, OriginalID: v2ID, Peer: recipient.Address, ReplacementID: testUUID(0xE6), CreatedAt: now,
	})
	ref := router.recovery.resendRef(recipient.Address, v2ID)
	router.recovery.mu.Lock()
	router.recovery.pendingResends[ref] = recoveryResend{originalID: v2ID, peer: recipient.Address, replacementID: testUUID(0xE6)}
	router.recovery.mu.Unlock()
	router.recovery.tryResend(ref)
	if _, intact, err := client.chatLog.ResendIntentByRoot(context.Background(), v2ID); err != nil || intact {
		t.Fatalf("a queued re-send of a dm-v2 original survived: intact=%v err=%v", intact, err)
	}

	logged := captured.String()
	for _, event := range []string{"decrypt_failed_v2_original_held", "decrypt_recovery_v2_resend_retired"} {
		if !strings.Contains(logged, `"message":"`+event+`"`) {
			t.Errorf("event %s not logged", event)
		}
	}
	for _, misleading := range []string{"decrypt_recovery_original_unclassified", "decrypt_failed_layered_original_held", "decrypt_recovery_classic_resend_of_layered_refused"} {
		if strings.Contains(logged, `"message":"`+misleading+`"`) {
			t.Errorf("a dm-v2 original was logged as %s", misleading)
		}
	}
}

// TestRowsOwedNoNoticeAreNotAWarning: an lp1. row an older build flagged
// without an outcome is readable to this build and is owed no notice; the
// job keeps it until the deadline because chatlog has no way to unflag a
// row short of a replacement. That is the expected course for every such
// row, once per pass, so it must not read as a warning. Not parallel: the
// package logger is swapped.
func TestRowsOwedNoNoticeAreNotAWarning(t *testing.T) {
	var captured bytes.Buffer
	restore := log.Logger
	log.Logger = zerolog.New(&captured).Level(zerolog.DebugLevel)
	t.Cleanup(func() { log.Logger = restore })

	router, client, id := newRecoveryRouter(t)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	importContactForTest(t, client, author)
	self := domain.PeerIdentityFromWire(id.Address)
	box := identity.BoxPublicKeyBase64(id.BoxPublicKey)
	flaggedRowForTest(t, client.chatLog, self, testUUID(0xD7), author.Address,
		sealLayeredForServiceTest(t, author, id, box, testUUID(0xD7), "flagged by an older build"), time.Now().Add(-time.Minute), "")
	job := openRecoveryJobForTest(t, client.chatLog, author.Address)
	grantJobProofForTest(router, author.Address)

	router.recovery.attemptNotice(context.Background(), client.chatLog, job)

	var entry string
	for _, line := range strings.Split(captured.String(), "\n") {
		if strings.Contains(line, `"message":"decrypt_recovery_no_notice_owed"`) {
			entry = line
		}
	}
	if entry == "" {
		t.Fatal("the pass did not record that no notice is owed")
	}
	if !strings.Contains(entry, `"level":"debug"`) {
		t.Errorf("a row owed no notice was logged above debug: %s", entry)
	}
}
