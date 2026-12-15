package node

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

// stepClockForTest is a clock a test moves by hand.
type stepClockForTest struct{ now time.Time }

func (c *stepClockForTest) read() time.Time { return c.now }

func fingerprintForTest(n byte) domain.EnvelopeFingerprint {
	var fp domain.EnvelopeFingerprint
	fp[0], fp[31] = n, 1
	return fp
}

func refusalForTest(n byte, id string) envelopeRefusal {
	return envelopeRefusal{fingerprint: fingerprintForTest(n), messageID: domain.MessageID(id)}
}

// TestRejectedEnvelopesRememberWithinTheirTTL: on the component's own
// clock, a repeat inside the TTL is not a new refusal, and is told again
// under the same id only after the renotice interval; after the TTL the
// same envelope is a new refusal; a different fingerprint is a different
// envelope.
func TestRejectedEnvelopesRememberWithinTheirTTL(t *testing.T) {
	t.Parallel()
	clock := &stepClockForTest{now: time.Unix(1_800_000_000, 0)}
	rejections := newLayerRejections(clock.read)
	author := domain.PeerIdentityFromWire(fmt.Sprintf("%040x", 7))
	refusal := refusalForTest(1, "id-1")
	if !rejections.rememberRefusal(refusal.fingerprint) || !rejections.grantNotice(author, refusal) {
		t.Fatal("first refusal was not new and told")
	}
	if rejections.rememberRefusal(refusal.fingerprint) || rejections.grantNotice(author, refusal) {
		t.Fatal("an immediate repeat was new or told again")
	}
	clock.now = clock.now.Add(layerRejectionRenotice)
	if rejections.rememberRefusal(refusal.fingerprint) || !rejections.grantNotice(author, refusal) {
		t.Fatal("a repeat after the renotice interval was new, or not told again")
	}
	other := refusal
	other.fingerprint[5] ^= 0xFF
	if !rejections.rememberRefusal(other.fingerprint) {
		t.Fatal("another envelope under the same id was taken for the refused one")
	}
	clock.now = clock.now.Add(rejectedEnvelopeTTL)
	if !rejections.rememberRefusal(refusal.fingerprint) {
		t.Fatal("an expired refusal was not classified again as new")
	}
}

// TestRejectedEnvelopesAreBounded: the set never holds more than its
// capacity, the oldest refusal leaves first, and an envelope remembers at
// most maxNoticedIDsPerEnvelope ids, the oldest leaving first.
func TestRejectedEnvelopesAreBounded(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_800_000_000, 0)
	set := newRejectedEnvelopes()
	first := fingerprintForTest(0xFF)
	set.remember(first, now)
	for i := 0; i < maxRejectedEnvelopes; i++ {
		var fp domain.EnvelopeFingerprint
		fp[0], fp[1], fp[31] = byte(i), byte(i>>8), 2
		set.remember(fp, now)
	}
	if set.order.Len() != maxRejectedEnvelopes || len(set.index) != maxRejectedEnvelopes {
		t.Fatalf("set holds %d/%d, want %d", set.order.Len(), len(set.index), maxRejectedEnvelopes)
	}
	if _, isNew := set.remember(first, now); !isNew {
		t.Fatal("the oldest refusal was not the one evicted")
	}

	envelope := &refusedEnvelope{fingerprint: first, refusedAt: now}
	for i := 0; i <= maxNoticedIDsPerEnvelope; i++ {
		envelope.noteNotice(domain.MessageID(fmt.Sprintf("id-%d", i)), now)
	}
	if len(envelope.noticed) != maxNoticedIDsPerEnvelope || envelope.noticedRecently("id-0", now) || !envelope.noticedRecently(domain.MessageID(fmt.Sprintf("id-%d", maxNoticedIDsPerEnvelope)), now) {
		t.Fatalf("noticed ids = %+v, want the %d newest", envelope.noticed, maxNoticedIDsPerEnvelope)
	}
}

// TestLayerRejectionBudget: a first notice spends the author's bucket — a
// burst and then the refill rate — and the shared one; a later notice
// spends the shared one alone; all notices together stay under the global
// cap; a full map of authors refuses a new one until a bucket has refilled
// completely.
func TestLayerRejectionBudget(t *testing.T) {
	t.Parallel()
	start := time.Unix(1_800_000_000, 0)
	author := func(n int) domain.PeerIdentity {
		return domain.PeerIdentityFromWire(fmt.Sprintf("%040x", n))
	}

	budget := newLayerRejectionBudget(start)
	for i := 0; i < int(layerRejectionAuthorPolicy.burst); i++ {
		if !budget.takeFirstNotice(author(1), start) {
			t.Fatalf("notice %d of the burst refused", i)
		}
	}
	if budget.takeFirstNotice(author(1), start) {
		t.Fatal("the author's budget did not run out after its burst")
	}
	if !budget.takeLaterNotice(start) {
		t.Fatal("a later notice was charged to the spent author bucket")
	}
	if !budget.takeFirstNotice(author(1), start.Add(time.Minute)) {
		t.Fatal("the author's budget did not refill")
	}

	global := newLayerRejectionBudget(start)
	sent := 0
	for i := 0; i < 1000; i++ {
		if global.takeFirstNotice(author(100+i), start) {
			sent++
		}
		if global.takeLaterNotice(start) {
			sent++
		}
	}
	if sent != int(layerRejectionGlobalPolicy.burst) {
		t.Fatalf("notices at once = %d, want the global burst %v", sent, layerRejectionGlobalPolicy.burst)
	}

	// A map full of authors that have spent their budget.
	crowded := newLayerRejectionBudget(start)
	for i := 0; i < maxLayerRejectionAuthors; i++ {
		crowded.authors.buckets[author(i)] = &tokenBucket{lastRefill: start}
	}
	if crowded.takeFirstNotice(author(maxLayerRejectionAuthors+1), start) || crowded.authors.len() > maxLayerRejectionAuthors {
		t.Fatalf("a full map admitted a new author: %d buckets", crowded.authors.len())
	}
	if !crowded.takeFirstNotice(author(maxLayerRejectionAuthors+1), start.Add(time.Hour)) || crowded.authors.len() > maxLayerRejectionAuthors {
		t.Fatalf("refilled buckets were not forgotten for a new author: %d buckets", crowded.authors.len())
	}
}

// sentControlDMsForTest records the control DMs the node hands to its send
// path, answering each as the local path does on success.
type sentControlDMsForTest struct {
	mu     sync.Mutex
	frames []protocol.Frame
}

func captureControlDMsForTest(t *testing.T, svc *Service) *sentControlDMsForTest {
	t.Helper()
	sent := &sentControlDMsForTest{}
	submitter := NewMockcontrolDMSubmitter(t)
	submitter.EXPECT().submitControlDM(mock.Anything).RunAndReturn(func(frame protocol.Frame) protocol.Frame {
		sent.mu.Lock()
		sent.frames = append(sent.frames, frame)
		sent.mu.Unlock()
		return protocol.Frame{Type: "message_stored", Topic: frame.Topic, ID: frame.ID}
	}).Maybe()
	svc.controlDMs = submitter
	return sent
}

// notices opens the layer_rejected control DMs sent to author with the
// author's keys.
func (c *sentControlDMsForTest) notices(t *testing.T, svc *Service, author *identity.Identity) ([]domain.LayerRejectedPayload, []protocol.Frame) {
	t.Helper()
	// The notices are sent by background jobs; wait for them to land.
	svc.WaitBackground()
	c.mu.Lock()
	frames := append([]protocol.Frame(nil), c.frames...)
	c.mu.Unlock()
	var notices []domain.LayerRejectedPayload
	var sent []protocol.Frame
	for _, frame := range frames {
		if frame.Type != "send_control_message" || frame.Topic != protocol.TopicControlDM || frame.Recipient != author.Address || frame.Address != svc.Address() {
			t.Fatalf("control DM frame = %+v; want send_control_message from this node to the author", frame)
		}
		plain, err := directmsg.DecryptForMessage(author, domain.MessageRef{Topic: frame.Topic, ID: frame.ID, Sender: frame.Address, Recipient: frame.Recipient},
			identity.PublicKeyBase64(svc.identity.PublicKey), frame.Body)
		if err != nil {
			t.Fatalf("open control DM: %v", err)
		}
		if domain.DMCommand(plain.Command) != domain.DMCommandLayerRejected {
			t.Fatalf("control DM command = %q", plain.Command)
		}
		notice, err := domain.UnmarshalLayerRejectedPayload(plain.CommandData)
		if err != nil {
			t.Fatal(err)
		}
		notices = append(notices, notice)
		sent = append(sent, frame)
	}
	return notices, sent
}

// TestRefusedLayeredEnvelopeNotifiesItsAuthor: the final refusal of an
// envelope addressed to this node sends its author layer_rejected naming
// the message and the envelope's fingerprint. A repeat of the same envelope
// is not counted again, and is told again under the same id only after the
// renotice interval; the notice carries no secret of this node.
func TestRefusedLayeredEnvelopeNotifiesItsAuthor(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	clock := &stepClockForTest{now: time.Unix(1_800_000_000, 0)}
	svc.layerRejections = newLayerRejections(clock.read)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	sent := captureControlDMsForTest(t, svc)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Truncate(time.Second)
	refused, fingerprint := refusedEnvelopeForTest(t, svc, author, id, createdAt)

	arriveRefusedForTest(t, svc, author, id, createdAt, refused)
	notices, frames := sent.notices(t, svc, author)
	want := domain.LayerRejectedPayload{MessageID: domain.MessageID(id), Fingerprint: fingerprint}
	if len(notices) != 1 || notices[0] != want {
		t.Fatalf("notices after the refusal = %+v, want [%+v]", notices, want)
	}

	for i := 0; i < 5; i++ {
		arriveRefusedForTest(t, svc, author, id, createdAt, refused)
	}
	if got := svc.keyHygieneStats().RefusedLayeredEnvelopes; got != 1 {
		t.Fatalf("refused_layered_envelopes after repeats = %d, want 1", got)
	}
	if notices, _ := sent.notices(t, svc, author); len(notices) != 1 {
		t.Fatalf("notices after repeats inside the renotice interval = %d, want 1", len(notices))
	}
	clock.now = clock.now.Add(layerRejectionRenotice)
	arriveRefusedForTest(t, svc, author, id, createdAt, refused)
	if notices, _ := sent.notices(t, svc, author); len(notices) != 2 || notices[1] != want {
		t.Fatalf("notices after the renotice interval = %+v, want a second %+v", notices, want)
	}

	secrets := nodeSecretsForTest(t, svc)
	if _, found := secrets.Find(fmt.Sprintf("%d", svc.identity.PrivateKey.Seed())); !found {
		t.Fatal("the scanner does not recognise the node's seed")
	}
	for _, frame := range frames {
		line, err := protocol.MarshalFrameLineBytes(frame)
		if err != nil {
			t.Fatal(err)
		}
		secrets.AssertAbsent(t, "layer_rejected frame", string(line))
		secrets.AssertValueAbsent(t, "layer_rejected frame", frame)
	}
}

// TestNoLayerRejectionWhereNoneIsOwed: a refusal is never answered for a
// control DM, and nothing but a final refusal of a layered envelope
// addressed to this node is answered at all — a message it accepts gets
// no notice.
func TestNoLayerRejectionWhereNoneIsOwed(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	sent := captureControlDMsForTest(t, svc)
	createdAt := time.Now().UTC().Truncate(time.Second)

	controlID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	controlRef := domain.MessageRef{Topic: protocol.TopicControlDM, ID: string(controlID), Sender: author.Address, Recipient: svc.Address()}
	controlBody := mixedPrefixEnvelopeForTest(t, author, svc.identity, sealLayeredDMForTest(t, author, svc.identity,
		domain.MessageRef{Topic: "dm", ID: controlRef.ID, Sender: controlRef.Sender, Recipient: controlRef.Recipient}, "control", createdAt))
	svc.storeIncomingMessage(t.Context(), incomingMessage{
		ID: controlID, Topic: controlRef.Topic, Sender: controlRef.Sender, Recipient: controlRef.Recipient,
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Body: controlBody,
	}, true)

	acceptedID, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	acceptedRef := domain.MessageRef{Topic: "dm", ID: string(acceptedID), Sender: author.Address, Recipient: svc.Address()}
	if stored, _, errCode := svc.storeIncomingMessage(t.Context(), incomingMessage{
		ID: acceptedID, Topic: acceptedRef.Topic, Sender: acceptedRef.Sender, Recipient: acceptedRef.Recipient,
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt,
		Body: sealLayeredDMForTest(t, author, svc.identity, acceptedRef, "accepted", createdAt),
	}, true); !stored || errCode != "" {
		t.Fatalf("layered message: stored=%v errCode=%q", stored, errCode)
	}

	if notices, _ := sent.notices(t, svc, author); len(notices) != 0 {
		t.Fatalf("notices = %+v, want none", notices)
	}
}

// refusedEnvelopeForTest is a layered envelope from author to svc that the
// classifier refuses for good, sealed under id, with its fingerprint.
func refusedEnvelopeForTest(t *testing.T, svc *Service, author *identity.Identity, id protocol.MessageID, createdAt time.Time) (string, domain.EnvelopeFingerprint) {
	t.Helper()
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address, Recipient: svc.Address()}
	body := mixedPrefixEnvelopeForTest(t, author, svc.identity, sealLayeredDMForTest(t, author, svc.identity, ref, "refused "+string(id), createdAt))
	inspection, err := directmsg.InspectEnvelope(author.Address, identity.PublicKeyBase64(author.PublicKey), svc.Address(), body)
	if err == nil || inspection.Fingerprint.IsZero() {
		t.Fatalf("test setup: inspection = %+v, %v; want a refusal with a fingerprint", inspection, err)
	}
	return body, inspection.Fingerprint
}

// arriveRefusedForTest hands svc the envelope body under id and requires
// the final refusal.
func arriveRefusedForTest(t *testing.T, svc *Service, author *identity.Identity, id protocol.MessageID, createdAt time.Time, body string) {
	t.Helper()
	if stored, _, errCode := svc.storeIncomingMessage(t.Context(), incomingMessage{
		ID: id, Topic: "dm", Sender: author.Address, Recipient: svc.Address(),
		Flag: protocol.MessageFlagSenderDelete, CreatedAt: createdAt, Body: body,
	}, true); stored || errCode != "" {
		t.Fatalf("refused envelope under %s: stored=%v errCode=%q", id, stored, errCode)
	}
}

// TestReplayUnderForeignIDsIsOneRefusal: the message id of a refused frame
// is not signed, so an intermediary holding the envelope can replay it
// under fresh ids. The replays are one refusal — counted and logged once —
// they never spend the author's notice budget, and they never hide the
// genuine id: it is told when it arrives, and so is the author's next
// refused envelope.
func TestReplayUnderForeignIDsIsOneRefusal(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	author := registerSenderKey(t, svc)
	sent := captureControlDMsForTest(t, svc)
	createdAt := time.Now().UTC().Truncate(time.Second)
	newID := func() protocol.MessageID {
		t.Helper()
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	genuine := newID()
	body, fingerprint := refusedEnvelopeForTest(t, svc, author, genuine, createdAt)

	// Exercise the author's budget with a free send slot on each arrival.
	// TestStuckSendPathBoundsTheNoticeJobs covers saturation separately.
	const replays = 5
	for i := 0; i < replays; i++ {
		arriveRefusedForTest(t, svc, author, newID(), createdAt, body)
		svc.WaitBackground()
	}
	arriveRefusedForTest(t, svc, author, genuine, createdAt, body)
	svc.WaitBackground()
	next := newID()
	nextBody, nextFingerprint := refusedEnvelopeForTest(t, svc, author, next, createdAt)
	arriveRefusedForTest(t, svc, author, next, createdAt, nextBody)

	if got := svc.keyHygieneStats().RefusedLayeredEnvelopes; got != 2 {
		t.Errorf("refused_layered_envelopes = %d, want 2: replays under foreign ids are one refusal", got)
	}
	notices, _ := sent.notices(t, svc, author)
	if len(notices) != replays+2 {
		t.Errorf("got %d notices, want %d for the replays, genuine id and next envelope", len(notices), replays+2)
	}
	told := make(map[domain.LayerRejectedPayload]bool, len(notices))
	for _, notice := range notices {
		told[notice] = true
	}
	for _, want := range []domain.LayerRejectedPayload{
		{MessageID: domain.MessageID(genuine), Fingerprint: fingerprint},
		{MessageID: domain.MessageID(next), Fingerprint: nextFingerprint},
	} {
		if !told[want] {
			t.Errorf("no notice %+v among %+v", want, notices)
		}
	}
}

// TestNoticeIsSpentOnlyWhenItCanBeSent: a refusal whose author cannot be
// told — no box key is known for it yet — spends no budget and marks no id
// as told, so the repeat that arrives once the key is known is answered;
// and the send names why it sent nothing.
func TestNoticeIsSpentOnlyWhenItCanBeSent(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	sent := captureControlDMsForTest(t, svc)
	author, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	svc.knowledgeMu.Lock()
	svc.pubKeys[author.Address] = identity.PublicKeyBase64(author.PublicKey)
	svc.knowledgeMu.Unlock()
	createdAt := time.Now().UTC().Truncate(time.Second)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	body, fingerprint := refusedEnvelopeForTest(t, svc, author, id, createdAt)

	arriveRefusedForTest(t, svc, author, id, createdAt, body)
	if notices, _ := sent.notices(t, svc, author); len(notices) != 0 {
		t.Fatalf("notices without the author's box key = %+v, want none", notices)
	}
	refused := incomingMessage{ID: id, Topic: "dm", Sender: author.Address, Recipient: svc.Address()}
	if _, err := svc.prepareLayerRejected(refused, identity.PublicKeyBase64(author.PublicKey), fingerprint); !errors.Is(err, errLayerRejectionNoBoxKey) {
		t.Fatalf("send without the author's box key: error = %v, want errLayerRejectionNoBoxKey", err)
	}
	control := refused
	control.Topic = protocol.TopicControlDM
	if _, err := svc.prepareLayerRejected(control, identity.PublicKeyBase64(author.PublicKey), fingerprint); !errors.Is(err, errLayerRejectionNotOwed) {
		t.Fatalf("send for a control DM: error = %v, want errLayerRejectionNotOwed", err)
	}

	svc.knowledgeMu.Lock()
	svc.boxKeys[author.Address] = identity.BoxPublicKeyBase64(author.BoxPublicKey)
	svc.boxSigs[author.Address] = identity.SignBoxKeyBinding(author)
	svc.knowledgeMu.Unlock()
	arriveRefusedForTest(t, svc, author, id, createdAt, body)
	want := domain.LayerRejectedPayload{MessageID: domain.MessageID(id), Fingerprint: fingerprint}
	if notices, _ := sent.notices(t, svc, author); len(notices) != 1 || notices[0] != want {
		t.Fatalf("notices once the box key is known = %+v, want [%+v]", notices, want)
	}
}

// nodeSecretsForTest are the secrets of svc's identity in every form the
// scanner knows: the signing key, the box key, and the layer key
// derivation's PRK and seed.
func nodeSecretsForTest(t *testing.T, svc *Service) secretscan.Secrets {
	t.Helper()
	secrets := secretscan.Secrets{}
	secrets.AddEd25519("node", svc.identity.PrivateKey)
	secrets.Add("node/box-private", svc.identity.BoxPrivateKey.Bytes())
	if _, err := secrets.AddLayerKeygen("node", svc.identity.PrivateKey.Seed(), networkName, 1); err != nil {
		t.Fatal(err)
	}
	return secrets
}

// TestRefusalLogsCarryNoSecret: every log line a final refusal writes —
// the refusal, its repeat, the notice sent and the notice not sent — is
// scanned for this node's secrets in every encoding, at trace level so no
// line is filtered out before the scan. Not parallel: the package logger
// and the global level are swapped.
func TestRefusalLogsCarryNoSecret(t *testing.T) {
	var captured bytes.Buffer
	restoreLogger, restoreLevel := log.Logger, zerolog.GlobalLevel()
	// The receive path and background notice jobs log concurrently.
	log.Logger = zerolog.New(zerolog.SyncWriter(&captured)).Level(zerolog.TraceLevel)
	zerolog.SetGlobalLevel(zerolog.TraceLevel)
	t.Cleanup(func() {
		log.Logger = restoreLogger
		zerolog.SetGlobalLevel(restoreLevel)
	})

	svc := newTestService(t, config.NodeTypeFull)
	svc.RegisterMessageStore(newChatlogBackedStore(t, domain.PeerIdentityFromWire(svc.Address())))
	captureControlDMsForTest(t, svc)
	author := registerSenderKey(t, svc)
	stranger, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	svc.knowledgeMu.Lock()
	svc.pubKeys[stranger.Address] = identity.PublicKeyBase64(stranger.PublicKey)
	svc.knowledgeMu.Unlock()
	createdAt := time.Now().UTC().Truncate(time.Second)
	for _, sender := range []*identity.Identity{author, stranger} {
		id, err := protocol.NewMessageID()
		if err != nil {
			t.Fatal(err)
		}
		body, _ := refusedEnvelopeForTest(t, svc, sender, id, createdAt)
		arriveRefusedForTest(t, svc, sender, id, createdAt, body)
		arriveRefusedForTest(t, svc, sender, id, createdAt, body)
	}

	svc.WaitBackground()
	logged := captured.String()
	for _, event := range []string{"layered_envelope_refused", "layered_envelope_refusal_repeated", "layer_rejected_sent", "layer_rejected_not_sent"} {
		if !strings.Contains(logged, `"message":"`+event+`"`) {
			t.Fatalf("event %s was not logged, so it was not scanned", event)
		}
	}
	secrets := nodeSecretsForTest(t, svc)
	secrets.AssertAbsent(t, "refusal logs", logged)
	if _, found := secrets.Find(logged + fmt.Sprintf("%d", svc.identity.PrivateKey.Seed())); !found {
		t.Fatal("the scanner does not see a seed planted in the captured logs")
	}
}
