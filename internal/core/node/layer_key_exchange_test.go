package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/testutil/secretscan"
)

// layer_key_exchange_test.go covers the node's half of key_material
// (docs/protocol/layered-encryption.md §17) without a network: the one
// authorizer and the one handler of the type, both branching on the mode,
// the rate limit of the answering side, and the budget of the asking side.
// layer_key_exchange_e2e_test.go runs the same exchange between two nodes.

const keyMaterialTestNetwork = domain.NetworkID(networkName)

// manualLayerKeyTimers is a clock whose timers fire at once and whose
// waits are recorded, so the budget of one fetch is observable without
// waiting it out. now advances only when a test moves it.
type manualLayerKeyTimers struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
}

func newManualLayerKeyTimers() *manualLayerKeyTimers {
	return &manualLayerKeyTimers{now: time.Unix(1_800_000_000, 0).UTC()}
}

func (m *manualLayerKeyTimers) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *manualLayerKeyTimers) After(d time.Duration) <-chan time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waits = append(m.waits, d)
	fired := make(chan time.Time, 1)
	fired <- m.now
	return fired
}

func (m *manualLayerKeyTimers) advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}

func (m *manualLayerKeyTimers) recordedWaits() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Duration(nil), m.waits...)
}

// keyMaterialFixture is one exchange serving owner's keys.
type keyMaterialFixture struct {
	owner    *identity.Identity
	local    domain.PeerIdentity
	exchange *layerKeyExchange
	timers   *manualLayerKeyTimers
}

func newKeyMaterialFixture(t *testing.T) keyMaterialFixture {
	t.Helper()
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	served, err := servedLayerKeys(owner, keyMaterialTestNetwork)
	if err != nil {
		t.Fatalf("servedLayerKeys: %v", err)
	}
	timers := newManualLayerKeyTimers()
	local := domain.PeerIdentityFromWire(owner.Address)
	exchange, err := newLayerKeyExchange(layerKeyExchangeOpts{
		Local:  local,
		Served: served,
		Clock:  timers.Now,
		Timers: timers,
		Jitter: func(pause time.Duration) time.Duration { return pause },
		Labels: rand.Reader,
	})
	if err != nil {
		t.Fatalf("newLayerKeyExchange: %v", err)
	}
	return keyMaterialFixture{owner: owner, local: local, exchange: exchange, timers: timers}
}

// layerKeyOf derives id's kind-1 key of the published generation the way the node does.
func layerKeyOf(t *testing.T, id *identity.Identity) domain.LayerPublicKey {
	t.Helper()
	key, err := id.LayerEncapsulationKey(keyMaterialTestNetwork, domain.LayerKindMLKEM768, domain.MainnetLayerGeneration)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func announcementOf(key domain.LayerPublicKey) domain.LayerKeyAnnouncement {
	return domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: key.Gen, KID: key.KID}
}

func keyMaterialRequestPayload(t *testing.T) []byte {
	t.Helper()
	payload, err := protocol.KeyMaterialRequest{Kind: domain.LayerKindMLKEM768, Gen: domain.MainnetLayerGeneration}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func keyMaterialResponsePayload(t *testing.T, key domain.LayerPublicKey) []byte {
	t.Helper()
	payload, err := protocol.KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// keyMaterialRequestDelivery is a request for local arriving on conn.
func keyMaterialRequestDelivery(t *testing.T, local domain.PeerIdentity, conn domain.ConnID, payload []byte) datagram.DeliveryContext {
	t.Helper()
	frame := protocol.DatagramFrame{
		Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeRequest, Class: domain.DatagramClassControl,
		Src: domain.PeerIdentity{0xaa, 0x01}, Dst: local, TTL: domain.DatagramDefaultMaxHops,
		RoutePolicy: domain.RoutePolicyBest, DType: domain.DTypeKeyMaterial, Payload: payload,
	}
	return keyMaterialDelivery(t, frame, local, conn)
}

// keyMaterialResponseDelivery is an answer echoed to label, naming subject.
func keyMaterialResponseDelivery(t *testing.T, local, label, subject domain.PeerIdentity, payload []byte) datagram.DeliveryContext {
	t.Helper()
	frame := protocol.DatagramFrame{
		Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeResponse, Class: domain.DatagramClassControl,
		Src: subject, Dst: label, TTL: datagram.ResponseTTL(), DType: domain.DTypeKeyMaterial, Payload: payload,
	}
	return keyMaterialDelivery(t, frame, local, domain.ConnID(31))
}

func keyMaterialDelivery(t *testing.T, frame protocol.DatagramFrame, local domain.PeerIdentity, conn domain.ConnID) datagram.DeliveryContext {
	t.Helper()
	header, err := datagram.NewDeliveryHeader(frame)
	if err != nil {
		t.Fatalf("NewDeliveryHeader: %v", err)
	}
	delivery, err := datagram.NewDeliveryContext(datagram.DeliveryContextOpts{
		Header:        header,
		IncomingPeer:  datagram.ClaimedIngress(datagram.NetworkChannel(conn), datagram.AcceptedConnectionKey(conn), domain.PeerIdentity{0xbb, byte(conn)}),
		LocalIdentity: local,
	})
	if err != nil {
		t.Fatalf("NewDeliveryContext: %v", err)
	}
	return delivery
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

// TestKeyMaterialIsOneSelfPairedType: one dtype carries both directions, it
// answers itself, and its sender proof lives in the payload (the record's
// kid), so it is served on every direction.
func TestKeyMaterialIsOneSelfPairedType(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, true)
	entry, registered := svc.datagramLayer().types.Lookup(domain.DTypeKeyMaterial)
	if !registered {
		t.Fatal("key_material is not registered")
	}
	if !entry.AllowsMode(domain.DatagramModeRequest) || !entry.AllowsMode(domain.DatagramModeResponse) || entry.AllowsMode(domain.DatagramModeRouted) {
		t.Fatal("key_material must take exactly the request and response modes")
	}
	if !entry.AllowsClass(domain.DatagramClassControl) || entry.AllowsClass(domain.DatagramClassBulk) {
		t.Fatal("key_material must be control class only")
	}
	if !entry.AnswersRequest(domain.DTypeKeyMaterial) {
		t.Fatal("key_material does not answer key_material")
	}
	if entry.RequiresProvenPeer() {
		t.Fatal("key_material must be served on dialled sessions too")
	}
	authorizer, hooked := entry.Authorizer()
	if !hooked || authorizer != datagram.Authorizer(svc.datagramLayer().layerKeys) {
		t.Fatal("the authorizer of key_material is not the exchange")
	}
	if entry.Handler() != datagram.Handler(svc.datagramLayer().layerKeys) {
		t.Fatal("the handler of key_material is not the exchange")
	}
}

// ---------------------------------------------------------------------------
// The answering side
// ---------------------------------------------------------------------------

// TestKeyMaterialAnswerIsTheOwnKey: a valid request is answered with this
// node's own key of the asked generation, and nothing else.
func TestKeyMaterialAnswerIsTheOwnKey(t *testing.T) {
	t.Parallel()
	fx := newKeyMaterialFixture(t)
	payload := keyMaterialRequestPayload(t)
	delivery := keyMaterialRequestDelivery(t, fx.local, 7, payload)
	if decision := fx.exchange.Authorize(context.Background(), delivery, payload); !decision.Accepted() {
		t.Fatalf("a valid request was refused: %v", decision.Err())
	}
	result := fx.exchange.Handle(context.Background(), delivery, payload)
	answer, answered := result.Response()
	if result.Outcome() != datagram.HandlerAccepted || !answered {
		t.Fatalf("handler = %s (%v), want an accepted answer", result.Outcome(), result.Err())
	}
	if answer.DType() != domain.DTypeKeyMaterial {
		t.Fatalf("answer dtype = %s", answer.DType())
	}
	var response protocol.KeyMaterialResponse
	if err := response.UnmarshalBinary(answer.Payload()); err != nil {
		t.Fatalf("the answer does not parse: %v", err)
	}
	own := layerKeyOf(t, fx.owner)
	if response.Key.KID != own.KID || !bytes.Equal(response.Key.EK, own.EK) {
		t.Fatal("the answer is not this node's own key")
	}
	if response.Key.KID != domain.LayerKeyIDOf(response.Key.EK) {
		t.Fatal("kid is not SHA-256(ek)")
	}
}

// TestKeyMaterialRequestRefusals: every malformed request is refused by
// the authorizer with its sentinel, before the handler and before a token
// is spent.
func TestKeyMaterialRequestRefusals(t *testing.T) {
	t.Parallel()
	valid := keyMaterialRequestPayload(t)
	mutate := func(change func([]byte)) []byte {
		out := bytes.Clone(valid)
		change(out)
		return out
	}
	cases := map[string]struct {
		payload []byte
		want    error
	}{
		"short":           {valid[:len(valid)-1], protocol.ErrKeyMaterialMalformed},
		"long":            {append(bytes.Clone(valid), 0), protocol.ErrKeyMaterialMalformed},
		"version":         {mutate(func(b []byte) { b[0] = 2 }), protocol.ErrKeyMaterialVersionUnsupported},
		"response op":     {mutate(func(b []byte) { b[1] = 2 }), protocol.ErrKeyMaterialOpMismatch},
		"classic kind":    {mutate(func(b []byte) { b[2] = 0 }), protocol.ErrKeyMaterialKindUnsupported},
		"padding":         {mutate(func(b []byte) { b[len(b)-1] = 7 }), protocol.ErrKeyMaterialMalformed},
		"unsupported gen": {mutate(func(b []byte) { b[10] = byte(domain.MaxSupportedLayerGen + 1) }), domain.ErrUnsupportedLayerGeneration},
		"zero gen":        {mutate(func(b []byte) { b[10] = 0 }), domain.ErrInvalidLayerGeneration},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			fx := newKeyMaterialFixture(t)
			delivery := keyMaterialRequestDelivery(t, fx.local, 7, tc.payload)
			decision := fx.exchange.Authorize(context.Background(), delivery, tc.payload)
			if decision.Accepted() || !errors.Is(decision.Err(), tc.want) {
				t.Fatalf("Authorize = %s (%v), want a refusal with %v", decision.Outcome(), decision.Err(), tc.want)
			}
			if spent := keyMaterialTokensSpent(fx.exchange); spent != 0 {
				t.Fatalf("a refused request spent %v tokens", spent)
			}
		})
	}
}

// keyMaterialTokensSpent is how far the global bucket is below its burst.
func keyMaterialTokensSpent(x *layerKeyExchange) float64 {
	x.mu.Lock()
	defer x.mu.Unlock()
	return keyMaterialGlobalPolicy.burst - x.global.tokens
}

// TestKeyMaterialRequestIsNotJudgedByAnswerChecks: a request carries a
// label nobody here is waiting on and a subject-less header, and it is
// still accepted — label and key checks belong to answers only.
func TestKeyMaterialRequestIsNotJudgedByAnswerChecks(t *testing.T) {
	t.Parallel()
	fx := newKeyMaterialFixture(t)
	payload := keyMaterialRequestPayload(t)
	delivery := keyMaterialRequestDelivery(t, fx.local, 7, payload)
	if decision := fx.exchange.Authorize(context.Background(), delivery, payload); !decision.Accepted() {
		t.Fatalf("a request with an unknown label was refused: %v", decision.Err())
	}
}

// TestKeyMaterialNotServedWithoutKeys: a node that serves no key (direct
// messages disabled) answers nothing, and spends nothing doing so.
func TestKeyMaterialNotServedWithoutKeys(t *testing.T) {
	t.Parallel()
	timers := newManualLayerKeyTimers()
	exchange, err := newLayerKeyExchange(layerKeyExchangeOpts{
		Local: domain.PeerIdentity{0x01}, Clock: timers.Now, Timers: timers,
		Jitter: func(d time.Duration) time.Duration { return d },
		Labels: rand.Reader,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := keyMaterialRequestPayload(t)
	delivery := keyMaterialRequestDelivery(t, domain.PeerIdentity{0x01}, 7, payload)
	result := exchange.Handle(context.Background(), delivery, payload)
	if _, answered := result.Response(); answered || !errors.Is(result.Err(), errKeyMaterialNotServed) {
		t.Fatalf("handler = %s (%v), want no answer with errKeyMaterialNotServed", result.Outcome(), result.Err())
	}
	if spent := keyMaterialTokensSpent(exchange); spent != 0 {
		t.Fatalf("an unserved request spent %v tokens", spent)
	}
}

// TestDirectMessagesDisabledServesNoLayerKey: the production wiring derives
// no key to serve when the node accepts no direct messages.
func TestDirectMessagesDisabledServesNoLayerKey(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerServiceWithConfig(t, func(cfg *config.Node) { cfg.DisableDirectMessages = true })
	payload := keyMaterialRequestPayload(t)
	local := domain.PeerIdentityFromWire(svc.identity.Address)
	result := svc.datagramLayer().layerKeys.Handle(context.Background(), keyMaterialRequestDelivery(t, local, 7, payload), payload)
	if _, answered := result.Response(); answered {
		t.Fatal("a node with direct messages disabled handed out a layer key")
	}
}

// TestKeyMaterialRateLimitPrecedesTheAnswer: the requester's bucket and the
// global one are spent before an answer is produced; past either, the
// request fails (a retry later may succeed) and nothing is answered.
func TestKeyMaterialRateLimitPrecedesTheAnswer(t *testing.T) {
	t.Parallel()
	fx := newKeyMaterialFixture(t)
	payload := keyMaterialRequestPayload(t)
	answer := func(conn domain.ConnID) datagram.HandlerResult {
		return fx.exchange.Handle(context.Background(), keyMaterialRequestDelivery(t, fx.local, conn, payload), payload)
	}
	perRequester := int(keyMaterialRequesterPolicy.burst)
	for i := 0; i < perRequester; i++ {
		if _, ok := answer(1).Response(); !ok {
			t.Fatalf("request %d inside the requester burst was not answered", i+1)
		}
	}
	limited := answer(1)
	if _, ok := limited.Response(); ok || limited.Outcome() != datagram.HandlerFailed || !errors.Is(limited.Err(), errKeyMaterialRateLimited) {
		t.Fatalf("over the requester burst = %s (%v), want failed with errKeyMaterialRateLimited", limited.Outcome(), limited.Err())
	}
	if _, ok := answer(2).Response(); !ok {
		t.Fatal("another channel was limited by the first one's bucket")
	}

	// Drain the global bucket over many channels.
	remaining := int(keyMaterialGlobalPolicy.burst) - perRequester - 1
	for i := 0; i < remaining; i++ {
		if _, ok := answer(domain.ConnID(100 + i/perRequester)).Response(); !ok {
			t.Fatalf("request %d inside the global burst was not answered", i+1)
		}
	}
	if _, ok := answer(9999).Response(); ok {
		t.Fatal("a fresh channel was answered past the global burst")
	}

	fx.timers.advance(time.Duration(float64(time.Second) / keyMaterialGlobalPolicy.refillPerSecond))
	if _, ok := answer(9999).Response(); !ok {
		t.Fatal("the global bucket did not refill on the clock")
	}
}

// TestKeyMaterialRequesterBucketsAreBounded: the per-requester map never
// grows past its cap; a full map forgets only refilled buckets and refuses a
// new requester while none has refilled.
func TestKeyMaterialRequesterBucketsAreBounded(t *testing.T) {
	t.Parallel()
	fx := newKeyMaterialFixture(t)
	x := fx.exchange
	now := fx.timers.Now()
	x.mu.Lock()
	for i := 0; i < maxKeyMaterialRequesterBuckets; i++ {
		bucket, ok := x.requesters.bucket(datagram.NetworkChannel(domain.ConnID(i+1)), now)
		if !ok {
			x.mu.Unlock()
			t.Fatalf("bucket %d refused below the cap", i)
		}
		bucket.tokens = 0
	}
	x.mu.Unlock()

	payload := keyMaterialRequestPayload(t)
	fresh := domain.ConnID(maxKeyMaterialRequesterBuckets + 10)
	result := x.Handle(context.Background(), keyMaterialRequestDelivery(t, fx.local, fresh, payload), payload)
	if _, ok := result.Response(); ok || !errors.Is(result.Err(), errKeyMaterialRateLimited) {
		t.Fatalf("a new requester on a full map = %s (%v), want rate limited", result.Outcome(), result.Err())
	}
	if got := x.requesterBucketCount(); got > maxKeyMaterialRequesterBuckets {
		t.Fatalf("%d requester buckets, cap %d", got, maxKeyMaterialRequesterBuckets)
	}

	fx.timers.advance(keyMaterialRequesterPolicy.fullRefill())
	result = x.Handle(context.Background(), keyMaterialRequestDelivery(t, fx.local, fresh, payload), payload)
	if _, ok := result.Response(); !ok {
		t.Fatalf("refilled buckets were not forgotten for a new requester: %s (%v)", result.Outcome(), result.Err())
	}
	if got := x.requesterBucketCount(); got > maxKeyMaterialRequesterBuckets {
		t.Fatalf("%d requester buckets, cap %d", got, maxKeyMaterialRequesterBuckets)
	}
}

// ---------------------------------------------------------------------------
// The asking side
// ---------------------------------------------------------------------------

// scriptedKeyMaterialSender is a send seam that records every request and
// lets the test answer it synchronously, through the exchange's own
// authorizer and handler — the order the pipeline uses.
type scriptedKeyMaterialSender struct {
	t        *testing.T
	exchange *layerKeyExchange
	local    domain.PeerIdentity
	sent     []datagram.LocalSendOpts
	// answers is the payload answered to each send in turn; nil answers
	// nothing. accepted records the authorizer's verdict per answer.
	answers  [][]byte
	verdicts []datagram.AuthorizationDecision
	queued   bool
	nextHop  domain.PeerIdentity
}

func (s *scriptedKeyMaterialSender) send(_ context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult {
	s.sent = append(s.sent, opts)
	index := len(s.sent) - 1
	if index < len(s.answers) && s.answers[index] != nil {
		s.answer(opts.Frame, s.answers[index])
	}
	if !s.queued {
		return keyMaterialSendResult{}
	}
	return keyMaterialSendResult{queued: true, nextHop: s.nextHop, nextHopKnown: true}
}

func (s *scriptedKeyMaterialSender) answer(request protocol.DatagramFrame, payload []byte) {
	s.t.Helper()
	delivery := keyMaterialResponseDelivery(s.t, s.local, request.Src, request.Dst, payload)
	decision := s.exchange.Authorize(context.Background(), delivery, payload)
	s.verdicts = append(s.verdicts, decision)
	if !decision.Accepted() {
		return
	}
	if result := s.exchange.Handle(context.Background(), delivery, payload); result.Outcome() != datagram.HandlerAccepted {
		s.t.Errorf("an authorized answer was not consumed: %s (%v)", result.Outcome(), result.Err())
	}
}

func fetchFixture(t *testing.T) (keyMaterialFixture, *identity.Identity, domain.LayerPublicKey) {
	t.Helper()
	fx := newKeyMaterialFixture(t)
	contact, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return fx, contact, layerKeyOf(t, contact)
}

func (fx keyMaterialFixture) fetch(t *testing.T, sender *scriptedKeyMaterialSender, contact *identity.Identity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
	t.Helper()
	sender.t, sender.exchange, sender.local = t, fx.exchange, fx.local
	return fx.exchange.fetch(context.Background(), layerKeyFetch{
		target: domain.PeerIdentityFromWire(contact.Address),
		want:   want,
		send:   sender.send,
	})
}

func TestLayerKeyFetchReturnsTheVerifiedKey(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	sender := &scriptedKeyMaterialSender{queued: true, answers: [][]byte{keyMaterialResponsePayload(t, key)}}
	got, err := fx.fetch(t, sender, contact, announcementOf(key))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if got.KID != key.KID || !bytes.Equal(got.EK, key.EK) {
		t.Fatal("fetch returned another key")
	}
	if len(sender.sent) != 1 {
		t.Fatalf("%d requests for one answered call, want 1", len(sender.sent))
	}
	frame := sender.sent[0].Frame
	if frame.Mode != domain.DatagramModeRequest || frame.DType != domain.DTypeKeyMaterial ||
		frame.RoutePolicy != domain.RoutePolicyBest || frame.Dst != domain.PeerIdentityFromWire(contact.Address) || frame.Src.IsZero() {
		t.Fatalf("request frame = %+v", frame)
	}
	var request protocol.KeyMaterialRequest
	if err := request.UnmarshalBinary(frame.Payload); err != nil || request.Kind != key.Kind || request.Gen != key.Gen {
		t.Fatalf("request payload = %+v, %v", request, err)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

// TestLayerKeyFetchBudget: three requests, each with a fresh label; the
// retries explore around the previous first hop; the waits are 2 s per
// answer and the 1 s and 2 s pauses between; then a sentinel error.
func TestLayerKeyFetchBudget(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	hop := domain.PeerIdentity{0x42}
	sender := &scriptedKeyMaterialSender{queued: true, nextHop: hop}
	_, err := fx.fetch(t, sender, contact, announcementOf(key))
	if !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("fetch = %v, want ErrLayerKeyNotReceived", err)
	}
	if len(sender.sent) != layerKeyRequestsPerCall {
		t.Fatalf("%d requests, want %d", len(sender.sent), layerKeyRequestsPerCall)
	}
	labels := map[domain.PeerIdentity]bool{}
	for i, opts := range sender.sent {
		labels[opts.Frame.Src] = true
		if i == 0 {
			if opts.Frame.RoutePolicy != domain.RoutePolicyBest {
				t.Fatalf("first request route policy = %s", opts.Frame.RoutePolicy)
			}
			if _, avoided := opts.Avoid.Peer(); avoided {
				t.Fatal("the first request avoided a hop")
			}
			continue
		}
		if opts.Frame.RoutePolicy != domain.RoutePolicyExplore {
			t.Fatalf("retry %d route policy = %s, want explore", i, opts.Frame.RoutePolicy)
		}
		if avoided, ok := opts.Avoid.Peer(); !ok || avoided != hop {
			t.Fatalf("retry %d avoids %v (%v), want the previous first hop", i, avoided, ok)
		}
	}
	if len(labels) != layerKeyRequestsPerCall {
		t.Fatalf("%d distinct labels over %d requests", len(labels), layerKeyRequestsPerCall)
	}
	want := []time.Duration{2 * time.Second, time.Second, 2 * time.Second, 2 * time.Second, 2 * time.Second}
	if got := fx.timers.recordedWaits(); !equalDurations(got, want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestLayerKeyFetchUnsentRequestIsNotAwaited: a request the layer did not
// queue (no route) is not waited for, but still counts against the budget.
func TestLayerKeyFetchUnsentRequestIsNotAwaited(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	sender := &scriptedKeyMaterialSender{queued: false}
	if _, err := fx.fetch(t, sender, contact, announcementOf(key)); !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("fetch = %v, want ErrLayerKeyNotReceived", err)
	}
	if len(sender.sent) != layerKeyRequestsPerCall {
		t.Fatalf("%d requests, want %d", len(sender.sent), layerKeyRequestsPerCall)
	}
	want := []time.Duration{time.Second, 2 * time.Second}
	if got := fx.timers.recordedWaits(); !equalDurations(got, want) {
		t.Fatalf("waits = %v, want only the pauses %v", got, want)
	}
}

// TestLayerKeyAnswerRefusalsLeaveTheAttemptOpen: every wrong answer is
// refused by the authorizer — before the pipeline would claim the reverse
// slot — with its own sentinel, and the next valid answer is still accepted.
func TestLayerKeyAnswerRefusalsLeaveTheAttemptOpen(t *testing.T) {
	t.Parallel()
	_, contact, key := fetchFixture(t)
	other := layerKeyOf(t, mustGenerateIdentity(t))
	notOnCurve := bytes.Repeat([]byte{0xff}, len(key.EK))
	forgedKey, err := domain.NewLayerPublicKey(key.Kind, key.Gen, notOnCurve)
	if err != nil {
		t.Fatal(err)
	}
	valid := keyMaterialResponsePayload(t, key)
	mutate := func(change func([]byte)) []byte {
		out := bytes.Clone(valid)
		change(out)
		return out
	}
	cases := map[string]struct {
		payload []byte
		// forgeKID announces the forged key's own kid, so the KEM check is
		// what refuses it, not the kid.
		forgeKID bool
		want     error
	}{
		"another kid":       {keyMaterialResponsePayload(t, other), false, errKeyMaterialKeyMismatch},
		"short":             {valid[:len(valid)-1], false, protocol.ErrKeyMaterialMalformed},
		"long":              {append(bytes.Clone(valid), 0), false, protocol.ErrKeyMaterialMalformed},
		"request op":        {keyMaterialRequestPayload(t), false, protocol.ErrKeyMaterialOpMismatch},
		"version":           {mutate(func(b []byte) { b[0] = 9 }), false, protocol.ErrKeyMaterialVersionUnsupported},
		"classic kind":      {mutate(func(b []byte) { b[2] = 0 }), false, protocol.ErrKeyMaterialKindUnsupported},
		"unsupported gen":   {mutate(func(b []byte) { b[10] = byte(domain.MaxSupportedLayerGen + 1) }), false, domain.ErrUnsupportedLayerGeneration},
		"flipped ek byte":   {mutate(func(b []byte) { b[len(b)-1] ^= 1 }), false, errKeyMaterialKeyMismatch},
		"not an ML-KEM key": {keyMaterialResponsePayload(t, forgedKey), true, errKeyMaterialKeyInvalid},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			fx := newKeyMaterialFixture(t)
			want := announcementOf(key)
			good := valid
			if tc.forgeKID {
				want = announcementOf(forgedKey)
				good = nil
			}
			sender := &scriptedKeyMaterialSender{queued: true, answers: [][]byte{tc.payload, good}}
			// The second answer goes to the second request: the first wait
			// ends empty, the retry is answered validly.
			got, err := fx.fetch(t, sender, contact, want)
			if len(sender.verdicts) == 0 || sender.verdicts[0].Accepted() || !errors.Is(sender.verdicts[0].Err(), tc.want) {
				t.Fatalf("first answer verdict = %+v, want a refusal with %v", sender.verdicts, tc.want)
			}
			if tc.forgeKID {
				if !errors.Is(err, ErrLayerKeyNotReceived) {
					t.Fatalf("fetch = %v, want ErrLayerKeyNotReceived", err)
				}
				return
			}
			if err != nil || got.KID != key.KID {
				t.Fatalf("the valid answer after a refused one was not accepted: %v", err)
			}
		})
	}
}

// TestLayerKeyNextValidAnswerOnTheSameLabel: a wrong answer and then the
// right one, both to the SAME label inside one wait — the pipeline's probe
// budget lets several answers reach the authorizer — and the right one
// completes the call.
func TestLayerKeyNextValidAnswerOnTheSameLabel(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	other := layerKeyOf(t, mustGenerateIdentity(t))
	sender := &scriptedKeyMaterialSender{queued: true}
	sender.t, sender.exchange, sender.local = t, fx.exchange, fx.local
	send := func(ctx context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult {
		sender.answer(opts.Frame, keyMaterialResponsePayload(t, other))
		sender.answer(opts.Frame, keyMaterialResponsePayload(t, key))
		return sender.send(ctx, opts)
	}
	got, err := fx.exchange.fetch(context.Background(), layerKeyFetch{
		target: domain.PeerIdentityFromWire(contact.Address), want: announcementOf(key), send: send,
	})
	if err != nil || got.KID != key.KID {
		t.Fatalf("fetch = %v", err)
	}
	if len(sender.verdicts) != 2 || sender.verdicts[0].Accepted() || !sender.verdicts[1].Accepted() {
		t.Fatalf("verdicts = %+v, want a refusal then an acceptance", sender.verdicts)
	}
}

// TestLayerKeyAnswerToForeignLabelOrSubjectIsRefused: an answer is accepted
// only for a label of a live call, from the subject that call asked.
func TestLayerKeyAnswerToForeignLabelOrSubjectIsRefused(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	payload := keyMaterialResponsePayload(t, key)
	target := domain.PeerIdentityFromWire(contact.Address)

	foreign := keyMaterialResponseDelivery(t, fx.local, domain.PeerIdentity{0x77}, target, payload)
	if decision := fx.exchange.Authorize(context.Background(), foreign, payload); decision.Accepted() || !errors.Is(decision.Err(), errKeyMaterialForeignLabel) {
		t.Fatalf("foreign label = %s (%v), want errKeyMaterialForeignLabel", decision.Outcome(), decision.Err())
	}

	var refusals []datagram.AuthorizationDecision
	send := func(_ context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult {
		wrongSubject := keyMaterialResponseDelivery(t, fx.local, opts.Frame.Src, domain.PeerIdentity{0x66}, payload)
		refusals = append(refusals, fx.exchange.Authorize(context.Background(), wrongSubject, payload))
		return keyMaterialSendResult{queued: true}
	}
	if _, err := fx.exchange.fetch(context.Background(), layerKeyFetch{target: target, want: announcementOf(key), send: send}); !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("fetch = %v", err)
	}
	for _, decision := range refusals {
		if decision.Accepted() || !errors.Is(decision.Err(), errKeyMaterialSubjectMismatch) {
			t.Fatalf("wrong subject = %s (%v), want errKeyMaterialSubjectMismatch", decision.Outcome(), decision.Err())
		}
	}
}

// TestLayerKeyLateAnswerChangesNothing: once the call ended, its labels are
// gone and an answer to them is refused as foreign.
func TestLayerKeyLateAnswerChangesNothing(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	sender := &scriptedKeyMaterialSender{queued: true}
	if _, err := fx.fetch(t, sender, contact, announcementOf(key)); !errors.Is(err, ErrLayerKeyNotReceived) {
		t.Fatalf("fetch = %v", err)
	}
	payload := keyMaterialResponsePayload(t, key)
	late := keyMaterialResponseDelivery(t, fx.local, sender.sent[0].Frame.Src, sender.sent[0].Frame.Dst, payload)
	if decision := fx.exchange.Authorize(context.Background(), late, payload); decision.Accepted() {
		t.Fatal("a late answer was authorized")
	}
	if result := fx.exchange.Handle(context.Background(), late, payload); result.Outcome() == datagram.HandlerAccepted {
		t.Fatal("a late answer was consumed")
	}
}

// TestRequestLayerKeyRefusesInvalidRequests: nothing is sent for a request
// that could never be answered with a usable key.
func TestRequestLayerKeyRefusesInvalidRequests(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	target := domain.PeerIdentityFromWire(contact.Address)
	good := announcementOf(key)
	cases := map[string]struct {
		target domain.PeerIdentity
		want   domain.LayerKeyAnnouncement
	}{
		"zero target":     {domain.PeerIdentity{}, good},
		"self":            {fx.local, good},
		"classic kind":    {target, domain.LayerKeyAnnouncement{Kind: domain.LayerKindClassic, Gen: 1, KID: key.KID}},
		"unsupported gen": {target, domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: domain.MaxSupportedLayerGen + 1, KID: key.KID}},
		"zero gen":        {target, domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: 0, KID: key.KID}},
		"zero kid":        {target, domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: 1}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			sender := &scriptedKeyMaterialSender{queued: true}
			_, err := fx.exchange.fetch(context.Background(), layerKeyFetch{target: tc.target, want: tc.want, send: sender.send})
			if !errors.Is(err, ErrLayerKeyRequestInvalid) {
				t.Fatalf("fetch = %v, want ErrLayerKeyRequestInvalid", err)
			}
			if len(sender.sent) != 0 {
				t.Fatal("an invalid request was sent")
			}
		})
	}
}

// TestLayerKeyCallsAreBounded: the table of calls in flight is capped, so
// the memory of waiting attempts is bounded whatever the caller does.
func TestLayerKeyCallsAreBounded(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	target := domain.PeerIdentityFromWire(contact.Address)
	var calls []*layerKeyCall
	for i := 0; i < maxLayerKeyCalls; i++ {
		call, err := fx.exchange.openCall(target, announcementOf(key))
		if err != nil {
			t.Fatalf("call %d refused below the cap: %v", i, err)
		}
		calls = append(calls, call)
	}
	if _, err := fx.exchange.openCall(target, announcementOf(key)); !errors.Is(err, ErrLayerKeyRequestsBusy) {
		t.Fatalf("call over the cap = %v, want ErrLayerKeyRequestsBusy", err)
	}
	sender := &scriptedKeyMaterialSender{queued: true}
	if _, err := fx.fetch(t, sender, contact, announcementOf(key)); !errors.Is(err, ErrLayerKeyRequestsBusy) || len(sender.sent) != 0 {
		t.Fatalf("fetch over the cap = %v with %d sends", err, len(sender.sent))
	}
	for _, call := range calls {
		fx.exchange.closeCall(call)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

// TestLayerKeyFetchStopsOnContextCancel: a cancelled caller is not held
// for the rest of the budget.
func TestLayerKeyFetchStopsOnContextCancel(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	sends := 0
	send := func(context.Context, datagram.LocalSendOpts) keyMaterialSendResult {
		sends++
		cancel()
		return keyMaterialSendResult{queued: true}
	}
	_, err := fx.exchange.fetch(ctx, layerKeyFetch{target: domain.PeerIdentityFromWire(contact.Address), want: announcementOf(key), send: send})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("fetch = %v, want context.Canceled", err)
	}
	if sends != 1 {
		t.Fatalf("%d sends after the caller cancelled, want 1", sends)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

// requesterBucketCount reports how many requester buckets x keeps.
func (x *layerKeyExchange) requesterBucketCount() int {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.requesters.len()
}

func requireNoLayerKeyCalls(t *testing.T, x *layerKeyExchange) {
	t.Helper()
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.calls != 0 || len(x.pending) != 0 {
		t.Fatalf("%d calls and %d labels left after the calls ended", x.calls, len(x.pending))
	}
}

// ---------------------------------------------------------------------------
// Datagram plane off
// ---------------------------------------------------------------------------

// TestRequestLayerKeyWithoutDatagramPlane: with CORSA_ENABLE_DATAGRAM_V1 off
// the node has no plane, so it neither asks nor answers: RequestLayerKey
// says the channel is unavailable, and key_material is not among the types
// the node declares, so no peer routes a request to it.
func TestRequestLayerKeyWithoutDatagramPlane(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, false)
	if svc.datagramLayer() != nil {
		t.Fatal("the plane exists with the flag off")
	}
	contact := mustGenerateIdentity(t)
	key := layerKeyOf(t, contact)
	_, err := svc.RequestLayerKey(context.Background(), domain.PeerIdentityFromWire(contact.Address), announcementOf(key))
	if !errors.Is(err, ErrLayerKeyChannelUnavailable) {
		t.Fatalf("RequestLayerKey = %v, want ErrLayerKeyChannelUnavailable", err)
	}
	for _, dtype := range svc.localDatagramDTypes() {
		if dtype == domain.DTypeKeyMaterial {
			t.Fatal("a node without the plane declares key_material")
		}
	}
}

// ---------------------------------------------------------------------------
// Secrets
// ---------------------------------------------------------------------------

// TestKeyMaterialFramesCarryNoSecret renders both outgoing frames of the
// exchange the way they go on the wire, and the key handed to the caller
// under every format verb, and scans them for the identity's secrets and
// the derived layer seed in every encoding, the decimal one included.
func TestKeyMaterialFramesCarryNoSecret(t *testing.T) {
	t.Parallel()
	fx := newKeyMaterialFixture(t)
	secrets := secretscan.Secrets{}
	secrets.AddEd25519("owner", fx.owner.PrivateKey)
	secrets.Add("owner/box-private", fx.owner.BoxPrivateKey.Bytes())
	seed, err := secrets.AddLayerKeygen("owner", fx.owner.PrivateKey.Seed(), keyMaterialTestNetwork.String(), uint64(domain.MainnetLayerGeneration))
	if err != nil {
		t.Fatal(err)
	}

	// The scanner is not inert.
	if _, found := secrets.Find(string(seed)); !found {
		t.Fatal("the scanner does not find the layer seed itself")
	}

	request := keyMaterialRequestPayload(t)
	delivery := keyMaterialRequestDelivery(t, fx.local, 7, request)
	result := fx.exchange.Handle(context.Background(), delivery, request)
	answer, ok := result.Response()
	if !ok {
		t.Fatalf("no answer: %v", result.Err())
	}
	frames := map[string]protocol.DatagramFrame{
		"request": {
			Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeRequest, Class: domain.DatagramClassControl,
			Src: domain.PeerIdentity{0x01}, Dst: fx.local, TTL: domain.DatagramDefaultMaxHops,
			RoutePolicy: domain.RoutePolicyBest, DType: domain.DTypeKeyMaterial, Payload: request,
		},
		"response": {
			Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeResponse, Class: domain.DatagramClassControl,
			Src: fx.local, Dst: domain.PeerIdentity{0x01}, TTL: datagram.ResponseTTL(),
			DType: answer.DType(), Payload: answer.Payload(),
		},
	}
	for name, frame := range frames {
		line, err := protocol.MarshalDatagramFrameLine(frame)
		if err != nil {
			t.Fatalf("render %s frame: %v", name, err)
		}
		secrets.AssertAbsent(t, name+" frame", line)
		secrets.AssertAbsent(t, name+" payload", string(frame.Payload))
	}
	var response protocol.KeyMaterialResponse
	if err := response.UnmarshalBinary(answer.Payload()); err != nil {
		t.Fatal(err)
	}
	secrets.AssertValueAbsent(t, "fetched key", response.Key)
}

// TestLayerKeyFetchCancelledReturnsNoKey: an answer racing with the
// caller's cancellation never leaks out next to the error — the key is read
// only after the call was answered, which is also what keeps the read
// ordered after the handler's write (run under -race).
func TestLayerKeyFetchCancelledReturnsNoKey(t *testing.T) {
	t.Parallel()
	for i := 0; i < 200; i++ {
		fx, contact, key := fetchFixture(t)
		payload := keyMaterialResponsePayload(t, key)
		ctx, cancel := context.WithCancel(context.Background())
		var answered sync.WaitGroup
		send := func(_ context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult {
			delivery := keyMaterialResponseDelivery(t, fx.local, opts.Frame.Src, opts.Frame.Dst, payload)
			answered.Add(1)
			go func() {
				defer answered.Done()
				fx.exchange.Handle(context.Background(), delivery, payload)
			}()
			cancel()
			return keyMaterialSendResult{queued: true}
		}
		got, err := fx.exchange.fetch(ctx, layerKeyFetch{target: domain.PeerIdentityFromWire(contact.Address), want: announcementOf(key), send: send})
		answered.Wait()
		if err != nil && len(got.EK) != 0 {
			t.Fatalf("iteration %d: a key returned together with %v", i, err)
		}
		if err == nil && got.KID != key.KID {
			t.Fatalf("iteration %d: fetch returned another key", i)
		}
	}
}

// TestLayerKeyCallResultReadsTheKeyOnlyWhenAnswered: when await ended on
// the caller's context, the handler may be writing the key under the
// exchange's mutex at that very moment; the result must not read it. Only
// an answered call — done closed, after the write — yields its key.
func TestLayerKeyCallResultReadsTheKeyOnlyWhenAnswered(t *testing.T) {
	t.Parallel()
	_, _, key := fetchFixture(t)
	call := &layerKeyCall{done: make(chan struct{}), key: key}
	got, err := call.result(false, context.Canceled)
	if !errors.Is(err, context.Canceled) || len(got.EK) != 0 || !got.KID.IsZero() {
		t.Fatalf("result(unanswered, cancelled) = (%v, %v), want no key", got.KID, err)
	}
	close(call.done)
	got, err = call.result(true, nil)
	if err != nil || got.KID != key.KID {
		t.Fatalf("result(answered) = (%v, %v), want the key", got.KID, err)
	}
}

// failingLabelSource is an entropy source that cannot produce a label.
type failingLabelSource struct{ err error }

func (f failingLabelSource) Read(p []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	clear(p)
	return len(p), nil
}

// TestLayerKeyLabelFailureIsTheNodesFault: a label that cannot be drawn —
// no entropy, or an unusable value — fails the call with
// ErrLayerKeyRequestFailed, never with the caller's
// ErrLayerKeyRequestInvalid, and sends nothing.
func TestLayerKeyLabelFailureIsTheNodesFault(t *testing.T) {
	t.Parallel()
	for name, source := range map[string]io.Reader{
		"no entropy": failingLabelSource{err: errors.New("entropy exhausted")},
		"zero label": failingLabelSource{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, contact, key := fetchFixture(t)
			owner := mustGenerateIdentity(t)
			timers := newManualLayerKeyTimers()
			exchange, err := newLayerKeyExchange(layerKeyExchangeOpts{
				Local: domain.PeerIdentityFromWire(owner.Address), Clock: timers.Now, Timers: timers,
				Jitter: func(d time.Duration) time.Duration { return d }, Labels: source,
			})
			if err != nil {
				t.Fatal(err)
			}
			sender := &scriptedKeyMaterialSender{queued: true}
			_, err = exchange.fetch(context.Background(), layerKeyFetch{
				target: domain.PeerIdentityFromWire(contact.Address), want: announcementOf(key), send: sender.send,
			})
			if !errors.Is(err, ErrLayerKeyRequestFailed) || errors.Is(err, ErrLayerKeyRequestInvalid) {
				t.Fatalf("fetch = %v, want ErrLayerKeyRequestFailed", err)
			}
			if len(sender.sent) != 0 {
				t.Fatal("a request without a usable label was sent")
			}
			requireNoLayerKeyCalls(t, exchange)
		})
	}
}
