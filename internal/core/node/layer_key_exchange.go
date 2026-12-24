package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/crypto/layered"
)

// layer_key_exchange.go is the node's half of key_material
// (docs/protocol/layered-encryption.md §17): answering requests for this
// node's own layer encapsulation keys, and fetching a contact's key whose kid
// the caller already read from the contact's signed identity record.
//
// One dtype carries both directions, so one value is both the authorizer and
// the handler of the type, and both branch on the mode. The authorizer is
// pure: it parses and compares, and spends nothing. Everything with a side
// effect — the rate limit of the answering side, completing a waiting call
// on the asking side — lives in the handler, which the pipeline reaches only
// after the authorizer agreed.

const (
	// keyMaterialRequesterBurst and keyMaterialRequesterRefill: a requester
	// (one incoming channel) gets a handful of answers at once — a contact
	// that has just read several of our generations, or retries after a
	// lost answer — and then one every five seconds. An honest node asks
	// once per contact and caches; anything faster is asking for the same
	// public bytes again.
	keyMaterialRequesterBurst  = 8
	keyMaterialRequesterRefill = 1.0 / 5
	// keyMaterialGlobalBurst and keyMaterialGlobalRefill cap every answer
	// this node sends over all channels: each answer is ~1.2 KiB of control
	// class, and a node answering everyone at full speed would be an
	// amplifier of its neighbours' bandwidth even though one answer is no
	// larger than its request.
	keyMaterialGlobalBurst  = 32
	keyMaterialGlobalRefill = 1.0
	// maxKeyMaterialRequesterBuckets bounds the per-channel buckets. A
	// channel is a live connection, so the bound is well above any honest
	// neighbour count; past it, only fully refilled buckets are forgotten.
	maxKeyMaterialRequesterBuckets = 1024

	// maxLayerKeyCalls bounds the fetches in flight on this node, and with
	// layerKeyRequestsPerCall the labels waiting for an answer.
	maxLayerKeyCalls = 16
	// layerKeyRequestsPerCall is how many requests one fetch sends at most.
	layerKeyRequestsPerCall = 3
	// layerKeyAnswerWait is how long one request is waited for. An answer
	// crosses the same route a get_identity does, which on a healthy mesh
	// returns well inside it.
	layerKeyAnswerWait = 2 * time.Second
)

var (
	keyMaterialRequesterPolicy = tokenBucketPolicy{burst: keyMaterialRequesterBurst, refillPerSecond: keyMaterialRequesterRefill}
	keyMaterialGlobalPolicy    = tokenBucketPolicy{burst: keyMaterialGlobalBurst, refillPerSecond: keyMaterialGlobalRefill}
	// layerKeyRetryPauses are the pauses before the second and the third
	// request. Each is spread by ±25 % (layerKeyJitter), so fetches started
	// together by one event do not retry in lockstep.
	layerKeyRetryPauses = [layerKeyRequestsPerCall - 1]time.Duration{time.Second, 2 * time.Second}
)

var (
	// ErrLayerKeyChannelUnavailable: this node has no datagram plane
	// (CORSA_ENABLE_DATAGRAM_V1 off), so it can neither ask nor be answered.
	ErrLayerKeyChannelUnavailable = errors.New("layer key: the datagram channel is unavailable")
	// ErrLayerKeyRequestInvalid: the request could never yield a usable key
	// (no target, this node itself, a kind without keys, an unsupported
	// generation, no kid); nothing was sent.
	ErrLayerKeyRequestInvalid = errors.New("layer key: invalid request")
	// ErrLayerKeyRequestsBusy: as many fetches as the node keeps are in
	// flight; nothing was sent.
	ErrLayerKeyRequestsBusy = errors.New("layer key: too many requests in flight")
	// ErrLayerKeyNotReceived: the budget of the call ran out without an
	// answer that matched the expected kid.
	ErrLayerKeyNotReceived = errors.New("layer key: no valid answer within the budget")
	// ErrLayerKeyRequestFailed: this node could not form a request (no
	// usable label); the caller's request was valid and may be repeated.
	ErrLayerKeyRequestFailed = errors.New("layer key: the request could not be formed")

	errKeyMaterialForeignLabel     = errors.New("key_material: the answer is for no waiting request")
	errKeyMaterialSubjectMismatch  = errors.New("key_material: the answer names another node than the one asked")
	errKeyMaterialKeyMismatch      = errors.New("key_material: the answer is not the announced key")
	errKeyMaterialKeyInvalid       = errors.New("key_material: the answered key is not usable")
	errKeyMaterialNotServed        = errors.New("key_material: this node serves no key of that kind and generation")
	errKeyMaterialRateLimited      = errors.New("key_material: request rate limited")
	errKeyMaterialNoIngressChannel = errors.New("key_material: the request has no incoming channel")
	errKeyMaterialUnexpectedMode   = errors.New("key_material: unexpected mode")
)

// layerKeySlot names one key this node may serve.
type layerKeySlot struct {
	kind domain.LayerKind
	gen  domain.LayerGeneration
}

// servedLayerKeyAnswers are the answers this node gives, encoded once:
// the keys are public and deterministic, so deriving them per request
// would only turn a request into CPU work for whoever sends it.
type servedLayerKeyAnswers map[layerKeySlot][]byte

// Only the published generation is served. Earlier keys are for local archive reads.
func servedLayerKeys(id *identity.Identity, network domain.NetworkID) (servedLayerKeyAnswers, error) {
	gen := domain.PublishedGeneration(network)
	key, err := id.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, gen)
	if err != nil {
		return nil, fmt.Errorf("key_material: derive the served key of generation %d: %w", uint64(gen), err)
	}
	answer, err := protocol.KeyMaterialResponse{Key: key}.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("key_material: encode the served key of generation %d: %w", uint64(gen), err)
	}
	return servedLayerKeyAnswers{{kind: key.Kind, gen: key.Gen}: answer}, nil
}

// layerKeyTimers is where a fetch waits. Production waits on the runtime's
// timers; a test fires them at once and records what was waited for.
type layerKeyTimers interface {
	After(d time.Duration) <-chan time.Time
}

type runtimeLayerKeyTimers struct{}

func (runtimeLayerKeyTimers) After(d time.Duration) <-chan time.Time { return time.After(d) }

// layerKeyJitter spreads a pause uniformly over ±25 %.
func layerKeyJitter(pause time.Duration) time.Duration {
	return pause*3/4 + time.Duration(mathrand.Int64N(int64(pause)/2+1))
}

// layerKeyExchangeOpts collects what the exchange is built from.
type layerKeyExchangeOpts struct {
	// Local is this node's identity; a fetch from it is refused.
	Local domain.PeerIdentity
	// Served are this node's answers; empty when the node serves none.
	Served servedLayerKeyAnswers
	// Clock drives the rate limit of the answering side.
	Clock func() time.Time
	// Timers is where a fetch waits for answers and pauses.
	Timers layerKeyTimers
	// Jitter spreads a retry pause.
	Jitter func(time.Duration) time.Duration
	// Labels is the entropy the request labels are drawn from.
	Labels io.Reader
}

// layerKeyCall is one fetch in flight. key is written once, under the
// exchange's mu, right before done is closed; the fetch reads it after done.
type layerKeyCall struct {
	target domain.PeerIdentity
	want   domain.LayerKeyAnnouncement
	labels []domain.PeerIdentity
	done   chan struct{}
	key    domain.LayerPublicKey
	closed bool
}

// layerKeyExchange is both ends of key_material on this node.
//
// mu is a leaf: it guards the rate-limit buckets and the table of calls in
// flight, nothing is called under it but the clock (a pure time source),
// no domain mutex of Service is held around it or taken under it, and no
// I/O happens under it — the answer leaves through the pipeline after the
// handler returned, and a request leaves after the call is registered.
type layerKeyExchange struct {
	local  domain.PeerIdentity
	served servedLayerKeyAnswers
	clock  func() time.Time
	timers layerKeyTimers
	jitter func(time.Duration) time.Duration
	labels io.Reader

	mu         sync.Mutex
	requesters cappedTokenBuckets[datagram.ChannelID]
	global     tokenBucket
	pending    map[domain.PeerIdentity]*layerKeyCall
	calls      int
}

func newLayerKeyExchange(opts layerKeyExchangeOpts) (*layerKeyExchange, error) {
	switch {
	case opts.Local.IsZero():
		return nil, errors.New("key_material: the exchange needs the local identity")
	case opts.Clock == nil || opts.Timers == nil || opts.Jitter == nil || opts.Labels == nil:
		return nil, errors.New("key_material: the exchange needs a clock, timers, a jitter and a label source")
	}
	return &layerKeyExchange{
		local:      opts.Local,
		served:     opts.Served,
		clock:      opts.Clock,
		timers:     opts.Timers,
		jitter:     opts.Jitter,
		labels:     opts.Labels,
		requesters: newCappedTokenBuckets[datagram.ChannelID](keyMaterialRequesterPolicy, maxKeyMaterialRequesterBuckets),
		global:     tokenBucket{tokens: keyMaterialGlobalPolicy.burst, lastRefill: opts.Clock()},
		pending:    make(map[domain.PeerIdentity]*layerKeyCall),
	}, nil
}

// newServiceLayerKeyExchange builds the exchange of svc. A node that
// accepts no direct messages serves no key: a key handed out invites
// messages it would refuse.
func newServiceLayerKeyExchange(svc *Service, network domain.NetworkID, local domain.PeerIdentity, clock func() time.Time, timers layerKeyTimers) (*layerKeyExchange, error) {
	var served servedLayerKeyAnswers
	if !svc.cfg.DisableDirectMessages {
		var err error
		if served, err = servedLayerKeys(svc.identity, network); err != nil {
			return nil, err
		}
	}
	return newLayerKeyExchange(layerKeyExchangeOpts{
		Local:  local,
		Served: served,
		Clock:  clock,
		Timers: timers,
		Jitter: layerKeyJitter,
		Labels: rand.Reader,
	})
}

// registerLayerKeyExchange registers key_material with x as its only
// authorizer and handler.
func registerLayerKeyExchange(types *datagram.TypeRegistry, x *layerKeyExchange) error {
	return types.Register(datagram.TypeRegistration{
		DType:     domain.DTypeKeyMaterial,
		Modes:     []domain.DatagramMode{domain.DatagramModeRequest, domain.DatagramModeResponse},
		Classes:   []domain.DatagramClass{domain.DatagramClassControl},
		AnswersTo: []domain.DType{domain.DTypeKeyMaterial},
		Payload:   datagram.PayloadSchema{Name: "key_material", Version: protocol.KeyMaterialVersion},
		// The answer proves itself: its kid is signed in the owner's record,
		// so whoever relayed it, a forged key does not hash to that kid. The
		// request carries nothing worth proving. Requiring a proven
		// neighbour would refuse every exchange over a dialled session.
		SenderProof: datagram.SenderIndependentOfIngress,
		Authorizer:  x,
		Handler:     x,
	})
}

// ---------------------------------------------------------------------------
// The authorizer and the handler of the type
// ---------------------------------------------------------------------------

// Authorize runs before the pipeline takes any slot. A request is judged
// by the request rules only and an answer by the answer rules only, so
// neither can be refused by the other's checks.
func (x *layerKeyExchange) Authorize(_ context.Context, delivery datagram.DeliveryContext, payload []byte) datagram.AuthorizationDecision {
	var err error
	switch delivery.Header().Mode() {
	case domain.DatagramModeRequest:
		_, err = parseKeyMaterialRequest(payload)
	case domain.DatagramModeResponse:
		_, _, err = x.verifyAnswer(delivery.Header(), payload)
	default:
		err = errKeyMaterialUnexpectedMode
	}
	if err != nil {
		return datagram.Reject(err)
	}
	return datagram.Accept()
}

// Handle is reached only for what Authorize accepted.
func (x *layerKeyExchange) Handle(_ context.Context, delivery datagram.DeliveryContext, payload []byte) datagram.HandlerResult {
	switch delivery.Header().Mode() {
	case domain.DatagramModeRequest:
		return x.answerRequest(delivery, payload)
	case domain.DatagramModeResponse:
		return x.consumeAnswer(delivery.Header(), payload)
	default:
		return datagram.RejectDelivery(errKeyMaterialUnexpectedMode)
	}
}

func parseKeyMaterialRequest(payload []byte) (protocol.KeyMaterialRequest, error) {
	var request protocol.KeyMaterialRequest
	if err := request.UnmarshalBinary(payload); err != nil {
		return protocol.KeyMaterialRequest{}, fmt.Errorf("key_material request: %w", err)
	}
	return request, nil
}

// answerRequest spends the requester's and the global token and hands the
// precomputed answer to the pipeline, which sends it after this returns.
// A request that would not be answered anyway spends nothing.
func (x *layerKeyExchange) answerRequest(delivery datagram.DeliveryContext, payload []byte) datagram.HandlerResult {
	request, err := parseKeyMaterialRequest(payload)
	if err != nil {
		return datagram.RejectDelivery(err)
	}
	answer, served := x.served[layerKeySlot{kind: request.Kind, gen: request.Gen}]
	if !served {
		return datagram.RejectDelivery(errKeyMaterialNotServed)
	}
	channel, known := delivery.IncomingPeer().Channel()
	if !known {
		return datagram.RejectDelivery(errKeyMaterialNoIngressChannel)
	}
	if !x.takeAnswerToken(channel) {
		// Failed, not rejected: the same request may be answered once the
		// buckets refill, so its replay key must not be committed.
		return datagram.FailDelivery(errKeyMaterialRateLimited)
	}
	label, _ := delivery.Header().Label()
	log.Debug().Str("label", label.Raw().String()).Uint64("gen", uint64(request.Gen)).Msg("key_material_answered")
	return datagram.AcceptWithAnswer(domain.DTypeKeyMaterial, answer)
}

// takeAnswerToken spends one token of channel and one global token, or
// nothing when either is empty.
func (x *layerKeyExchange) takeAnswerToken(channel datagram.ChannelID) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	now := x.clock()
	bucket, ok := x.requesters.bucket(channel, now)
	if !ok {
		return false
	}
	x.global.refill(keyMaterialGlobalPolicy, now)
	if bucket.tokens < 1 || x.global.tokens < 1 {
		return false
	}
	bucket.tokens--
	x.global.tokens--
	return true
}

// verifyAnswer checks an answer against the call waiting on its label: the
// label belongs to a call in flight, the answer names the node asked, and
// the key parses, is the announced one (kind, generation, SHA-256(ek) =
// kid) and is a usable encapsulation key. It changes nothing.
func (x *layerKeyExchange) verifyAnswer(header datagram.DeliveryHeader, payload []byte) (*layerKeyCall, domain.LayerPublicKey, error) {
	call, err := x.waitingCall(header)
	if err != nil {
		return nil, domain.LayerPublicKey{}, err
	}
	var response protocol.KeyMaterialResponse
	if err := response.UnmarshalBinary(payload); err != nil {
		return nil, domain.LayerPublicKey{}, fmt.Errorf("key_material answer: %w", err)
	}
	if !call.want.Names(response.Key) {
		return nil, domain.LayerPublicKey{}, errKeyMaterialKeyMismatch
	}
	if err := layered.CheckRecipientKey(response.Key); err != nil {
		return nil, domain.LayerPublicKey{}, fmt.Errorf("%w: %w", errKeyMaterialKeyInvalid, err)
	}
	return call, response.Key, nil
}

// waitingCall finds the call an answer is for. target and want of a call
// never change after it is opened, so they are read after mu is released.
func (x *layerKeyExchange) waitingCall(header datagram.DeliveryHeader) (*layerKeyCall, error) {
	label, labelled := header.Label()
	subject, named := header.Subject()
	if !labelled || !named {
		return nil, errKeyMaterialForeignLabel
	}
	x.mu.Lock()
	call := x.pending[label.Raw()]
	x.mu.Unlock()
	switch {
	case call == nil:
		return nil, errKeyMaterialForeignLabel
	case call.target != subject:
		return nil, errKeyMaterialSubjectMismatch
	default:
		return call, nil
	}
}

// consumeAnswer completes the call. The checks are repeated because the
// call may have ended between the authorizer and the handler; an answer for
// a call already completed changes nothing.
func (x *layerKeyExchange) consumeAnswer(header datagram.DeliveryHeader, payload []byte) datagram.HandlerResult {
	call, key, err := x.verifyAnswer(header, payload)
	if err != nil {
		return datagram.RejectDelivery(err)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if call.closed {
		return datagram.RejectDelivery(errKeyMaterialForeignLabel)
	}
	select {
	case <-call.done:
	default:
		call.key = key
		close(call.done)
	}
	return datagram.AcceptDelivery()
}

// ---------------------------------------------------------------------------
// The asking side
// ---------------------------------------------------------------------------

// keyMaterialSendResult is what the asking side needs from one send.
type keyMaterialSendResult struct {
	nextHop      domain.PeerIdentity
	queued       bool
	nextHopKnown bool
}

// layerKeyFetch is one fetch as the exchange runs it.
type layerKeyFetch struct {
	target    domain.PeerIdentity
	want      domain.LayerKeyAnnouncement
	firstHops datagram.PreferredFirstHops
	send      func(ctx context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult
}

// RequestLayerKey fetches target's layer key named by want, which the
// caller read from target's signed identity record. The key is returned
// only when SHA-256(ek) equals want.KID and it is a usable encapsulation
// key, so whoever relays the answer cannot substitute it.
//
// The call sends up to three requests, each with a fresh label, waits two
// seconds for each and pauses about one and two seconds between them; a
// valid answer to any of its labels ends it. It fails with
// ErrLayerKeyChannelUnavailable without the datagram plane,
// ErrLayerKeyRequestInvalid or ErrLayerKeyRequestsBusy before sending
// anything, ErrLayerKeyRequestFailed when this node could not form a
// request, ErrLayerKeyNotReceived when the budget ran out, or the error of
// ctx (or of the node stopping).
func (s *Service) RequestLayerKey(ctx context.Context, target domain.PeerIdentity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
	if want.Gen != domain.MainnetLayerGeneration {
		return domain.LayerPublicKey{}, ErrLayerKeyRequestInvalid
	}
	if s.dhtPrimary() {
		result, err := s.EnsureLayerKey(ctx, domain.LayerKeyRequest{
			Network: s.LayerNetwork(), Peer: target, Kind: want.Kind, Pinned: domain.Some(want),
		})
		key, _ := result.Key.Get()
		return key, err
	}
	return s.requestMeshLayerKey(ctx, target, want)
}

// Keep the fallback below RequestLayerKey, which itself prefers D4.
func (s *Service) requestMeshLayerKey(ctx context.Context, target domain.PeerIdentity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
	layer := s.datagramLayer()
	if layer == nil || layer.pipeline == nil || layer.layerKeys == nil {
		return domain.LayerPublicKey{}, ErrLayerKeyChannelUnavailable
	}
	// Ending the call's context also frees the reverse slots of its
	// requests (CancelRequestOnContextDone), so a call that returned leaves
	// no state behind in the layer either.
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopWithNode := context.AfterFunc(s.runCtx, cancel)
	defer stopWithNode()
	return layer.layerKeys.fetch(callCtx, layerKeyFetch{
		target:    target,
		want:      want,
		firstHops: s.preferredFirstHops(),
		send: func(ctx context.Context, opts datagram.LocalSendOpts) keyMaterialSendResult {
			outcome := layer.pipeline.SendLocal(ctx, datagram.LocalSenderKeyMaterial, opts)
			hop, known := outcome.NextHop()
			return keyMaterialSendResult{queued: outcome.Kind() == datagram.SendQueued, nextHop: hop, nextHopKnown: known}
		},
	})
}

// fetch runs the budget of one call.
func (x *layerKeyExchange) fetch(ctx context.Context, req layerKeyFetch) (domain.LayerPublicKey, error) {
	if err := x.checkFetch(req.target, req.want); err != nil {
		return domain.LayerPublicKey{}, err
	}
	payload, err := protocol.KeyMaterialRequest{Kind: req.want.Kind, Gen: req.want.Gen}.MarshalBinary()
	if err != nil {
		return domain.LayerPublicKey{}, fmt.Errorf("%w: %w", ErrLayerKeyRequestInvalid, err)
	}
	call, err := x.openCall(req.target, req.want)
	if err != nil {
		return domain.LayerPublicKey{}, err
	}
	defer x.closeCall(call)

	avoid := datagram.NoAvoidedNextHop()
	for attempt := 0; attempt < layerKeyRequestsPerCall; attempt++ {
		if attempt > 0 {
			answered, err := x.await(ctx, call, x.jitter(layerKeyRetryPauses[attempt-1]))
			if answered || err != nil {
				return call.result(answered, err)
			}
		}
		if err := ctx.Err(); err != nil {
			return domain.LayerPublicKey{}, err
		}
		sent, err := x.sendRequest(ctx, call, req, payload, attempt, avoid)
		if err != nil {
			return domain.LayerPublicKey{}, err
		}
		if sent.nextHopKnown && !sent.nextHop.IsZero() {
			avoid = datagram.AvoidNextHop(sent.nextHop)
		}
		if !sent.queued {
			continue
		}
		answered, err := x.await(ctx, call, layerKeyAnswerWait)
		if answered || err != nil {
			return call.result(answered, err)
		}
	}
	log.Debug().Str("target", req.target.String()).Msg("layer_key_not_received")
	return domain.LayerPublicKey{}, ErrLayerKeyNotReceived
}

// checkFetch refuses what could never yield a key worth waiting for.
func (x *layerKeyExchange) checkFetch(target domain.PeerIdentity, want domain.LayerKeyAnnouncement) error {
	switch {
	case target.IsZero():
		return fmt.Errorf("%w: no target", ErrLayerKeyRequestInvalid)
	case target == x.local:
		return fmt.Errorf("%w: the target is this node", ErrLayerKeyRequestInvalid)
	}
	if err := want.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrLayerKeyRequestInvalid, err)
	}
	if err := want.Gen.RequireSupported(); err != nil {
		return fmt.Errorf("%w: %w", ErrLayerKeyRequestInvalid, err)
	}
	return nil
}

// sendRequest registers a fresh label for call and then sends the request.
// The label is registered first because the answer can overtake the
// return of the send.
func (x *layerKeyExchange) sendRequest(
	ctx context.Context,
	call *layerKeyCall,
	req layerKeyFetch,
	payload []byte,
	attempt int,
	avoid datagram.AvoidedNextHop,
) (keyMaterialSendResult, error) {
	label, err := x.addLabel(call)
	if err != nil {
		return keyMaterialSendResult{}, err
	}
	frame := protocol.DatagramFrame{
		Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeRequest, Class: domain.DatagramClassControl,
		Src: label, Dst: req.target, TTL: domain.DatagramDefaultMaxHops, RoutePolicy: domain.RoutePolicyBest,
		DType: domain.DTypeKeyMaterial, Payload: payload,
	}
	opts := datagram.LocalSendOpts{Frame: frame, FirstHop: req.firstHops, CancelRequestOnContextDone: true}
	if attempt > 0 {
		// A retry walks around the hop the previous request left through:
		// if that hop lost the answer, the best route would lose it again.
		frame.RoutePolicy = domain.RoutePolicyExplore
		opts = datagram.LocalSendOpts{Frame: frame, Avoid: avoid, CancelRequestOnContextDone: true}
	}
	sent := req.send(ctx, opts)
	log.Debug().Str("label", label.String()).Str("target", req.target.String()).
		Int("attempt", attempt+1).Bool("queued", sent.queued).Msg("layer_key_request_sent")
	return sent, nil
}

// await waits up to d for call to be answered. An answer that is already
// there wins over the timer and over ctx, and an answer that landed together
// with the deadline still counts.
func (x *layerKeyExchange) await(ctx context.Context, call *layerKeyCall, d time.Duration) (bool, error) {
	if call.answered() {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-call.done:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	case <-x.timers.After(d):
		return call.answered(), nil
	}
}

// result is what a fetch returns once await decided. The key is read only
// for an answered call: done was closed after the handler wrote the key
// under the exchange's mutex, so that close orders the read after the
// write. An unanswered call — the caller's context ended — may be answered
// at this very moment, so its key is not touched at all.
func (c *layerKeyCall) result(answered bool, err error) (domain.LayerPublicKey, error) {
	if !answered {
		return domain.LayerPublicKey{}, err
	}
	return c.key, nil
}

func (c *layerKeyCall) answered() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// openCall reserves a place in the bounded table of calls.
func (x *layerKeyExchange) openCall(target domain.PeerIdentity, want domain.LayerKeyAnnouncement) (*layerKeyCall, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.calls >= maxLayerKeyCalls {
		return nil, ErrLayerKeyRequestsBusy
	}
	x.calls++
	return &layerKeyCall{target: target, want: want, done: make(chan struct{})}, nil
}

// addLabel draws a fresh random label and makes call wait on it.
func (x *layerKeyExchange) addLabel(call *layerKeyCall) (domain.PeerIdentity, error) {
	var label domain.PeerIdentity
	if _, err := io.ReadFull(x.labels, label[:]); err != nil {
		return domain.PeerIdentity{}, fmt.Errorf("%w: draw a label: %w", ErrLayerKeyRequestFailed, err)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, taken := x.pending[label]; taken || label.IsZero() {
		return domain.PeerIdentity{}, fmt.Errorf("%w: the drawn label is not usable", ErrLayerKeyRequestFailed)
	}
	x.pending[label] = call
	call.labels = append(call.labels, label)
	return label, nil
}

// closeCall forgets every label of call and frees its place. An answer
// arriving later finds no call and changes nothing.
func (x *layerKeyExchange) closeCall(call *layerKeyCall) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, label := range call.labels {
		delete(x.pending, label)
	}
	call.closed = true
	x.calls--
}
