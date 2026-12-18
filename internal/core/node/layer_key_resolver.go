package node

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layer_key_resolver.go is the node's half of resolving a contact's layer
// key for the service that owns the contact's layer requirement
// (docs/protocol/layered-encryption.md, "Resolving a contact's layer key").
// The node keeps nothing of the requirement: it asks the contact's own node
// for its record, falls back to the verified record of its trust store,
// fetches the key over key_material, and hands all of it back with every
// part that may be missing stated as missing.
//
// Locking: no domain mutex of Service is held across any step. The live
// question runs on the target-proof registry, whose leaf mutex is released
// before the question goes out (target_proof_probe.go); its answer enters
// the trust store through importVerifiedIdentityRecord, the sink every
// verified record takes; the stored record is read under the trust store's
// own read lock and copied out; the fetch runs on the layer-key exchange,
// whose leaf mutex is released before any request goes out
// (layer_key_exchange.go).

// layerRecordLiveAnswerWait bounds the live question of one resolution,
// the same as one key_material request: the owner answers both from memory.
const layerRecordLiveAnswerWait = 2 * time.Second

var (
	// ErrLayerKeyRecordUnknown: the trust store holds no verified record of
	// the contact and the request names no pinned key, so there is no kid
	// to ask for. Nothing was sent; the contact's layer is unknown.
	ErrLayerKeyRecordUnknown = errors.New("layer key: no verified record of the contact and no pinned key")
	// ErrLayerKeyNotAnnounced: the contact's record lists no key of the kind
	// this build reads, and the request names no pinned key. Nothing was
	// sent; the record is in the result for the service to classify.
	ErrLayerKeyNotAnnounced = errors.New("layer key: the contact's record announces no key this build reads")

	// errLiveLayerRecordOutdated: the contact answered live, but with a
	// record that is not the best one the trust store holds — older, or
	// another record under the same seq. Such an answer is not the
	// contact's current statement, so it is not stated as live.
	errLiveLayerRecordOutdated = errors.New("layer key: the live answer is not the best known record")
	// errLiveLayerRecordNotAdopted: the trust store did not take the live
	// answer. Without it the answer is not stated as live: a signal the
	// store does not back would be lost at the next read.
	errLiveLayerRecordNotAdopted = errors.New("layer key: the live answer did not reach the trust store")
)

// LayerNetwork is the network this node's trust store and layer key
// exchange serve: a resolution asked for any other is refused, and a
// layered envelope is bound to it.
func (s *Service) LayerNetwork() domain.NetworkID {
	return domain.NetworkID(networkName)
}

// OwnLayerKey is this node's own layer key of the generation its identity
// record announces: the author's copy of a layered message is sealed under
// it, so the author reads its history back with the key it publishes.
func (s *Service) OwnLayerKey() (domain.LayerPublicKey, error) {
	return s.identity.LayerEncapsulationKey(s.LayerNetwork(), domain.LayerKindMLKEM768, selfRecordLayerKeyGeneration)
}

// VerifiedRecord returns the contact's verified identity record stored for
// network, with the moment it was stored. The bool is false when the trust
// store holds none.
//
// The view states a live answer only when the stored record is the one the
// contact pushed itself over its own session (push_identity), at the moment
// of that push (layer_record_push_origin.go). A record from any other
// holder states none; the answer to a lookup is stated by the lookup that
// received it (EnsureLayerKey).
func (s *Service) VerifiedRecord(network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, bool) {
	body, storedAt, found := s.trust.storedRecordFor(network, peer)
	if !found && network == domain.MainnetID {
		network = domain.LegacyMainnetID
		body, storedAt, found = s.trust.storedRecordFor(network, peer)
	}
	if !found {
		return domain.VerifiedRecordView{}, false
	}
	view := domain.VerifiedRecordView{
		Mainnet:   body.Mainnet,
		Peer:      body.Address,
		Seq:       body.Seq,
		LayerKeys: body.LayerKeys,
		StoredAt:  storedAt,
	}
	if pushedAt, pushed := s.ownSessionPushes.answeredAt(network, body.Address, body.Seq); pushed {
		view.LiveAnswer = domain.TimeOf(pushedAt)
	}
	return view, true
}

// storedRecordFor is recordFor with the moment the record was accepted. The
// body is a copy: nothing the caller does reaches the store.
func (s *trustStore) storedRecordFor(network domain.NetworkID, identity domain.PeerIdentity) (protocol.IdentityRecordBody, time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	stored, ok := s.recordLocked(trustRecordKey{network: network.String(), address: identity.String()})
	if !ok {
		return protocol.IdentityRecordBody{}, time.Time{}, false
	}
	return cloneIdentityRecordBody(stored.body), stored.storedAt, true
}

// EnsureLayerKey resolves the contact's layer key of the request's kind in
// two steps, and returns what each step found:
//
//   - A: the contact's verified record — first asked of the contact's own
//     node with a target_proof over this attempt (a live answer: adopted
//     into the trust store, and stated in the view with its moment while it
//     is the best record the store holds), otherwise the one the trust
//     store holds, which states no live answer;
//   - B: the key over key_material — by the request's pinned kid when it
//     has one, otherwise by the best generation the record announces —
//     accepted only when SHA-256(ek) is that kid.
//
// A live answer listing the kind is a positive signal through the trust
// store; one without it is the negative signal the service counts.
//
// The outcomes are distinct: a record and a key; a record without a key
// (B failed — its error is returned: ErrLayerKeyChannelUnavailable without
// the datagram plane, ErrLayerKeyNotReceived after the call's budget,
// ErrLayerKeyRequestsBusy when the node's calls are all in flight, the
// context's error); a key without a record (the pin was fetched although
// the trust store no longer holds the record); and nothing
// (ErrLayerKeyRecordUnknown, ErrLayerKeyNotAnnounced — no kid to ask for,
// nothing sent). A request the node cannot serve — malformed, or for
// another network than the node's — fails with ErrLayerKeyRequestInvalid
// before either step.
//
// On XOR nodes first ask the authenticated target for the record and
// key together. Reserve at least half the caller's time for mesh repair.
func (s *Service) EnsureLayerKey(ctx context.Context, request domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
	resolver := layerKeyResolution{
		network: s.LayerNetwork(),
		live:    s.liveLayerRecord,
		record:  s.VerifiedRecord,
		fetch:   s.RequestLayerKey,
	}
	if s.dhtPrimary() && s.runCtx != nil && !s.isSelfIdentity(request.Peer) {
		resolver.primary = s.d4ResolveKeys
	}
	return resolver.ensure(ctx, request)
}

// liveLayerRecord asks the contact's own node for its record, with a proof
// over this attempt, and adopts the answer (adoptLiveLayerRecord).
func (s *Service) liveLayerRecord(ctx context.Context, network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, error) {
	asked, err := s.askTargetProof(ctx, targetProofQuestion{
		purpose: targetProofLayerRecord,
		target:  peer,
		admits:  admitsAnyRecord,
		wait:    layerRecordLiveAnswerWait,
	})
	if err != nil {
		return domain.VerifiedRecordView{}, err
	}
	// The authorizer verified these very bytes against the question; they
	// are read again here because a verified record is a value, not a
	// promise the handler path keeps.
	answer, err := protocol.ParsePostIdentityPayload(asked.payload)
	if err != nil {
		return domain.VerifiedRecordView{}, fmt.Errorf("layer key: read the live answer of %s: %w", peer, err)
	}
	if answer.Record.Version == domain.IdentityRecordVersion && network == domain.MainnetID {
		network = domain.LegacyMainnetID
	}
	body, err := protocol.VerifyIdentityRecord(answer.Record, network, peer)
	if err != nil {
		return domain.VerifiedRecordView{}, fmt.Errorf("layer key: verify the live answer of %s: %w", peer, err)
	}
	return s.adoptLiveLayerRecord(network, answer.Record, body, asked.answeredAt)
}

// adoptLiveLayerRecord puts a record the contact's own node answered with
// into the trust store and returns the stored view, stated as answered
// live at answeredAt — but only while it is the best record the store
// holds: an older answer, or another record under the same seq, is not the
// contact's current statement and fails with errLiveLayerRecordOutdated.
func (s *Service) adoptLiveLayerRecord(network domain.NetworkID, record protocol.SignedIdentityRecord, body protocol.IdentityRecordBody, answeredAt time.Time) (domain.VerifiedRecordView, error) {
	outcome, err := s.importVerifiedIdentityRecord(network, record, body)
	if err != nil {
		return domain.VerifiedRecordView{}, fmt.Errorf("%w: %w", errLiveLayerRecordNotAdopted, err)
	}
	if !outcome.Accepted() && outcome != domain.IdentityRecordMergeDuplicate {
		return domain.VerifiedRecordView{}, fmt.Errorf("%w: merge %s", errLiveLayerRecordOutdated, outcome)
	}
	// A newer record may have merged between the import and this read; the
	// live answer is then no longer the best known one.
	stored, found := s.VerifiedRecord(network, body.Address)
	if !found || stored.Seq != body.Seq {
		return domain.VerifiedRecordView{}, fmt.Errorf("%w: the store moved on", errLiveLayerRecordOutdated)
	}
	stored.LiveAnswer = domain.TimeOf(answeredAt)
	return stored, nil
}

// layerKeyResolution is the chain EnsureLayerKey runs, with its steps as
// values so each outcome can be driven on its own.
type layerKeyResolution struct {
	primary func(context.Context, domain.LayerKeyRequest) (domain.LayerKeyResult, bool)
	// network is the node's own network: the only one its trust store and
	// its key exchange serve.
	network domain.NetworkID
	live    func(ctx context.Context, network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, error)
	record  func(network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, bool)
	fetch   func(ctx context.Context, target domain.PeerIdentity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error)
}

func (r layerKeyResolution) ensure(ctx context.Context, request domain.LayerKeyRequest) (domain.LayerKeyResult, error) {
	if _, err := domain.NewLayerKeyRequest(request.Network, request.Peer, request.Kind, request.Pinned); err != nil {
		return domain.LayerKeyResult{}, fmt.Errorf("%w: %w", ErrLayerKeyRequestInvalid, err)
	}
	if request.Network != r.network {
		return domain.LayerKeyResult{}, fmt.Errorf("%w: network %s is not this node's", ErrLayerKeyRequestInvalid, request.Network)
	}
	if err := ctx.Err(); err != nil {
		return domain.LayerKeyResult{}, err
	}

	if r.primary != nil {
		budget := peerRequestTimeout
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline)/2)
		}
		attempt, cancel := context.WithTimeout(ctx, budget)
		resolved, ok := r.primary(attempt, request)
		cancel()
		if ok {
			return resolved, nil
		}
		if err := ctx.Err(); err != nil {
			return domain.LayerKeyResult{}, err
		}
	}
	result := domain.LayerKeyResult{Record: r.findRecord(ctx, request)}
	want, err := layerKeyToFetch(request, result.Record)
	if err != nil {
		log.Debug().Str("peer", request.Peer.String()).Bool("record", result.Record.Present()).Err(err).Msg("layer_key_nothing_to_fetch")
		return result, err
	}

	key, err := r.fetch(ctx, request.Peer, want)
	if err != nil {
		log.Debug().Str("peer", request.Peer.String()).Uint64("gen", uint64(want.Gen)).Err(err).Msg("layer_key_not_resolved")
		return result, fmt.Errorf("layer key of %s: %w", request.Peer, err)
	}
	// The fetch already refuses an answer that is not the announced key;
	// asking again here keeps that true for every fetch this chain is
	// given, not only for the one it is given today.
	if !want.Names(key) {
		return result, fmt.Errorf("%w: the fetched key of %s is not the one asked for", ErrLayerKeyNotReceived, request.Peer)
	}
	result.Key = domain.Some(key)
	log.Debug().Str("peer", request.Peer.String()).Uint64("gen", uint64(want.Gen)).Bool("record", result.Record.Present()).Msg("layer_key_resolved")
	return result, nil
}

// findRecord is step A: the contact's live answer when it gives one, the
// trust store's record otherwise. A question the contact does not answer
// is no signal of any kind; it only leaves the stored record, which states
// no live answer.
func (r layerKeyResolution) findRecord(ctx context.Context, request domain.LayerKeyRequest) domain.Optional[domain.VerifiedRecordView] {
	live, err := r.live(ctx, request.Network, request.Peer)
	if err == nil {
		log.Debug().Str("peer", request.Peer.String()).Uint64("seq", uint64(live.Seq)).Msg("layer_record_answered_live")
		return domain.Some(live)
	}
	log.Debug().Str("peer", request.Peer.String()).Err(err).Msg("layer_record_no_live_answer")
	if stored, found := r.record(request.Network, request.Peer); found {
		return domain.Some(stored)
	}
	return domain.None[domain.VerifiedRecordView]()
}

// layerKeyToFetch is the key step B asks for: the pin when the service has
// one — a generation's key never changes, so the pin is the key whatever
// the record says now — otherwise the best generation the record lists.
func layerKeyToFetch(request domain.LayerKeyRequest, record domain.Optional[domain.VerifiedRecordView]) (domain.LayerKeyAnnouncement, error) {
	if pinned, present := request.Pinned.Get(); present {
		if view, ok := record.Get(); ok && request.Network == domain.MainnetID {
			if next, found := view.LayerKeys.ForKind(request.Kind).BestSupported(); found && next.Gen > pinned.Gen {
				return next, nil
			}
		}
		return pinned, nil
	}
	view, found := record.Get()
	if !found {
		return domain.LayerKeyAnnouncement{}, ErrLayerKeyRecordUnknown
	}
	announcement, listed := view.LayerKeys.ForKind(request.Kind).BestSupported()
	if !listed {
		return domain.LayerKeyAnnouncement{}, ErrLayerKeyNotAnnounced
	}
	return announcement, nil
}
