package node

import (
	"bufio"
	"context"
	"crypto/mlkem"
	"encoding/json"
	"errors"
	"net"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// Only inside the authenticated D4 session. The request names no third
// party. Its only possible answer is the serving node's own public data.
const d4GetKeys = "get_dm_keys_v1"

type d4Keys struct {
	Record   protocol.SignedIdentityRecord `json:"record"`
	Material []byte                        `json:"key_material"`
}

func (s *Service) d4AnswerKeys(conn net.Conn) {
	record, body := s.SelfIdentityRecord()
	if s.cfg.DisableDirectMessages || !body.DM {
		return
	}
	key, err := s.OwnLayerKey()
	if err != nil {
		return
	}
	material, err := (protocol.KeyMaterialResponse{Key: key}).MarshalBinary()
	if err == nil {
		_ = json.NewEncoder(conn).Encode(d4Keys{Record: record, Material: material})
	}
}

func (s *Service) d4ResolveKeys(parent context.Context, req domain.LayerKeyRequest) (domain.LayerKeyResult, bool) {
	if req.Network != s.LayerNetwork() || req.Kind != domain.LayerKindMLKEM768 || req.Peer.IsZero() || s.isSelfIdentity(req.Peer) || !s.d4CanOpen() {
		return domain.LayerKeyResult{}, false
	}
	ctx, cancel := context.WithTimeout(parent, d4Lifetime)
	defer cancel()
	stop := context.AfterFunc(s.runCtx, cancel)
	defer stop()
	// Reserve part of the caller's budget for the two v33 key requests.
	lookupCtx := ctx
	var meshReady func() bool
	if layer := s.datagramLayer(); layer != nil {
		deadline, _ := ctx.Deadline()
		remaining := time.Until(deadline)
		reserve := min(remaining/2, layerRecordLiveAnswerWait+layerKeyAnswerWait)
		var stopLookup context.CancelFunc
		lookupCtx, stopLookup = context.WithTimeout(ctx, remaining-reserve)
		defer stopLookup()
		meshReady = func() bool { return layer.meshKeysReachable(lookupCtx, req.Peer) }
	}
	lookup, first, secret, err := s.lookupD2(lookupCtx, req.Peer, true, 2, meshReady)
	if err != nil {
		if !d4LookupAllowsMesh(err) || ctx.Err() != nil || meshReady == nil {
			return domain.LayerKeyResult{}, false
		}
		// A refused start did not poll for a usable route. On timeout
		// lookupCtx may already be done, so use the reserved time below.
		if errors.Is(err, errD2Busy) && !meshReady() {
			return domain.LayerKeyResult{}, false
		}
		result := s.resolveMeshKeyPair(ctx, req)
		return result, result.Key.Present()
	}
	p := &d4Path{request: lookup.Request, down: first.core}
	if !s.d4Reserve(p) {
		return domain.LayerKeyResult{}, false
	}
	var result domain.LayerKeyResult
	s.d4Session(ctx, p, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
		if ctx.Err() != nil || peer.Identity != req.Peer {
			return
		}
		packet := d4Message{Secret: secret, Ticket: lookup.Answer, Message: protocol.Frame{Type: d4GetKeys}}
		if err := json.NewEncoder(conn).Encode(packet); err != nil {
			return
		}
		raw, err := bufio.NewReaderSize(conn, domain.MaxIdentityRecordBytes+2048).ReadSlice('\n')
		var answer d4Keys
		if err != nil || json.Unmarshal(raw, &answer) != nil || ctx.Err() != nil {
			return
		}
		result = s.d4AdoptKeys(req, answer)
	})
	return result, result.Key.Present()
}

func (layer *datagramLayer) meshKeysReachable(ctx context.Context, peer domain.PeerIdentity) bool {
	for _, kind := range []domain.DType{domain.DTypeGetIdentity, domain.DTypeKeyMaterial} {
		query, err := datagram.NewReachabilityQuery(datagram.ReachabilityQueryOpts{Dst: peer, DType: kind})
		if err != nil {
			return false
		}
		route, err := layer.scheduler.Reachable(ctx, query)
		if err != nil || !route.Reachable() {
			return false
		}
	}
	return true
}

// Check the pin against the current verified record. Reading the stored
// announcement supplies no fresh proof of identity.
func (s *Service) pinnedMeshRecord(req domain.LayerKeyRequest, pin domain.LayerKeyAnnouncement) (domain.VerifiedRecordView, bool) {
	body, storedAt, found := s.trust.storedRecordFor(req.Network, req.Peer)
	if !found || !body.DM || pin.Gen != domain.PublishedGeneration(req.Network) {
		return domain.VerifiedRecordView{}, false
	}
	if announced, ok := body.LayerKeys.ForKind(req.Kind).BestSupported(); !ok || announced != pin {
		return domain.VerifiedRecordView{}, false
	}
	return domain.VerifiedRecordView{Peer: body.Address, Seq: body.Seq, LayerKeys: body.LayerKeys, StoredAt: storedAt}, true
}

// An older XOR relay may have a route but no closer XOR neighbor.
func (s *Service) resolveMeshKeyPair(ctx context.Context, req domain.LayerKeyRequest) domain.LayerKeyResult {
	// A send may already have the signed announcement and its pin, but
	// lack the public key. Recheck the record after the network round trip.
	if pin, pinned := req.Pinned.Get(); pinned {
		if _, ok := s.pinnedMeshRecord(req, pin); ok {
			key, err := s.requestMeshLayerKey(ctx, req.Peer, pin)
			view, current := s.pinnedMeshRecord(req, pin)
			if err != nil || ctx.Err() != nil || !current || !pin.Names(key) {
				return domain.LayerKeyResult{}
			}
			return domain.LayerKeyResult{Record: domain.Some(view), Key: domain.Some(key)}
		}
	}
	question := targetProofQuestion{
		purpose: targetProofLayerRecord, target: req.Peer, admits: admitsAnyRecord, wait: layerRecordLiveAnswerWait,
	}
	proof, err := s.askTargetProof(ctx, question)
	// A new route can be visible locally before it works end to end.
	// Retry only an unanswered question, with a fresh label and no extra time.
	for attempt := 1; attempt < 3 && errors.Is(err, errTargetProofUnanswered) && ctx.Err() == nil; attempt++ {
		proof, err = s.askTargetProof(ctx, question)
	}
	if err != nil {
		return domain.LayerKeyResult{}
	}
	answer, err := protocol.ParsePostIdentityPayload(proof.payload)
	if err != nil {
		return domain.LayerKeyResult{}
	}
	body, err := protocol.VerifyIdentityRecord(answer.Record, req.Network, req.Peer)
	if err != nil || !body.DM {
		return domain.LayerKeyResult{}
	}
	want, ok := body.LayerKeys.ForKind(req.Kind).BestSupported()
	if !ok || want.Gen != domain.PublishedGeneration(req.Network) {
		return domain.LayerKeyResult{}
	}
	key, err := s.requestMeshLayerKey(ctx, req.Peer, want)
	if err != nil || ctx.Err() != nil {
		return domain.LayerKeyResult{}
	}
	return s.adoptLayerPair(req, answer.Record, body, key, proof.answeredAt)
}

// Only positive answers can affect the contact. Validate the entire pair
// before publishing even the box key. Absence, a stale record or a pin
// conflict cannot authorize sending a classic-only message.
func (s *Service) d4AdoptKeys(req domain.LayerKeyRequest, answer d4Keys) domain.LayerKeyResult {
	var material protocol.KeyMaterialResponse
	if req.Network != s.LayerNetwork() || req.Kind != domain.LayerKindMLKEM768 || material.UnmarshalBinary(answer.Material) != nil {
		return domain.LayerKeyResult{}
	}
	body, err := protocol.VerifyIdentityRecord(answer.Record, req.Network, req.Peer)
	if err != nil || !body.DM {
		return domain.LayerKeyResult{}
	}
	return s.adoptLayerPair(req, answer.Record, body, material.Key, time.Now())
}

func (s *Service) adoptLayerPair(req domain.LayerKeyRequest, record protocol.SignedIdentityRecord, body protocol.IdentityRecordBody, key domain.LayerPublicKey, answeredAt time.Time) domain.LayerKeyResult {
	advertised, ok := body.LayerKeys.ForKind(req.Kind).BestSupported()
	if !ok || key.Gen != domain.PublishedGeneration(req.Network) || !advertised.Names(key) {
		return domain.LayerKeyResult{}
	}
	if pin, pinned := req.Pinned.Get(); pinned && key.Gen <= pin.Gen && !pin.Names(key) {
		return domain.LayerKeyResult{}
	}
	if _, err := mlkem.NewEncapsulationKey768(key.EK); err != nil {
		return domain.LayerKeyResult{}
	}
	view, err := s.adoptLiveLayerRecord(req.Network, record, body, answeredAt)
	if err != nil {
		return domain.LayerKeyResult{}
	}
	return domain.LayerKeyResult{Record: domain.Some(view), Key: domain.Some(key)}
}
