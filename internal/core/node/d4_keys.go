package node

import (
	"bufio"
	"context"
	"crypto/mlkem"
	"encoding/json"
	"net"
	"time"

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

func (s *Service) d4AnswerKeys(conn net.Conn, network domain.NetworkID) {
	record, body := s.recordForNetwork(network)
	if s.cfg.DisableDirectMessages || !body.DM {
		return
	}
	key, err := s.identity.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.PublishedGeneration(network))
	if err != nil {
		return
	}
	material, err := (protocol.KeyMaterialResponse{Key: key}).MarshalBinary()
	if err == nil {
		_ = json.NewEncoder(conn).Encode(d4Keys{Record: record, Material: material})
	}
}

func (s *Service) d4ResolveKeys(parent context.Context, req domain.LayerKeyRequest) (domain.LayerKeyResult, bool) {
	ctx, cancel := context.WithTimeout(parent, d4Lifetime)
	defer cancel()
	stop := context.AfterFunc(s.runCtx, cancel)
	defer stop()
	var result domain.LayerKeyResult
	_ = s.dialD4(ctx, req.Peer, 2, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer, packet d4Message) {
		if ctx.Err() != nil || peer.Identity != req.Peer {
			return
		}
		packet.Message = protocol.Frame{Type: d4GetKeys}
		if err := json.NewEncoder(conn).Encode(packet); err != nil {
			return
		}
		raw, err := bufio.NewReaderSize(conn, domain.MaxIdentityRecordBytes+2048).ReadSlice('\n')
		var answer d4Keys
		if err != nil || json.Unmarshal(raw, &answer) != nil || ctx.Err() != nil {
			return
		}
		result = s.adoptD4KeysFor(req, answer, domain.PeerNetwork(peer.Intro.Version))
	})
	return result, result.Key.Present()
}

// Only positive answers can affect the contact. Validate the entire pair
// before publishing even the box key. Absence, a stale record or a pin
// conflict cannot authorize sending a classic-only message.
func (s *Service) d4AdoptKeys(req domain.LayerKeyRequest, answer d4Keys) domain.LayerKeyResult {
	return s.adoptD4KeysFor(req, answer, req.Network)
}
func (s *Service) adoptD4KeysFor(req domain.LayerKeyRequest, answer d4Keys, network domain.NetworkID) domain.LayerKeyResult {
	var material protocol.KeyMaterialResponse
	if req.Network != s.LayerNetwork() || req.Kind != domain.LayerKindMLKEM768 || material.UnmarshalBinary(answer.Material) != nil {
		return domain.LayerKeyResult{}
	}
	body, err := protocol.VerifyIdentityRecord(answer.Record, network, req.Peer)
	if err != nil || !body.DM {
		return domain.LayerKeyResult{}
	}
	advertised, ok := body.LayerKeys.ForKind(req.Kind).BestSupported()
	if !ok || material.Key.Gen != domain.PublishedGeneration(network) || !advertised.Names(material.Key) {
		return domain.LayerKeyResult{}
	}
	if pin, pinned := req.Pinned.Get(); pinned && material.Key.Gen <= pin.Gen && !pin.Names(material.Key) {
		return domain.LayerKeyResult{}
	}
	if _, err := mlkem.NewEncapsulationKey768(material.Key.EK); err != nil {
		return domain.LayerKeyResult{}
	}
	view, err := s.adoptLiveLayerRecord(network, answer.Record, body, time.Now())
	if err != nil {
		return domain.LayerKeyResult{}
	}
	return domain.LayerKeyResult{Record: domain.Some(view), Key: domain.Some(material.Key)}
}
