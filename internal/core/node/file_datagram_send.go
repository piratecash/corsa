package node

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service/filerouter"
	"github.com/piratecash/corsa/internal/core/service/filetransfer"
)

// The zero value means receive_only. Only an explicit local selection can
// allocate per-peer state. Remote traffic never adds entries to this map.
type fileDatagramSender struct {
	mu     sync.Mutex
	canary map[domain.PeerIdentity]*fileCanaryPeer
	stats  FileTransportStats
}

type fileCanaryPeer struct {
	queued     map[fileActionKey]fileQueuedHop
	stalledAt  time.Time
	resolution string
	watermark  uint64
}

// Consecutive requests for different files or opposite directions must not
// erase each other's stall or next-hop history. Keep one slot per action and
// file. Even completed transfers awaiting a possible duplicate are bounded.
type fileActionKey struct {
	id     domain.FileID
	action domain.FileAction
}

type fileQueuedHop struct {
	body [sha256.Size]byte
	hop  domain.PeerIdentity
	at   time.Time
}

func fileActionOf(payload domain.FileCommandPayload) fileActionKey {
	var meta struct {
		ID domain.FileID `json:"file_id"`
	}
	// Only locally marshalled commands from the manager enter this adapter.
	// A malformed/oversize ID must not inflate retained retry state.
	if json.Unmarshal(payload.Data, &meta) != nil || !meta.ID.IsValid() {
		meta.ID = ""
	}
	return fileActionKey{meta.ID, payload.Command}
}

func (p *fileCanaryPeer) remember(a fileCommandAttempt, hop domain.PeerIdentity) {
	const historyLimit = 512
	if p.queued == nil {
		p.queued = make(map[fileActionKey]fileQueuedHop)
	}
	if _, ok := p.queued[a.fileActionKey]; !ok && len(p.queued) >= historyLimit {
		var oldest fileActionKey
		var first time.Time
		for k, v := range p.queued {
			if first.IsZero() || v.at.Before(first) {
				oldest, first = k, v.at
			}
		}
		delete(p.queued, oldest)
	}
	p.queued[a.fileActionKey] = fileQueuedHop{a.bodyKey, hop, time.Now()}
}

// SetFileDatagramCanary replaces the in-memory list. An empty list switches
// back to receive_only without changing any persisted transfer or session.
func (s *Service) SetFileDatagramCanary(peers ...domain.PeerIdentity) error {
	next := make(map[domain.PeerIdentity]*fileCanaryPeer, len(peers))
	for _, peer := range peers {
		if peer.IsZero() || s.isSelfIdentity(peer) {
			return errors.New("file datagram: invalid canary peer")
		}
		next[peer] = &fileCanaryPeer{}
	}
	f := &s.fileDatagrams
	f.mu.Lock()
	for peer := range next {
		if prev := f.canary[peer]; prev != nil {
			next[peer] = prev
		}
	}
	f.canary = next
	f.mu.Unlock()
	return nil
}

// FileTransportStats counts outbound attempts, never receipt or storage.
type FileTransportStats struct {
	CanaryPeers             int                          `json:"canary_peers"`
	Legacy                  map[domain.FileAction]uint64 `json:"file_command"`
	Datagram                map[domain.FileAction]uint64 `json:"file_transfer"`
	FallbackNoRoute         uint64                       `json:"fallback_no_route"`
	FallbackRejected        uint64                       `json:"fallback_rejected"`
	Retries                 uint64                       `json:"retries"`
	NextHopChanges          uint64                       `json:"next_hop_changes"`
	Stalls                  uint64                       `json:"stalls"`
	ReachabilityDifferences uint64                       `json:"reachability_differences"`
}

func (s *Service) FileTransportStats() FileTransportStats {
	f := &s.fileDatagrams
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.stats
	out.CanaryPeers = len(f.canary)
	out.Legacy = maps.Clone(out.Legacy)
	out.Datagram = maps.Clone(out.Datagram)
	return out
}

func (f *fileDatagramSender) countAttempt(action domain.FileAction, useDatagram bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stats.Legacy == nil {
		f.stats.Legacy = make(map[domain.FileAction]uint64)
		f.stats.Datagram = make(map[domain.FileAction]uint64)
	}
	if useDatagram {
		f.stats.Datagram[action]++
	} else {
		f.stats.Legacy[action]++
	}
}

// A proven, live direct declaration takes precedence over a record that
// may describe an older build. Otherwise only use the current verified
// record of the destination itself, never a relay's announcement.
func (s *Service) fileTypeConfirmed(layer *datagramLayer, peer domain.PeerIdentity, after time.Time) bool {
	if live, supports := s.fileDirectSupport(peer, after); live || !after.IsZero() || s.trust == nil {
		return supports
	}
	_, body, ok := s.trust.recordFor(layer.network, peer)
	return ok && body.DM && slices.Contains(body.DTypes.Types(), domain.DTypeFileTransfer)
}

// Check *all* live sessions before consulting records. Filtering by capability
// first would mistake a connected older build for an indirect destination.
func (s *Service) fileDirectSupport(peer domain.PeerIdentity, after time.Time) (live, supports bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	now := time.Now()
	for _, sess := range s.sessions {
		if sess == nil || sess.peerIdentity != peer || !s.peerSessionSendableLocked(sess, now) {
			continue
		}
		live = true
		if _, ok := sess.provenIdentity(); !ok || !hasCapability(sess.capabilities, domain.CapMeshDatagramV1) {
			continue
		}
		health := s.health[s.resolveHealthAddress(sess.address)]
		if (after.IsZero() || health != nil && health.LastConnectedAt.After(after)) && datagramDeclaredDTypes(sess.declarations).Supports(domain.DTypeFileTransfer) {
			return true, true
		}
	}
	s.forEachInboundConnLocked(func(info connInfo) bool {
		if info.identity != peer || !s.inboundConnSendableLocked(info, now) {
			return true
		}
		live = true
		if !s.connProvenLocked(info.id) || !info.HasCapability(domain.CapMeshDatagramV1) {
			return true
		}
		health := s.health[s.resolveHealthAddress(info.address)]
		supports = (after.IsZero() || health != nil && health.LastConnectedAt.After(after)) && s.sendableDeclarationsLocked(peerSendableConnection{inboundID: info.id}).Supports(domain.DTypeFileTransfer)
		return !supports
	})
	return live, supports
}

func (s *Service) fileCanary(layer *datagramLayer, peer domain.PeerIdentity) *fileCanaryPeer {
	if layer == nil {
		return nil
	}
	f := &s.fileDatagrams
	f.mu.Lock()
	p := f.canary[peer]
	if p == nil {
		f.mu.Unlock()
		return nil
	}
	stalled, resolution, watermark := p.stalledAt, p.resolution, p.watermark
	f.mu.Unlock()

	after := stalled
	if resolution != "" && s.identityResolver != nil {
		state, ok := s.identityResolver.StateByID(resolution)
		if ok && state.Target == peer && state.Lifecycle == domain.IdentityResolutionSucceeded && state.Authority == domain.IdentityAuthorityAuthoritative && state.AnswerAttemptGen > watermark {
			after = time.Time{}
		}
	}
	if !s.fileTypeConfirmed(layer, peer, after) {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.canary[peer] != p || !p.stalledAt.Equal(stalled) {
		return nil
	}
	p.stalledAt = time.Time{}
	p.resolution = ""
	return p
}

// Invalidate only a datagram request that actually entered a queue. The
// transfer manager calls this outside its lock, before sealing a new attempt.
func (s *Service) fileDatagramStalled(peer domain.PeerIdentity, payload domain.FileCommandPayload) {
	key := fileActionOf(payload)
	digest := sha256.Sum256(payload.Data)
	f := &s.fileDatagrams
	f.mu.Lock()
	p := f.canary[peer]
	if p == nil || key.action != domain.FileActionChunkReq || p.queued[key].body != digest || !p.stalledAt.IsZero() {
		f.mu.Unlock()
		return
	}
	f.stats.Stalls++
	stalled := time.Now()
	p.stalledAt = stalled
	f.mu.Unlock()
	if r := s.identityResolver; r != nil {
		watermark := r.CurrentAttemptGen()
		state, err := r.StartResolution(peer, identityIntentReason{Type: identityIntentReasonPendingSend, ID: "file_transfer"})
		if err == nil {
			f.mu.Lock()
			if p.stalledAt.Equal(stalled) {
				p.resolution = state.ResolutionID
				p.watermark = watermark
			}
			f.mu.Unlock()
		}
	}
}

// FileTransportPlan keeps the two probes separate without changing the
// existing explainFileRoute array or claiming end-to-end delivery.
type FileTransportPlan struct {
	LegacyReachable   bool `json:"file_command_reachable"`
	DatagramReachable bool `json:"file_transfer_reachable"`
	PreferDatagram    bool `json:"prefer_datagram"`
}

func (s *Service) fileLegacyReachable(peer domain.PeerIdentity) bool {
	if s.dhtPrimary() {
		return s.fileOverlay(peer) != nil
	}
	return s.isPeerReachable(peer)
}

func (s *Service) fileDatagramReachable(layer *datagramLayer, peer domain.PeerIdentity) bool {
	if layer == nil {
		return false
	}
	query, err := datagram.NewReachabilityQuery(datagram.ReachabilityQueryOpts{Dst: peer, DType: domain.DTypeFileTransfer})
	if err != nil {
		return false
	}
	reach, err := layer.scheduler.Reachable(s.fileSendContext(), query)
	return err == nil && reach.Reachable()
}

func (s *Service) ExplainFileTransport(peer domain.PeerIdentity) FileTransportPlan {
	layer := s.datagramLayer()
	return FileTransportPlan{
		LegacyReachable:   s.fileLegacyReachable(peer),
		DatagramReachable: s.fileDatagramReachable(layer, peer),
		PreferDatagram:    s.fileCanary(layer, peer) != nil,
	}
}

func (s *Service) filePeerReachable(peer domain.PeerIdentity) bool {
	legacy := s.fileLegacyReachable(peer)
	layer := s.datagramLayer()
	if s.fileCanary(layer, peer) == nil {
		return legacy
	}
	reachable := s.fileDatagramReachable(layer, peer)
	if legacy && !reachable { // Only the combined probe can still proceed.
		f := &s.fileDatagrams
		f.mu.Lock()
		f.stats.ReachabilityDifferences++
		f.mu.Unlock()
	}
	return legacy || reachable
}

func (s *Service) fileSendContext() context.Context {
	if s.runCtx != nil {
		return s.runCtx
	}
	return context.Background()
}

// The attempt owns one sealed body. A manager retry creates another attempt.
// In particular no pending ciphertext lives in the peer policy or in storage.
type fileCommandAttempt struct {
	peer domain.PeerIdentity
	fileActionKey
	sealedBytes []byte
	bodyKey     [sha256.Size]byte
}

func (s *Service) sendFileAttempt(router *filerouter.Router, dst domain.PeerIdentity, boxKey string, payload domain.FileCommandPayload) error {
	if fileDatagramClass(payload.Command) == "" {
		return errFileDatagramClass
	}
	sealed, err := directmsg.SealFileCommandPayload(boxKey, payload)
	if err != nil {
		return fmt.Errorf("encrypt file command: %w", err)
	}
	a := fileCommandAttempt{peer: dst, fileActionKey: fileActionKey{action: payload.Command}, sealedBytes: sealed}
	layer := s.datagramLayer()
	p := s.fileCanary(layer, dst)
	if p != nil {
		a.fileActionKey = fileActionOf(payload)
		a.bodyKey = sha256.Sum256(payload.Data)
	}
	return s.dispatchFileAttempt(router, layer, p, a)
}

func (s *Service) dispatchFileAttempt(router *filerouter.Router, layer *datagramLayer, p *fileCanaryPeer, a fileCommandAttempt) error {
	f := &s.fileDatagrams
	if p != nil {
		f.mu.Lock()
		enabled := f.canary[a.peer] == p && p.stalledAt.IsZero()
		avoid := datagram.NoAvoidedNextHop()
		if prior, ok := p.queued[a.fileActionKey]; ok && prior.body == a.bodyKey {
			avoid = datagram.AvoidNextHop(prior.hop)
		}
		f.mu.Unlock()
		if enabled {
			outcome, err := s.sendFileDatagram(layer, p, a, avoid)
			if err != nil {
				return err
			}
			if !f.allowFallback(p, a, avoid, outcome) {
				return nil
			}
		}
	}
	f.countAttempt(a.action, false)
	return router.SendSealedFileCommand(a.peer, base64.RawURLEncoding.EncodeToString(a.sealedBytes), s.identity.PrivateKey)
}

// Called only for a definitive outcome. SendFailed (including an uncertain
// first write followed by a refusal) always returns an error to the manager.
func (f *fileDatagramSender) allowFallback(p *fileCanaryPeer, a fileCommandAttempt, avoid datagram.AvoidedNextHop, outcome datagram.SendOutcome) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch outcome.Kind() {
	case datagram.SendQueued:
		if hop, ok := outcome.NextHop(); ok {
			if old, used := avoid.Peer(); used && old != hop {
				f.stats.NextHopChanges++
			}
			p.remember(a, hop)
		}
	case datagram.SendNoRoute:
		f.stats.FallbackNoRoute++
		return true
	case datagram.SendRejected:
		f.stats.FallbackRejected++
		return true
	}
	return false
}

func (s *Service) sendFileDatagram(layer *datagramLayer, p *fileCanaryPeer, a fileCommandAttempt, avoid datagram.AvoidedNextHop) (datagram.SendOutcome, error) {
	builder, err := datagram.NewRoutedFrameBuilder(datagram.RoutedFrameBuilderConfig{
		Network: layer.network, LocalID: layer.localID, PrivateKey: s.identity.PrivateKey,
	})
	if err != nil {
		return datagram.SendOutcome{}, err
	}
	frame, err := builder.Build(datagram.RoutedFrameOpts{
		Dst: a.peer, DType: domain.DTypeFileTransfer, Class: fileDatagramClass(a.action),
		RoutePolicy: domain.RoutePolicyBest, Payload: a.sealedBytes,
	})
	if err != nil {
		return datagram.SendOutcome{}, err
	}
	f := &s.fileDatagrams
	ctx := s.fileSendContext()
	opts := datagram.LocalSendOpts{Frame: frame, Avoid: avoid}
	send := func() datagram.SendOutcome {
		f.countAttempt(a.action, true)
		return layer.pipeline.SendLocal(ctx, datagram.LocalSenderFileTransfer, opts)
	}
	outcome := send()
	if outcome.Kind() != datagram.SendFailed {
		return outcome, nil
	}
	// The write may have happened. One bounded retry uses the same signed
	// frame (including salt), never a legacy copy, even if the retry reports
	// no_route or rejected. Longer retries belong to the transfer manager.
	select {
	case <-ctx.Done():
		return outcome, fmt.Errorf("%w: %w", filetransfer.ErrSendUnconfirmed, ctx.Err())
	case <-time.After(25 * time.Millisecond):
	}
	f.mu.Lock()
	retry := f.canary[a.peer] == p && p.stalledAt.IsZero()
	if retry {
		f.stats.Retries++
	}
	f.mu.Unlock()
	if retry {
		outcome = send()
	}
	if outcome.Kind() != datagram.SendQueued {
		return outcome, fmt.Errorf("%w: file datagram (%s)", filetransfer.ErrSendUnconfirmed, outcome.String())
	}
	return outcome, nil
}
