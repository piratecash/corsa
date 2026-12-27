package node

import (
	"context"
	"io"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

const dhtProbeInterval = 30 * time.Second

// A file stream may need a second ticket on the same relays to resume.
// Keep background lookups at both endpoints out of this window.
func (p *presenceProber) deferDHTForFile() {
	if p == nil {
		return
	}
	until := p.now().Add(dhtProbeInterval)
	p.mu.Lock()
	if p.nextDHT.IsZero() || until.ObservedAfter(p.nextDHT) {
		p.nextDHT = until
	}
	p.mu.Unlock()
}

// Background probes get at most one start per window. Leave room for
// key retrieval followed by delivery, even with a long list of contacts.
func (p *presenceProber) dhtProbeDue(now presenceInstant) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nextDHT.IsZero() || now.Reached(p.nextDHT)
}

func (p *presenceProber) startDHTProbe(ctx context.Context, frame protocol.DatagramFrame, now presenceInstant) bool {
	s := p.svc
	if !s.dhtPrimary() || s.runCtx == nil || !s.contactForPresence(frame.Dst) {
		return false
	}
	p.mu.Lock()
	if !p.nextDHT.IsZero() && !now.Reached(p.nextDHT) {
		p.mu.Unlock()
		return false
	}
	p.nextDHT = now.Add(dhtProbeInterval)
	p.mu.Unlock()
	return s.goOwnedRunWorker(s.runCtx.Done(), func() {
		if !s.d4CanOpen() {
			p.sendMeshProbe(ctx, frame)
			return
		}
		// Shorten the lookup only when a datagram path already exists.
		// Without datagrams the authenticated D4 probe is self-contained.
		var meshReady func() bool
		if s.meshPresenceReachable(frame.Dst) {
			meshReady = func() bool { return s.meshPresenceReachable(frame.Dst) }
		}
		request := protocol.Frame{Type: d4Presence, ID: frame.Src.String(), Body: string(frame.Payload)}
		_, answer, lookupErr := s.d4Exchange(ctx, frame.Dst, request, false, meshReady)
		if d4LookupAllowsMesh(lookupErr) || lookupErr == errD2NoNeighbor {
			// The question has not been written. Keep its label and
			// original deadline so either transport uses the same verifier.
			p.sendMeshProbe(ctx, frame)
			return
		}
		// An incomplete circuit gives no evidence that the peer is offline.
		// Only a signed answer to this exact sealed request can renew presence.
		if len(answer) > 0 {
			p.HandleAnswer(datagram.NewLabel(frame.Src), answer)
		}
		p.dropAttempt(frame.Src)
	})
}

func (s *Service) answerD4Presence(conn io.Writer, peer domain.PeerIdentity, frame protocol.Frame) {
	label, err := domain.ParsePeerIdentity(frame.ID)
	if err != nil || label.IsZero() || s.presenceProber == nil {
		return
	}
	payload := []byte(frame.Body)
	req, err := protocol.ParseGetIdentityPayload(payload)
	if err != nil || !req.UnderstoodRequirements() || !req.RequiresTargetProof() || !req.Requester.IsZero() || req.RequiresSignedDirectReceipts() || len(req.Sealed) == 0 {
		return
	}
	h := s.presenceProber.liveness
	if h == nil || !h.acceptClaimFrom(req.Sealed, label, peer) {
		return
	}
	record, _ := s.SelfIdentityRecord()
	if record.Version == 0 {
		return
	}
	raw, err := protocol.BuildPostIdentityPayload(protocol.PostIdentityPayload{
		V: domain.IdentityLookupSchemaVersion, Record: record,
		TargetProof: protocol.SignTargetProof(s.identity, h.network, label, payload, record),
	})
	if err == nil {
		_, _ = conn.Write(append(raw, '\n'))
	}
}
