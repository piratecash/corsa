package node

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

var (
	errD2NoNeighbor = errors.New("D2 lookup: no eligible connected neighbor")
	errD2Busy       = errors.New("D2 lookup: request budget exhausted")
)

type localD2Lookup struct {
	neighbors []domain.PeerIdentity
	mu        sync.Mutex
	pending   map[domain.FindNodeRequestID]*localD2Request
	starts    [3]time.Time
}
type localD2Link struct {
	life *proofTransportLifetime
	core *netcore.NetCore
}
type localD2Request struct {
	next    localD2Link
	request protocol.FindNodeRequest
	reply   chan protocol.FindNodeAnswer
}

func d2Loopback(address string) bool {
	addr, err := netip.ParseAddrPort(address)
	return err == nil && addr.Addr().IsLoopback()
}

// XOR distances are unsigned big-endian 160-bit integers.
func d2Closer(a, b, target domain.PeerIdentity) bool {
	for i := range target {
		if a[i] != b[i] {
			return a[i]^target[i] < b[i]^target[i]
		}
	}
	return false
}

// d2LocalLink restricts the closed lookup to provisioned identities on loopback.
func (s *Service) d2LocalLink(id domain.PeerIdentity, connID domain.ConnID) localD2Link {
	if !slices.Contains(s.localD2.neighbors, id) {
		return localD2Link{}
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	entry := s.connEntryByIDLocked(connID)
	if entry == nil || entry.core == nil || !d2Loopback(entry.core.RemoteAddr()) {
		return localD2Link{}
	}
	return localD2Link{entry.common, entry.core}
}

func (s *Service) d2Neighbor(id domain.PeerIdentity) (localD2Link, bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	for _, candidate := range s.peerSendableConnectionsLocked(id, domain.CapOverlayResponderV1, time.Now()) {
		if !candidate.proven {
			continue
		}
		connID := candidate.inboundID
		if candidate.outbound != nil {
			connID = candidate.outbound.connID
		}
		entry := s.connEntryByIDLocked(connID)
		if entry == nil || entry.core == nil || !d2Loopback(entry.core.RemoteAddr()) {
			continue
		}
		member, ok, err := s.collectOwnedFindNodeRawMemberLocked(s.runCtx, connID)
		if err != nil || !ok || member.Identity() != id {
			continue
		}
		// F1 publication proves identity. R must also be in this original
		// peer's authenticated introduction, including on the inbound path.
		if peer := candidate.outbound; peer != nil {
			if peer.proven == nil || peer.netCore != entry.core || !slices.Contains(peer.proven.Intro.Capabilities, string(domain.CapOverlayResponderV1)) {
				continue
			}
		} else {
			auth := entry.core.Auth()
			if auth == nil || !slices.Contains(auth.Hello.Capabilities, string(domain.CapOverlayResponderV1)) {
				continue
			}
		}
		return localD2Link{entry.common, entry.core}, true
	}
	return localD2Link{}, false
}

func (s *Service) startLocalD2(ctx context.Context, from domain.PeerIdentity, request protocol.FindNodeRequest) (*localD2Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var best domain.PeerIdentity
	var next localD2Link
	self := domain.PeerIdentityFromWire(s.identity.Address)
	for _, peer := range s.localD2.neighbors {
		if peer == from || (!from.IsZero() && !d2Closer(peer, self, request.Target)) || (!best.IsZero() && !d2Closer(peer, best, request.Target)) {
			continue
		}
		if link, ok := s.d2Neighbor(peer); ok {
			best, next = peer, link
		}
	}
	if best.IsZero() {
		return nil, errD2NoNeighbor
	}
	// A fresh envelope ID at every hop. The challenge and target stay intact.
	var alias [8]byte
	if _, err := rand.Read(alias[:]); err != nil {
		return nil, err
	}
	request.ID = domain.FindNodeRequestID(binary.BigEndian.Uint64(alias[:]))
	frame, err := protocol.MarshalFindNodeRequest(request)
	if err != nil {
		return nil, err
	}
	d := s.localD2
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	// Three concurrent lookups and at most three starts per 30 s across all targets.
	if len(d.pending) >= len(d.starts) || d.pending[request.ID] != nil || now.Sub(d.starts[0]) < 30*time.Second {
		return nil, errD2Busy
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := &localD2Request{next: next, request: request, reply: make(chan protocol.FindNodeAnswer, 1)}
	if status := next.core.SendRaw(append(frame, '\n')); status != netcore.SendOK {
		return nil, netcore.SendStatusToError(status)
	}
	copy(d.starts[:], d.starts[1:])
	d.starts[len(d.starts)-1] = now
	d.pending[request.ID] = q
	return q, nil
}

func (d *localD2Lookup) accept(life *proofTransportLifetime, wire string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pending) == 0 {
		return false
	}
	answer, err := protocol.ParseFindNodeAnswer([]byte(wire))
	if err != nil {
		return false
	}
	q := d.pending[answer.ID]
	if q == nil || q.next.life != life || protocol.VerifyFindNodeAnswer(answer, q.request, domain.NetworkID(networkName)) != nil {
		return false
	}
	select {
	case q.reply <- answer:
	default:
	}
	return true
}

func (d *localD2Lookup) finish(q *localD2Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.pending, q.request.ID)
}

func (s *Service) awaitLocalD2(ctx context.Context, q *localD2Request, upstream <-chan struct{}) (protocol.FindNodeAnswer, error) {
	defer s.localD2.finish(q)
	select {
	case answer := <-q.reply:
		if err := ctx.Err(); err != nil {
			return protocol.FindNodeAnswer{}, err
		}
		return answer, nil
	case <-ctx.Done():
		return protocol.FindNodeAnswer{}, ctx.Err()
	case <-s.runCtx.Done():
		return protocol.FindNodeAnswer{}, s.runCtx.Err()
	case <-q.next.core.WriterDone():
		return protocol.FindNodeAnswer{}, errD2NoNeighbor
	case <-upstream:
		return protocol.FindNodeAnswer{}, errD2NoNeighbor
	}
}

// LocalD2Result retains the original challenge so callers can recheck T's signature.
type LocalD2Result struct {
	Request protocol.FindNodeRequest
	Answer  protocol.FindNodeAnswer
}

// LookupLocalD2 verifies the target signature against the initiator's fresh
// challenge on the same connection that carried the outgoing request.
func (s *Service) LookupLocalD2(ctx context.Context, target domain.PeerIdentity) (LocalD2Result, error) {
	if s.localD2 == nil || target.IsZero() || s.isSelfIdentity(target) {
		return LocalD2Result{}, errD2NoNeighbor
	}
	ctx, cancel := context.WithTimeout(ctx, peerRequestTimeout)
	defer cancel()
	request := protocol.FindNodeRequest{Target: target}
	if _, err := rand.Read(request.Challenge[:]); err != nil {
		return LocalD2Result{}, err
	}
	q, err := s.startLocalD2(ctx, domain.PeerIdentity{}, request)
	if err != nil {
		return LocalD2Result{}, err
	}
	answer, err := s.awaitLocalD2(ctx, q, nil)
	if err != nil {
		return LocalD2Result{}, err
	}
	return LocalD2Result{Request: q.request, Answer: answer}, nil
}

func (s *Service) relayLocalD2(from domain.PeerIdentity, upstream *netcore.NetCore, request protocol.FindNodeRequest) error {
	if from == request.Target {
		return errD2NoNeighbor
	}
	ctx, cancel := context.WithTimeout(s.runCtx, peerRequestTimeout)
	q, err := s.startLocalD2(ctx, from, request)
	if err != nil {
		cancel()
		return err
	}
	if !s.goBackground(func() {
		defer cancel()
		answer, err := s.awaitLocalD2(ctx, q, upstream.WriterDone())
		if err != nil {
			return
		}
		answer.ID = request.ID
		wire, err := protocol.MarshalFindNodeAnswer(answer)
		if err == nil {
			upstream.SendRaw(append(wire, '\n'))
		}
	}) {
		cancel()
		s.localD2.finish(q)
		return context.Canceled
	}
	return nil
}
