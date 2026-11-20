package node

import (
	"context"
	"time"

	"github.com/piratecash/corsa/internal/core/crashlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
)

// One initial pass belongs to one published outbound transport. No projection
// survives the child call. done gates only this transport's announce discovery;
// existing inbound/other-outbound transports of its identity remain eligible.
// All fields except the channel's completion are immutable before publication.
type outboundInitialFullSync struct {
	service      *Service
	session      *peerSession
	network      netcore.Network
	core         *netcore.NetCore
	address      domain.PeerAddress
	identity     domain.PeerIdentity
	connID       domain.ConnID
	generation   uint64
	capabilities []domain.Capability
	done         chan struct{}
}

func newOutboundInitialFullSync(s *Service, session *peerSession, generation uint64) *outboundInitialFullSync {
	return &outboundInitialFullSync{service: s, session: session, network: s.Network(),
		core: session.netCore, address: session.address, identity: session.peerIdentity,
		connID: session.connID, generation: generation,
		capabilities: append([]domain.Capability(nil), session.capabilities...), done: make(chan struct{})}
}

func (p *outboundInitialFullSync) completed() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// boundLocked requires peerMu, and neither waits nor calls an injected clock.
func (p *outboundInitialFullSync) boundLocked(s *Service) bool {
	return p != nil && p.service == s && p.session != nil && p.network != nil && p.core != nil &&
		p.connID != 0 && p.generation != 0 && s.sessions[p.address] == p.session &&
		p.session.initialFullSync == p && p.session.connID == p.connID &&
		p.session.address == p.address && p.session.peerIdentity == p.identity &&
		p.session.selectedGeneration == p.generation && p.session.netCore == p.core &&
		s.coreForIDLocked(p.connID) == p.core && !p.session.eligibilityEnded.Load() && p.session.closedBy.Load() == nil
}

func (p *outboundInitialFullSync) bound(ctx context.Context, s *Service) bool {
	if ctx.Err() != nil {
		return false
	}
	s.peerMu.RLock()
	ok := p.boundLocked(s)
	s.peerMu.RUnlock()
	return ok
}

// Initial connect-full alone opts into existing lower-writer backpressure.
// SendOK still means admitted, not flushed/parsed. The actual managed writer
// retains its ordinary byte, partial-I/O, queue and terminal observations.
// A false may follow some I/O, so FullPass records before this blocking call,
// exactly as the synchronous inbound path does. No partial pass is hidden.
func (p *outboundInitialFullSync) send(ctx context.Context, s *Service, frame protocol.Frame, pass *routeWireFullPass, required ...domain.Capability) bool {
	if len(required) == 0 || !p.bound(ctx, s) {
		return false
	}
	for _, want := range required {
		if !sessionHasCap(p.capabilities, want) {
			return false
		}
	}
	if !s.peerAcceptsOutboundFrames(p.address) {
		return false
	}
	raw, err := protocol.MarshalFrameLineWithLimit(frame, protocol.MaxFrameLine)
	if err != nil {
		return false
	}
	s.runSendAdmissionBarrier()
	if !p.bound(ctx, s) {
		return false
	}
	pass.frame(p.connID, frame.RawLine)
	if err := p.network.SendFrameBlocking(ctx, p.connID, []byte(raw)); err != nil {
		return false
	}
	s.markSessionWrite(p.session, frame.Type)
	return true
}

// Hold the original map/transport check THROUGH these leaf-only metadata
// updates. No I/O, registry.Clock, GetOrCreate or injected callback is legal
// here. This closes replacement-after-check, not every per-identity reset race;
// a later legitimate MarkReconnected/Disconnected may conservatively reset it.
func (p *outboundInitialFullSync) commit(ctx context.Context, s *Service, state *routing.AnnouncePeerState, head uint64, now time.Time, nonempty, v3 bool) bool {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	if ctx.Err() != nil || !p.boundLocked(s) || s.announceLoop.StateRegistry().Get(p.identity) != state {
		return false
	}
	if nonempty {
		if v3 {
			state.MarkWireBaselineV3Sent()
		} else {
			state.MarkWireBaselineSent()
		}
	}
	state.RecordFullSyncSuccess(head, now)
	return true
}

func (s *Service) servePeerSessionWithInitialFullSync(session *peerSession) error {
	p := session.initialFullSync
	if p.identity.IsZero() || !sessionHasCap(p.capabilities, domain.CapMeshRoutingV1) || !sessionHasCap(p.capabilities, domain.CapMeshRelayV1) {
		close(p.done)
		return s.servePeerSession(s.runCtx, session)
	}
	// One total software ceiling, inherited parent deadline wins. This is a
	// new whole-pass use of the existing 12s ceiling, not a renewed chunk wait.
	ctx, cancel := context.WithTimeout(s.runCtx, peerRequestTimeout)
	// lifecycle: original Run-joined ownedLoopsWg plus this serve owner's local
	// cancel+join. No child can outlive the session's withdrawal or its stores.
	admitted := s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer close(p.done)
		defer cancel()
		defer crashlog.DeferRecover()
		s.sendConnectTimeFullSyncTo(ctx, p.identity, p.address, p)
	})
	if !admitted {
		cancel()
		close(p.done) // refused closure never ran and owns no snapshot
		return nil    // local shutdown/refusal, not a failure charged to the peer
	}
	defer func() {
		cancel()
		<-p.done
	}()
	return s.servePeerSession(s.runCtx, session)
}
