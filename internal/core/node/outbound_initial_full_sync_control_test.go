package node

import (
	"bufio"
	"context"
	"io"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
	"github.com/piratecash/corsa/internal/core/sessionv2/sessionv2test"
)

func initialSyncAwait(t *testing.T, done <-chan struct{}, why string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal(why)
	}
}

// Delegates REAL NetCore callbacks before signalling; no fabricated I/O event.
type initialSyncActualCapture struct {
	*captureSinkAdapter
	count int
	done  chan struct{}
	once  sync.Once
}

func (c *initialSyncActualCapture) OnSendAttempt(raw []byte, ok bool) {
	c.captureSinkAdapter.OnSendAttempt(raw, ok)
	frame, err := protocol.UnmarshalRouteAnnounceV3Frame(raw)
	if err == nil && frame.Kind == protocol.RouteAnnounceV3KindFull && ok {
		c.count += len(frame.Entries)
		if c.count == 10000 {
			c.once.Do(func() { close(c.done) })
		}
	}
}

// A unit-fixture ID selects original NetCore queue/start callbacks at BIRTH.
// It is not TLS-exporter/runtime-census evidence. There is exactly one managed
// writer for the application pipe: no live Core replacement or fake I/O tap.
func initialSyncMeasuredFixture(t *testing.T, count int, clock *atomic.Int64) (*Service, *peerSession, net.Conn, *LoadstandRouteWireObservation) {
	t.Helper()
	s := newTestService(t, config.NodeTypeFull)
	s.routeWithdrawalGracePeriodTest = -1
	peer, _ := sessionv2test.NewProvenPeer(t)
	address := domain.PeerAddress("127.0.0.1:64647")
	clock.Store(1)
	window, err := newRouteWireFrameWindow(10, 20, func() (time.Duration, error) { return time.Duration(clock.Load()), nil })
	if err != nil {
		t.Fatal(err)
	}
	o := &LoadstandRouteWireObservation{window: window, maximum: 1, fullBudget: count, connections: map[domain.ConnID]*routeWireConnection{}}
	s.loadstandRouteWire.Store(o)
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	s.peerMu.Lock()
	id := s.nextConnIDLocked()
	s.peerMu.Unlock()
	fixtureID := [32]byte{1}
	caps := []domain.Capability{domain.CapMeshRoutingV1, domain.CapMeshRelayV1, domain.CapMeshRoutingV3}
	core := newTestNetCore(t, id, local, netcore.Outbound, netcore.Options{Address: address, Identity: peer.Identity, Caps: caps, LoadstandSessionID: fixtureID})
	if core.LoadstandSessionID() != fixtureID {
		t.Fatal("original NetCore fixture selector missing at birth")
	}
	session := &peerSession{address: address, peerIdentity: peer.Identity, connID: id, authOK: true, conn: local, netCore: core, proven: &peer,
		version: config.ProtocolVersion, selectedGeneration: 1, capabilities: caps, sendCh: make(chan peerSendItem, peerSessionSendBuffer), inboxCh: make(chan protocol.Frame, peerSessionInboxBuffer), errCh: make(chan error, 1)}
	s.peerMu.Lock()
	entry := &connEntry{core: core}
	s.setTestConnEntryLocked(local, entry)
	session.receive = entry.receive
	s.peerMu.Unlock()
	o.begin(id)
	o.bind(id, peer.Identity, domain.PeerDirectionOutbound, fixtureID)
	core.SetCaptureSink(&captureSinkAdapter{observer: o, connID: id, manager: s.captureManager})
	session.onClose = func() {
		o.finish(id, routeWireWrite)
		s.peerMu.Lock()
		s.unregisterConnLocked(local)
		s.peerMu.Unlock()
	}
	t.Cleanup(func() { _ = session.Close() })
	if err := seedLoadstandRouteWireTable(s.routingTable, domain.PeerIdentityFromWire(s.Address()), count); err != nil {
		t.Fatal(err)
	}
	return s, session, remote, o
}

func TestOutboundInitialFullSyncModesAndStrictActualWriterProof(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		name := "legacy"
		if v3 {
			name = "v3-full-original-proof"
		}
		t.Run(name, func(t *testing.T) {
			var s *Service
			var session *peerSession
			var remote net.Conn
			var observer *LoadstandRouteWireObservation
			var sink *initialSyncActualCapture
			var clock atomic.Int64
			if v3 {
				s, session, remote, observer = initialSyncMeasuredFixture(t, 10000, &clock)
				sink = &initialSyncActualCapture{captureSinkAdapter: &captureSinkAdapter{observer: observer, connID: session.connID, manager: s.captureManager}, done: make(chan struct{})}
				session.netCore.SetCaptureSink(sink)
				clock.Store(12)
			} else {
				s, session, remote = initialSyncLifecycleFixture(t, 10000, false)
			}
			wire := initialSyncReadWire(t, remote, 10000, v3)
			initialSyncPublish(t, s, session)
			select {
			case result := <-wire:
				initialSyncRequireSeeds(t, result, 10000)
			case <-time.After(5 * time.Second):
				t.Fatal("actual writer lost initial10000")
			}
			initialSyncAwait(t, session.initialFullSync.done, "initial child did not release its snapshot")
			state := s.announceLoop.StateRegistry().Get(session.peerIdentity).View()
			if !state.HasFullSyncBaseline || state.NeedsFullResync || (v3 && !state.HasSentWireBaselineV3) || (!v3 && !state.HasSentWireBaseline) {
				t.Fatal("successful admit lost matching baseline", state)
			}
			if len(session.sendCh) != 0 {
				t.Fatal("initial lower-writer path used upper queue")
			}
			if v3 {
				initialSyncAwait(t, sink.done, "actual managed writer did not report10000")
				observer.mu.Lock()
				row := observer.connections[session.connID]
				proof, ok := row.fullSendProof(routeWireSnapshot(row.counts[routeWireWrite]).FullV3)
				valid := ok && !observer.incomplete && observer.fullPassesPending == 0 && proof != nil && proof.Passes == 1 && proof.ConnectPasses == 1 && proof.PeriodicPasses == 0 && proof.Destinations == 10000
				observer.mu.Unlock()
				if !valid {
					t.Fatal("original FullPass/actual-write conjunction lost", proof, ok)
				}
			}
		})
	}
}
func TestOutboundInitialFullSyncCancelCloseAndRefusedWorkerJoin(t *testing.T) {
	for _, action := range []string{"parent-cancel", "session-close", "refused-worker"} {
		t.Run(action, func(t *testing.T) {
			s, session, _ := initialSyncLifecycleFixture(t, 10000, true)
			// Original lower queue and real writer, blocked on its unread pipe.
			saturateSessionWriteQueue(t, session)
			entered := make(chan struct{})
			var once sync.Once
			s.sendAdmissionBarrier = func() { once.Do(func() { close(entered) }) }
			if action == "refused-worker" {
				s.closeBackgroundAdmission()
			}
			ownerDone := initialSyncPublish(t, s, session)
			if action != "refused-worker" {
				initialSyncAwait(t, entered, "sender did not reach saturated lower queue")
				if action == "parent-cancel" {
					s.runCancel()
				} else {
					_ = session.Close()
				}
			}
			initialSyncAwait(t, ownerDone, "serve did not cancel/join child before withdrawal")
			initialSyncAwait(t, session.initialFullSync.done, "refused/canceled child completion lost")
			state := s.announceLoop.StateRegistry().Get(session.peerIdentity).View()
			if state.HasFullSyncBaseline || state.HasSentWireBaseline || state.HasSentWireBaselineV3 || state.AnnounceCursor != 0 {
				t.Fatal("failed initial advanced baseline/cursor", state)
			}
			if action == "refused-worker" {
				select {
				case <-entered:
					t.Fatal("refused closure sent")
				default:
				}
			}
		})
	}
}

// Wrap only the target before publication, preserving the original Network seam.
type initialSyncDeadlineNetwork struct {
	netcore.Network
	entered chan context.Context
}

func (n *initialSyncDeadlineNetwork) SendFrameBlocking(ctx context.Context, id domain.ConnID, raw []byte) error {
	n.entered <- ctx
	<-ctx.Done()
	return ctx.Err()
}
func TestOutboundInitialFullSyncOneInheritedDeadline(t *testing.T) {
	for _, earlier := range []bool{false, true} {
		t.Run(map[bool]string{false: "whole-pass12s", true: "earlier-parent-wins"}[earlier], func(t *testing.T) {
			s, session, _ := initialSyncLifecycleFixture(t, 1, true)
			before := time.Now()
			parentDeadline := before.Add(time.Minute)
			if earlier {
				parentDeadline = before.Add(2 * time.Second)
			}
			ctx, cancel := context.WithDeadline(s.runCtx, parentDeadline)
			defer cancel()
			s.runCtx = ctx // fixture only, before publication
			p := newOutboundInitialFullSync(s, session, 1)
			probe := &initialSyncDeadlineNetwork{Network: p.network, entered: make(chan context.Context, 1)}
			p.network = probe
			session.initialFullSync = p
			s.peerMu.Lock()
			s.sessions[session.address] = session
			s.health[session.address] = &peerHealth{Connected: true}
			s.peerMu.Unlock()
			joined := make(chan struct{})
			go func() { defer close(joined); _ = s.servePeerSessionWithInitialFullSync(session) }()
			t.Cleanup(func() { cancel(); _ = session.Close(); initialSyncAwait(t, joined, "deadline owner leaked") })
			var child context.Context
			select {
			case child = <-probe.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("child did not pass context to captured Network")
			}
			deadline, ok := child.Deadline()
			if !ok || deadline.After(parentDeadline) || deadline.After(time.Now().Add(peerRequestTimeout)) || (!earlier && deadline.Before(before.Add(peerRequestTimeout))) || (earlier && !deadline.Equal(parentDeadline)) {
				t.Fatal("whole-pass deadline enlarged/renewed/lost parent", deadline, parentDeadline)
			}
			cancel()
			initialSyncAwait(t, joined, "cancel did not join worker")
			initialSyncAwait(t, p.done, "child alive after owner return")
		})
	}
}

func TestOutboundInitialFullSyncRealBackpressureProgress(t *testing.T) {
	s, session, remote := initialSyncLifecycleFixture(t, 10000, true)
	saturateSessionWriteQueue(t, session)
	_, capacity := session.netCore.WriterQueue()
	entered := make(chan struct{})
	var once sync.Once
	s.sendAdmissionBarrier = func() { once.Do(func() { close(entered) }) }
	initialSyncPublish(t, s, session)
	initialSyncAwait(t, entered, "initial producer did not reach saturated writer")
	select {
	case <-session.initialFullSync.done:
		t.Fatal("full lower queue falsely completed initial sync")
	default:
	}
	// Original writer and real remote reader, with only the exact preloaded
	// filler type excluded from the seed check. No upper-channel consumer fake.
	wire := initialSyncReadWire(t, remote, 10000, true, true)
	select {
	case result := <-wire:
		initialSyncRequireSeeds(t, result, 10000)
	case <-time.After(5 * time.Second):
		t.Fatal("same original writer never progressed after room appeared")
	}
	initialSyncAwait(t, session.initialFullSync.done, "bounded snapshot not released")
	_, afterCapacity := session.netCore.WriterQueue()
	if capacity != afterCapacity || cap(session.sendCh) != 64 || len(session.sendCh) != 0 {
		t.Fatal("queue capacity/path changed")
	}
}

func TestOutboundInitialFullSyncPartialAdmitCancelStaysIncomplete(t *testing.T) {
	var clock atomic.Int64
	s, session, remote, o := initialSyncMeasuredFixture(t, 10000, &clock)
	saturateSessionWriteQueue(t, session)
	clock.Store(12)
	first := make(chan struct{})
	second := make(chan struct{})
	n := 0
	s.sendAdmissionBarrier = func() {
		n++
		if n == 1 {
			close(first)
		}
		if n == 2 {
			close(second)
		}
	}
	owner := initialSyncPublish(t, s, session)
	initialSyncAwait(t, first, "initial attempt did not start")
	// Exactly one actual filler write releases exactly one queued slot. The
	// writer then blocks on the next filler; first initial chunk is admitted,
	// second cannot be. This uses the original lowerqueue, not offer simulation.
	readDone := make(chan struct{})
	go func() { defer close(readDone); _, _ = bufio.NewReader(remote).ReadString('\n') }()
	t.Cleanup(func() { _ = remote.Close(); initialSyncAwait(t, readDone, "single filler reader leaked") })
	initialSyncAwait(t, readDone, "first real filler write blocked")
	initialSyncAwait(t, second, "first initial chunk did not actually admit")
	s.runCancel()
	initialSyncAwait(t, owner, "partial sender child survived owner return")
	o.mu.Lock()
	row := o.connections[session.connID]
	valid := o.incomplete && o.fullPassesPending == 0 && row.fullSend != nil && row.fullSend.offered.frames >= 1 && row.fullSend.projection.Passes == 0
	o.mu.Unlock()
	if !valid {
		t.Fatal("partial admit/cancel was hidden as zeroIO or complete pass")
	}
	view := s.announceLoop.StateRegistry().Get(session.peerIdentity).View()
	if view.HasFullSyncBaseline || view.HasSentWireBaselineV3 || view.AnnounceCursor != 0 {
		t.Fatal("partial admission committed baseline/cursor", view)
	}
}

func TestOutboundInitialFullSyncOwnerCommitAndResetBoundaries(t *testing.T) {
	for _, action := range []string{"complete", "empty", "reset-before", "later-reset", "replacement", "cancel", "closed", "generation", "wrong-state"} {
		t.Run(action, func(t *testing.T) {
			s, session, _ := initialSyncLifecycleFixture(t, 0, true)
			p := newOutboundInitialFullSync(s, session, 1)
			session.initialFullSync = p
			s.peerMu.Lock()
			s.sessions[session.address] = session
			s.peerMu.Unlock()
			registry := s.announceLoop.StateRegistry()
			registry.MarkReconnected(session.peerIdentity, p.capabilities)
			state := registry.Get(session.peerIdentity)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			nonempty := action != "empty"
			allowed := true
			switch action {
			case "reset-before":
				registry.MarkDisconnected(session.peerIdentity)
				registry.MarkReconnected(session.peerIdentity, p.capabilities)
			case "replacement":
				replacement, _ := unprovenOutboundSession(t, s, session.address, session.peerIdentity)
				s.peerMu.Lock()
				s.sessions[session.address] = replacement
				s.peerMu.Unlock()
				registry.MarkReconnected(session.peerIdentity, p.capabilities)
				allowed = false
			case "cancel":
				cancel()
				allowed = false
			case "closed":
				_ = session.Close()
				allowed = false
			case "generation":
				s.peerMu.Lock()
				session.selectedGeneration++
				s.peerMu.Unlock()
				allowed = false
			case "wrong-state":
				state = &routing.AnnouncePeerState{}
				allowed = false
			}
			before := registry.Get(session.peerIdentity).View()
			if got := p.commit(ctx, s, state, 7, time.Unix(1, 0), nonempty, true); got != allowed {
				t.Fatal("wrong captured owner commit result", got, allowed)
			}
			after := registry.Get(session.peerIdentity).View()
			if !allowed {
				if !reflect.DeepEqual(before, after) {
					t.Fatal("refused stale/partial owner mutated metadata", before, after)
				}
				return
			}
			if !after.HasFullSyncBaseline || after.AnnounceCursor != 7 || after.HasSentWireBaselineV3 != nonempty || after.HasSentWireBaseline {
				t.Fatal("wrong original baseline/cursor/empty semantics", after)
			}
			if action == "later-reset" {
				registry.MarkDisconnected(session.peerIdentity)
				registry.MarkReconnected(session.peerIdentity, p.capabilities)
				after = registry.Get(session.peerIdentity).View()
				if after.HasSentWireBaselineV3 || after.AnnounceCursor != 7 {
					t.Fatal("legitimate later conservative reset or monotonic cursor lost", after)
				}
			}
		})
	}
}

func TestOutboundInitialFullSyncActualReplacementCannotReceiveRemainder(t *testing.T) {
	s, session, remote := initialSyncLifecycleFixture(t, 101, true)
	replacement, successorRemote := unprovenOutboundSession(t, s, session.address, session.peerIdentity)
	replacement.selectedGeneration = 2
	replacement.proven = session.proven
	replacement.capabilities = append([]domain.Capability(nil), session.capabilities...)
	reached := make(chan struct{})
	n := 0
	s.sendAdmissionBarrier = func() {
		n++
		if n == 2 {
			if !s.registerCMSession(replacement, replacement.address) {
				t.Error("replacement registration refused")
			}
			// Balance the genuine second session count before the old owner
			// withdraws, excluding unrelated last-session route withdrawals.
			s.onPeerSessionEstablished(replacement.peerIdentity, replacement.capabilities)
			s.announceLoop.StateRegistry().MarkReconnected(session.peerIdentity, session.capabilities)
			_ = session.Close()
			close(reached)
		}
	}
	// Drain original wire so the first chunk can use the real managed writer;
	// the successor has a distinct ConnID/queue and never gets any old bytes.
	readerDone := make(chan struct{})
	go func() { defer close(readerDone); _, _ = io.Copy(io.Discard, remote) }()
	t.Cleanup(func() {
		_ = remote.Close()
		initialSyncAwait(t, readerDone, "original reader leaked")
		_ = successorRemote.Close()
	})
	owner := initialSyncPublish(t, s, session)
	initialSyncAwait(t, reached, "second original chunk not reached")
	initialSyncAwait(t, owner, "replaced original owner did not join")
	if len(replacement.sendCh) != 0 {
		t.Fatal("old pass migrated to successor upperqueue")
	}
	depth, _ := replacement.netCore.WriterQueue()
	if depth != 0 {
		t.Fatal("old pass migrated to successor writer")
	}
	state := s.announceLoop.StateRegistry().Get(session.peerIdentity).View()
	if state.HasSentWireBaselineV3 || state.HasFullSyncBaseline || state.AnnounceCursor != 0 {
		t.Fatal("old partial pass granted successor baseline", state)
	}
}

func TestOutboundInitialFullSyncEmptyAndTransportLocalGate(t *testing.T) {
	s, session, _ := initialSyncLifecycleFixture(t, 0, true)
	p := newOutboundInitialFullSync(s, session, 1)
	session.initialFullSync = p
	other, _ := unprovenOutboundSession(t, s, "127.0.0.1:64648", session.peerIdentity)
	other.capabilities = append([]domain.Capability(nil), session.capabilities...)
	s.peerMu.Lock()
	s.sessions[session.address] = session
	s.sessions[other.address] = other
	s.peerMu.Unlock()
	targets := s.routingCapablePeers()
	if len(targets) != 1 || targets[0].Address != other.address {
		t.Fatal("initial gate globally serialized identity or exposed pending transport", targets)
	}
	// The SAME new captured-target empty path, not only its commit helper.
	// An empty snapshot records a local baseline but emits no wire baseline.
	s.sendConnectTimeFullSyncTo(s.runCtx, p.identity, p.address, p)
	view := s.announceLoop.StateRegistry().Get(session.peerIdentity).View()
	if !view.HasFullSyncBaseline || view.HasSentWireBaseline || view.HasSentWireBaselineV3 || len(session.sendCh) != 0 {
		t.Fatal("empty initial fabricated wire or lost local baseline", view)
	}
	depth, _ := session.netCore.WriterQueue()
	if depth != 0 {
		t.Fatal("empty initial queued a frame")
	}
	close(p.done)
	targets = s.routingCapablePeers()
	if len(targets) != 1 {
		t.Fatal("same identity target deduplication changed", targets)
	}
}
