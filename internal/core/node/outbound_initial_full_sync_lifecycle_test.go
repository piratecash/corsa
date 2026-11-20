package node

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2/sessionv2test"
)

// All declarations in this file use pre-existing symbols, so this exact file
// can run as semantic RED on875 before the product overlay. Proof comes from
// the existing real sessionv2 handshake fixture; the application stream is a
// net.Pipe with the original registered NetCore/CM publication/serve owner.
func initialSyncLifecycleFixture(t *testing.T, count int, v3 bool) (*Service, *peerSession, net.Conn) {
	t.Helper()
	s := newTestService(t, config.NodeTypeFull)
	s.routeWithdrawalGracePeriodTest = -1
	peer, _ := sessionv2test.NewProvenPeer(t)
	address := domain.PeerAddress("127.0.0.1:64647")
	session, remote := unprovenOutboundSession(t, s, address, peer.Identity)
	session.proven = &peer
	session.version = config.ProtocolVersion
	session.selectedGeneration = 1
	session.capabilities = []domain.Capability{domain.CapMeshRoutingV1, domain.CapMeshRelayV1}
	if v3 {
		session.capabilities = append(session.capabilities, domain.CapMeshRoutingV3)
	}
	session.netCore.SetAddress(address)
	session.netCore.SetIdentity(peer.Identity)
	session.netCore.SetCapabilities(session.capabilities)
	if count > 0 {
		if err := seedLoadstandRouteWireTable(s.routingTable, domain.PeerIdentityFromWire(s.Address()), count); err != nil {
			t.Fatal(err)
		}
	}
	return s, session, remote
}

func initialSyncPublish(t *testing.T, s *Service, session *peerSession) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.publishAndServeCMSession(session, session.address, 1)
	}()
	t.Cleanup(func() {
		s.runCancel()
		_ = session.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("actual published session owner did not stop")
		}
	})
	return done
}

type initialSyncWireResult struct {
	frames int
	seen   map[string]bool
	err    error
}

func initialSyncReadWire(t *testing.T, remote net.Conn, count int, v3 bool, allowFiller ...bool) <-chan initialSyncWireResult {
	t.Helper()
	out := make(chan initialSyncWireResult, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		result := initialSyncWireResult{seen: map[string]bool{}}
		reader := bufio.NewReader(remote)
		for len(result.seen) < count {
			line, err := reader.ReadString('\n')
			if err != nil {
				result.err = err
				out <- result
				return
			}
			if len(allowFiller) == 1 && allowFiller[0] {
				var filler protocol.Frame
				if json.Unmarshal([]byte(line), &filler) == nil && filler.Type == "push_message" && filler.ID == "filler" {
					continue
				}
			}
			if v3 {
				frame, err := protocol.UnmarshalRouteAnnounceV3Frame([]byte(line))
				if err != nil || frame.Type != protocol.RouteAnnounceV3FrameType || frame.Kind != protocol.RouteAnnounceV3KindFull {
					result.err = fmt.Errorf("initial wire is not original v3 full: %v", err)
					out <- result
					return
				}
				for _, entry := range frame.Entries {
					if result.seen[entry.Identity] || entry.Hops != 2 || entry.SeqNo != 1 {
						result.err = fmt.Errorf("duplicate/changed seed wire entry")
						out <- result
						return
					}
					result.seen[entry.Identity] = true
				}
			} else {
				var frame protocol.Frame
				err := json.Unmarshal([]byte(line), &frame)
				if err != nil || frame.Type != "announce_routes" {
					result.err = fmt.Errorf("initial wire is not legacy full: %v", err)
					out <- result
					return
				}
				for _, entry := range frame.AnnounceRoutes {
					if result.seen[entry.Identity] || entry.Hops != 2 || entry.SeqNo != 1 {
						result.err = fmt.Errorf("duplicate/changed legacy seed wire entry")
						out <- result
						return
					}
					result.seen[entry.Identity] = true
				}
			}
			result.frames++
		}
		out <- result
	}()
	t.Cleanup(func() {
		_ = remote.Close()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("wire reader did not stop")
		}
	})
	return out
}

func initialSyncRequireSeeds(t *testing.T, result initialSyncWireResult, count int) {
	t.Helper()
	if result.err != nil || len(result.seen) != count || result.frames < (count+maxRoutesPerAnnounceFrame-1)/maxRoutesPerAnnounceFrame {
		t.Fatal("incomplete actual initial wire snapshot", result.frames, len(result.seen), result.err)
	}
	for i := 1; i <= count; i++ {
		if !result.seen[loadstandRouteWireSeedIdentity(uint32(i)).String()] {
			t.Fatal("actual initial wire lost seed", i)
		}
	}
}

func TestOutboundInitialFullSyncActualServeBeforeInitialPass(t *testing.T) {
	s, session, remote := initialSyncLifecycleFixture(t, 10000, true)
	if cap(session.sendCh) != 64 {
		t.Fatal("original upper queue capacity changed")
	}
	// No hand-written queue consumer: only actual servePeerSession can take
	// this unbuffered inbox item. It has no reply or route-table mutation.
	session.inboxCh = make(chan protocol.Frame)
	taken := make(chan struct{})
	delivered := make(chan struct{})
	go func() {
		defer close(delivered)
		select {
		case session.inboxCh <- protocol.Frame{Type: "pong"}:
			close(taken)
		case <-s.runCtx.Done():
		}
	}()
	t.Cleanup(func() { s.runCancel(); <-delivered })
	var once sync.Once
	var orderingRefused atomic.Bool
	barrierDone := make(chan struct{})
	s.sendAdmissionBarrier = func() {
		once.Do(func() {
			// Deadline is the RED-test safety fence, not a sender timing
			// requirement: old code cannot enter serve while held here.
			select {
			case <-taken:
			case <-time.After(2 * time.Second):
				orderingRefused.Store(true)
			}
			close(barrierDone)
		})
	}
	wire := initialSyncReadWire(t, remote, 10000, true)
	initialSyncPublish(t, s, session)
	select {
	case <-barrierDone:
	case <-time.After(5 * time.Second):
		t.Fatal("original fullsync admission was never reached")
	}
	if orderingRefused.Load() {
		t.Fatal("initial fullsync ran before its actual serve/inbox owner")
	}
	select {
	case result := <-wire:
		initialSyncRequireSeeds(t, result, 10000)
	case <-time.After(5 * time.Second):
		t.Fatal("healthy actual writer did not deliver full10000 initial snapshot")
	}
}
