package node

import (
	"crypto/rand"
	"encoding/hex"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// These frames are confined to the explicit loopback D2 service. A repair
// asks a connected bootstrap for one endpoint in a missing peer's XOR range.
// It carries neither the lookup target nor a list of the requester's peers.
const (
	d2SampleRequest  = "local_d2_sample"
	d2SampleReply    = "local_d2_sample_reply"
	d2SampleInterval = 5 * time.Second
)

type d2Discovery struct {
	mu                  sync.Mutex
	requested, answered time.Time
	nonce               string
	witness             domain.ConnID
}

// Called after the peer lock is released. Egress pins and explicit identity
// lists describe closed topologies; discovery is for the automatic mode.
func (s *Service) discoverLocalD2(lost domain.PeerIdentity) {
	d := &s.localD2.discovery
	if lost.IsZero() || !s.cfg.AllowPrivatePeers || len(s.localD2.allowlist) != 0 || s.runCtx.Err() != nil {
		return
	}
	if _, pinned := s.connectOnlyTarget(); pinned {
		return
	}
	self := domain.PeerIdentityFromWire(s.identity.Address)
	bucket := d2Bucket(self, lost)
	if bucket < 0 {
		return
	}
	now := time.Now()
	// Avoid a registry walk while another disconnect has used the window.
	d.mu.Lock()
	if now.Sub(d.requested) < d2SampleInterval {
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()
	var witness localD2Link
	s.peerMu.RLock()
	var residents d2BucketPeers
	s.forEachConnLocked(func(info connInfo) bool {
		if d2Bucket(self, info.identity) == bucket {
			if link, ok := s.d2Neighbor(info, now); ok {
				residents.offer(d2Peer{info.identity, link}, self)
			}
		}
		return residents[len(residents)-1].id.IsZero()
	})
	if !residents[len(residents)-1].id.IsZero() {
		s.peerMu.RUnlock()
		return
	}
	for _, addr := range s.cfg.BootstrapPeers {
		peer := s.sessions[domain.PeerAddress(addr)]
		if peer == nil || peer.peerIdentity == lost {
			continue
		}
		info, ok := s.connInfoByIDLocked(peer.connID)
		if !ok {
			continue
		}
		if link, eligible := s.d2Neighbor(info, now); eligible {
			witness = link
			break
		}
	}
	s.peerMu.RUnlock()
	if witness.core == nil {
		return
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return
	}
	nonce := hex.EncodeToString(token[:])
	d.mu.Lock()
	defer d.mu.Unlock()
	now = time.Now()
	if now.Sub(d.requested) < d2SampleInterval {
		return
	}
	d.requested = now
	d.witness = witness.core.ConnID()
	d.nonce = nonce
	if witness.core.Send(protocol.Frame{Type: d2SampleRequest, ID: nonce, Count: bucket + 1}) != netcore.SendOK {
		d.nonce = ""
	}
}

// Advertise only a loopback endpoint that this witness actually dialled and
// authenticated. An inbound socket's ephemeral source port is never offered.
func (s *Service) answerLocalD2Sample(source domain.ConnID, frame protocol.Frame) {
	bucket := frame.Count - 1
	if bucket < 0 || bucket >= 160 || len(frame.ID) != 32 {
		return
	}
	if _, err := hex.DecodeString(frame.ID); err != nil {
		return
	}
	now := time.Now()
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	info, ok := s.connInfoByIDLocked(source)
	if !ok {
		return
	}
	in, ok := s.d2Neighbor(info, now)
	if !ok {
		return
	}
	d := &s.localD2.discovery
	d.mu.Lock()
	if now.Sub(d.answered) < d2SampleInterval {
		d.mu.Unlock()
		return
	}
	d.answered = now
	d.mu.Unlock()
	var hint string
	var best domain.PeerIdentity
	s.forEachConnLocked(func(other connInfo) bool {
		if other.dir != netcore.Outbound || d2Bucket(info.identity, other.identity) != bucket || !d2Loopback(string(other.address)) {
			return true
		}
		if _, eligible := s.d2Neighbor(other, now); eligible && (best.IsZero() || d2Closer(other.identity, best, info.identity) || (other.identity == best && string(other.address) < hint)) {
			best, hint = other.identity, string(other.address)
		}
		return true
	})
	if hint != "" {
		in.core.Send(protocol.Frame{Type: d2SampleReply, ID: frame.ID, Peers: []string{hint}})
	}
}

// Consume at most one numeric loopback endpoint on the original request.
func (d *d2Discovery) takeHint(connID domain.ConnID, frame protocol.Frame, now time.Time) (domain.PeerAddress, bool) {
	if len(frame.Peers) != 1 {
		return "", false
	}
	endpoint, err := netip.ParseAddrPort(frame.Peers[0])
	if err != nil || !endpoint.Addr().IsLoopback() || endpoint.Addr().Zone() != "" || endpoint.Port() == 0 {
		return "", false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.nonce == "" || frame.ID != d.nonce || connID != d.witness || !now.Before(d.requested.Add(d2SampleInterval)) {
		return "", false
	}
	d.nonce = ""
	return domain.PeerAddress(endpoint.String()), true
}

func (s *Service) acceptLocalD2Sample(session *peerSession, frame protocol.Frame) {
	if session == nil || session.netCore == nil || !slices.Contains(s.cfg.BootstrapPeers, string(session.address)) || !s.outboundControlFrameAllowed(session) {
		return
	}
	endpoint, ok := s.localD2.discovery.takeHint(session.connID, frame, time.Now())
	if !ok {
		return
	}
	if _, pinned := s.connectOnlyTarget(); pinned {
		return
	}
	// Recheck the very same published session. The hint only enters normal
	// candidate admission; an endpoint or a hint cannot authorize D2 routing.
	s.peerMu.RLock()
	info, found := s.connInfoByIDLocked(session.connID)
	var live bool
	if found {
		link, ok := s.d2Neighbor(info, time.Now())
		live = ok && link.core == session.netCore
	}
	s.peerMu.RUnlock()
	if live && s.addPeerAddress(endpoint, "", domain.PeerIdentity{}) {
		s.connManager.EmitHint(NewPeersDiscovered{Count: 1})
	}
}
