package node

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// Only negotiated overlay_dm_v1 neighbors interpret the high bits of a
// hop-local FIND_NODE id. The remaining bits are random at every hop.
// Normal lookups neither reserve a circuit nor pay for an inner handshake.
const (
	d4Mask      domain.FindNodeRequestID = 0xffff000000000000
	d4Prefix    domain.FindNodeRequestID = 0xd401000000000000
	d4Data                               = "overlay_dm_data"
	d4Lifetime                           = 20 * time.Second
	d4Chunk                              = 24 << 10
	d4MaxBytes                           = 192 << 10
	d4MaxChunks                          = 48
)

func challengeForNetwork(network domain.NetworkID, secret [32]byte) domain.FindNodeChallenge {
	b := []byte("corsa-find-node-challenge-v1\x00")
	b = binary.BigEndian.AppendUint16(b, uint16(len(network)))
	b = append(b, network...)
	return sha256.Sum256(append(b, secret[:]...))
}

type d4Delivery struct {
	mu    sync.Mutex
	paths map[string]*d4Path
	// Target-only replay window. Never evict unexpired challenges to
	// admit new ones, even after the corresponding TLS session closes.
	issued         map[domain.FindNodeChallenge]d4Ticket
	sending        messageIdentity
	controlSending bool
	files          map[domain.PeerIdentity]net.Conn
	fileOpening    domain.PeerIdentity
	nextFileLookup time.Time
}

type d4Ticket struct {
	at   time.Time
	from domain.PeerIdentity
}

type d4Path struct {
	source   domain.PeerIdentity // authenticated last hop at the target
	relay    *d2RelayStart       // only at a forwarding node
	request  protocol.FindNodeRequest
	up, down *netcore.NetCore
	expires  time.Time
	timer    *time.Timer
	// Only endpoints have an inbox. Network readers never block on TLS.
	inbox   chan []byte
	started bool
	flows   [2]d4Flow
}

type d4Flow struct{ chunks, bytes int }

func (f *d4Flow) charge(n int) bool {
	if n <= 0 || n > d4Chunk || f.chunks >= d4MaxChunks || f.bytes+n > d4MaxBytes {
		return false
	}
	f.chunks++
	f.bytes += n
	return true
}

func (s *Service) d4Source(link localD2Link) bool {
	if link.core == nil || !s.dhtPrimary() {
		return false
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	info, ok := s.connInfoByIDLocked(link.core.ConnID())
	if !ok {
		return false
	}
	live, ok := s.d2Neighbor(info, time.Now(), domain.CapOverlayDMV1, domain.CapOverlayFindNodeV1)
	return ok && live == link
}

// Separate limits for origin, relay and target. A remote peer cannot
// exhaust the local origin's allowance. Never replace a live ticket.
func (s *Service) d4Reserve(path *d4Path) bool {
	req, up, down := path.request, path.up, path.down
	if up != nil && down != nil && !s.localD2.xorRelay {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	id := hex.EncodeToString(req.Challenge[:])
	now := time.Now()
	same, shared := 0, 0
	if d.paths == nil {
		d.paths = make(map[string]*d4Path)
	}
	for key, p := range d.paths {
		if !now.Before(p.expires) {
			delete(d.paths, key)
			continue
		}
		if (p.up == nil) == (up == nil) && (p.down == nil) == (down == nil) {
			same++
			if p.up == up {
				shared++
			}
		}
	}
	if d.paths[id] != nil || same >= 8 || shared >= 2 {
		return false
	}
	if down == nil && !d.issue(req.Challenge, path.source, now) {
		return false
	}
	path.expires = now.Add(d4Lifetime)
	if up == nil || down == nil {
		path.inbox = make(chan []byte, d4MaxChunks)
	}
	d.paths[id] = path
	path.timer = time.AfterFunc(d4Lifetime, func() { d.remove(id, path) })
	return true
}

// Caller holds mu. A bounded rolling window also limits inbound TLS work.
func (d *d4Delivery) issue(key domain.FindNodeChallenge, from domain.PeerIdentity, now time.Time) bool {
	if d.issued == nil {
		d.issued = make(map[domain.FindNodeChallenge]d4Ticket)
	}
	same := 0
	for k, ticket := range d.issued {
		if now.Sub(ticket.at) >= time.Minute {
			delete(d.issued, k)
		} else if ticket.from == from {
			same++
		}
	}
	if _, duplicate := d.issued[key]; from.IsZero() || duplicate || same >= 4 || len(d.issued) >= 16 {
		return false
	}
	d.issued[key] = d4Ticket{at: now, from: from}
	return true
}

// Reserve before publishing a response so fast data cannot miss its path.
// A synchronous admission refusal returns both reservations unless the
// session already started. Closing an admitted session never refunds it.
func (d *d4Delivery) refuseTarget(p *d4Path) {
	id := hex.EncodeToString(p.request.Challenge[:])
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.paths[id] == p && !p.started {
		p.timer.Stop()
		delete(d.paths, id)
		delete(d.issued, p.request.Challenge)
	}
}

func (d *d4Delivery) remove(id string, p *d4Path) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.paths[id] == p {
		delete(d.paths, id)
	}
}

func d4Send(dst *netcore.NetCore, id, encoded string) bool {
	return dst.SendDHT(protocol.Frame{Type: d4Data, ID: id, Ciphertext: encoded}) == netcore.SendOK
}

func (s *Service) d4Receive(source domain.ConnID, frame protocol.Frame) {
	if !s.dhtPrimary() || len(frame.ID) != 64 || len(frame.Ciphertext) > base64.StdEncoding.EncodedLen(d4Chunk) {
		return
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	p := d.paths[frame.ID]
	if p == nil || !time.Now().Before(p.expires) {
		return
	}
	var dst *netcore.NetCore
	direction := 0
	switch {
	case p.up != nil && p.up.ConnID() == source:
		dst = p.down
	case p.down != nil && p.down.ConnID() == source:
		dst = p.up
		direction = 1
	default:
		return
	}
	data, err := base64.StdEncoding.Strict().DecodeString(frame.Ciphertext)
	if err != nil || !p.flows[direction].charge(len(data)) {
		return
	}
	if dst != nil {
		if !d4Send(dst, frame.ID, frame.Ciphertext) {
			delete(d.paths, frame.ID)
		} else if p.relay != nil && p.flows[0].chunks > 0 && p.flows[1].chunks > 0 {
			p.relay.exchanged.Store(true)
		}
		return
	}
	// At most d4MaxChunks writes are possible per endpoint.
	p.inbox <- data
	if p.down == nil && !p.started {
		p.started = true
		s.goOwnedRunWorker(s.runCtx.Done(), func() { s.d4Accept(p) })
	}
}

// A pipe provides cancellable reads and deadlines for the existing v2 TLS
// handshake. Writes only enqueue bounded chunks on the original peer.
type d4Conn struct {
	net.Conn
	dst  *netcore.NetCore
	id   string
	flow d4Flow
}

func (c *d4Conn) Write(data []byte) (int, error) {
	n := 0
	for len(data) > 0 {
		size := min(len(data), d4Chunk)
		if !c.flow.charge(size) || !d4Send(c.dst, c.id, base64.StdEncoding.EncodeToString(data[:size])) {
			return n, io.ErrClosedPipe
		}
		n += size
		data = data[size:]
	}
	return n, nil
}

// Scope both TLS exporter proofs to this network, purpose and challenge.
// Inner greetings do not publish addresses, create peers or confer transit.
func (s *Service) d4Session(parent context.Context, p *d4Path, use func(context.Context, net.Conn, sessionv2.Peer)) {
	id := hex.EncodeToString(p.request.Challenge[:])
	defer s.localD2.delivery.remove(id, p)
	ctx, cancel := context.WithDeadline(parent, p.expires)
	defer cancel()
	dst := p.down
	if dst == nil {
		dst = p.up
	}
	raw, input := net.Pipe()
	defer func() { _ = raw.Close() }()
	defer func() { _ = input.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer func() { _ = input.Close() }()
		for {
			select {
			case data := <-p.inbox:
				if _, err := input.Write(data); err != nil {
					return
				}
			case <-ctx.Done():
				return
			case <-dst.WriterDone():
				return
			}
		}
	}) {
		return
	}
	wire := &d4Conn{Conn: raw, dst: dst, id: id}
	local, err := sessionv2.NewD4Local(s.identity, p.request.Challenge)
	if err != nil {
		return
	}
	var session sessionv2.ProvenSession
	intro := protocol.Frame{Version: config.ProtocolVersion, MinimumProtocolVersion: config.MinimumProtocolVersion}
	if p.down == nil {
		// The signed inner introduction lets an origin fall back before
		// sending a command that the destination cannot decode.
		intro.Capabilities = []string{d4Contacts}
		if s.datagramLayer() != nil {
			intro.Capabilities = append(intro.Capabilities, d4Reactions)
		}
		session, err = sessionv2.Accept(ctx, wire, local, intro, s.secureSessions.certificates, sessionv2.DefaultTimeouts)
	} else {
		session, err = sessionv2.Dial(ctx, wire, local, intro, sessionv2.ExpectPeer(p.request.Target), sessionv2.DefaultTimeouts)
	}
	if err != nil {
		return
	}
	peer, err := session.Peer()
	if err != nil || s.isSelfIdentity(peer.Identity) {
		return
	}
	conn, err := session.Conn()
	if err != nil || conn.SetDeadline(p.expires) != nil {
		return
	}
	s.rememberEndpoint(peer.Identity, peer.Intro.Version)
	use(ctx, conn, peer)
}

// If a previously unknown endpoint proves a different version, discard the
// unused ticket and pay for a fresh lookup. Never retry a failed proof or
// transmit application data twice. Both lookups use the normal D2 budget.
func (s *Service) dialD4(ctx context.Context, target domain.PeerIdentity, attempts int, use func(context.Context, net.Conn, sessionv2.Peer, d4Message)) error {
	network := s.endpointNetwork(target)
	for i := 0; i < 2; i++ {
		lookup, first, secret, err := s.lookupForNetwork(ctx, target, true, attempts, network)
		if err != nil {
			return err
		}
		path := &d4Path{request: lookup.Request, down: first.core}
		if !s.d4Reserve(path) {
			return errD2Busy
		}
		changed := false
		s.d4Session(ctx, path, func(ctx context.Context, conn net.Conn, peer sessionv2.Peer) {
			if peer.Identity != target {
				return
			}
			if actual := domain.PeerNetwork(peer.Intro.Version); actual != network {
				network = actual
				changed = true
				return
			}
			use(ctx, conn, peer, d4Message{Secret: secret, Ticket: lookup.Answer})
		})
		if !changed {
			return nil
		}
		attempts = 1
	}
	return errD2NoNeighbor
}
