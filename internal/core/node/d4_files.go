package node

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// Only inside a ticket-bound TLS stream. Old targets do not acknowledge
// this operation, so a FIND_NODE answer alone never makes a file reachable.
const (
	d4FileOpen  = "file_stream_v1"
	d4FileReady = "file_ready_v1\n"
	d4FileLine  = 64 << 10 // one encrypted 16 KiB chunk, including both base64 layers
)

func (s *Service) fileOverlay(peer domain.PeerIdentity) net.Conn {
	if !s.dhtPrimary() {
		return nil
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.files[peer]
}

func (s *Service) fileContact(peer domain.PeerIdentity) bool {
	if peer.IsZero() || s.trust == nil || s.isSelfIdentity(peer) {
		return false
	}
	_, ok := s.trust.contactBoxKey(peer)
	return ok
}

// For accepted downloads wait for an available or in-flight DHT
// lookup. During cooldown or contention mesh is immediately usable.
func (s *Service) preferFileDiscovery(peer domain.PeerIdentity) bool {
	if !s.dhtPrimary() || s.runCtx == nil || !s.fileContact(peer) {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, reserved := d.files[peer]; reserved {
		return false
	}
	return d.fileOpening == peer || (d.fileOpening.IsZero() && !time.Now().Before(d.nextFileLookup))
}

// Called outside the file manager lock. Coalesce all waiting downloads
// into one local worker and use the ordinary D2 and D4 budgets.
func (s *Service) discoverFileRoute(peer domain.PeerIdentity) bool {
	if !s.dhtPrimary() || s.runCtx == nil || !s.fileContact(peer) {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	now := time.Now()
	if d.fileOpening == peer || d.files[peer] != nil {
		d.mu.Unlock()
		return true
	}
	if _, reserved := d.files[peer]; !d.fileOpening.IsZero() || now.Before(d.nextFileLookup) || reserved {
		d.mu.Unlock()
		return false
	}
	d.fileOpening = peer
	d.nextFileLookup = now.Add(15 * time.Second)
	d.mu.Unlock()
	release := func() {
		d.mu.Lock()
		d.fileOpening = domain.PeerIdentity{}
		// If setup took longer than the ordinary cooldown, still give
		// the waiting transfer a chance to resume on mesh immediately.
		if now := time.Now(); !now.Before(d.nextFileLookup) {
			d.nextFileLookup = now.Add(time.Second)
		}
		d.mu.Unlock()
		// A refused or expired lookup must wake waiting downloads even
		// when there is no new mesh announcement.
		if s.runCtx.Err() == nil {
			if manager, err := s.getFileTransferManager(); err == nil {
				manager.FileRouteChanged(peer)
			}
		}
	}
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		defer release()
		lookup, first, secret, err := s.lookupD2(s.runCtx, peer, true)
		if err != nil {
			return
		}
		p := &d4Path{request: lookup.Request, down: first.core}
		if !s.d4Reserve(p) {
			return
		}
		s.d4Session(s.runCtx, p, func(ctx context.Context, conn net.Conn, remote sessionv2.Peer) {
			if ctx.Err() != nil || remote.Identity != peer {
				return
			}
			packet := d4Message{Secret: secret, Ticket: lookup.Answer, Message: protocol.Frame{Type: d4FileOpen}}
			if json.NewEncoder(conn).Encode(packet) == nil {
				s.d4FileSession(conn, peer, true)
			}
		})
	}) {
		release()
		return false
	}
	return true
}

// No transfer data or keys enter the routing table. The authenticated
// endpoint must also be authorized by the ordinary file router on each
// command, including after a contact is removed while the stream is live.
func (s *Service) d4FileSession(conn net.Conn, peer domain.PeerIdentity, dialer bool) {
	manager, err := s.getFileTransferManager()
	if err != nil || !s.fileContact(peer) {
		return
	}
	reader := bufio.NewReaderSize(conn, d4FileLine)
	if dialer {
		line, err := reader.ReadSlice('\n')
		if err != nil || string(line) != d4FileReady {
			return
		}
	}

	d := &s.localD2.delivery
	d.mu.Lock()
	if d.files == nil {
		d.files = make(map[domain.PeerIdentity]net.Conn)
	}
	if _, reserved := d.files[peer]; reserved {
		d.mu.Unlock()
		return
	}
	if !dialer {
		// Reserve before acknowledging. Never expose a stream to writers
		// until the entire ready line has gone out, or hold mu across I/O.
		d.files[peer] = nil
		d.mu.Unlock()
		_, err = io.WriteString(conn, d4FileReady)
		d.mu.Lock()
		if err != nil {
			delete(d.files, peer)
			d.mu.Unlock()
			return
		}
	}
	d.files[peer] = conn
	d.mu.Unlock()
	s.presenceProber.deferDHTForFile()
	defer func() {
		d.mu.Lock()
		delete(d.files, peer)
		d.mu.Unlock()
		manager.FileRouteChanged(peer)
	}()
	manager.FileRouteChanged(peer)
	// Bound command processing as well as ciphertext bytes and TLS lifetime.
	self := domain.PeerIdentityFromWire(s.identity.Address)
	for range 16 {
		line, err := reader.ReadSlice('\n')
		if err != nil || !localOverlayFile(line, peer, self) {
			return
		}
		s.handleFileCommandFrame(line, peer)
	}
}

func localOverlayFile(raw []byte, peer, self domain.PeerIdentity) bool {
	frame, err := protocol.UnmarshalFileCommandFrame(raw)
	return err == nil && frame.Type == protocol.FileCommandFrameType && frame.SRC == peer && frame.DST == self
}

func (s *Service) sendOverlayFile(peer domain.PeerIdentity, data []byte) bool {
	conn := s.fileOverlay(peer)
	if conn == nil || len(data) >= d4FileLine {
		return false
	}
	// A single TLS write keeps concurrent commands from interleaving.
	_, err := conn.Write(append(data, '\n'))
	return err == nil
}
