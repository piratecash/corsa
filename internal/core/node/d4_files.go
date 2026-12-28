package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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
	if peer.IsZero() || s.trust == nil || s.isSelfIdentity(peer) || s.userBlocks.Contains(peer) {
		return false
	}
	_, ok := s.trust.contactBoxKey(peer)
	return ok
}

// Called outside the file manager lock. Coalesce all waiting downloads
// into one local worker and use the ordinary D2 and D4 budgets.
func (s *Service) discoverFileRoute(peer domain.PeerIdentity) bool {
	return s.openFileRoute(peer, nil)
}

// An incoming file command can request a chunk before either side has a D4
// stream. Carry at most one already signed reply with the normal, budgeted
// lookup. No extra worker or retry queue is introduced.
// Only the worker that owns a new lookup may report a reply as queued.
func (s *Service) openFileRoute(peer domain.PeerIdentity, firstCommand []byte) bool {
	if !s.dhtPrimary() || s.runCtx == nil || !s.fileContact(peer) {
		return false
	}
	d := &s.localD2.delivery
	d.mu.Lock()
	now := time.Now()
	// A waiting download is retried by the manager. Do not spend a ticket
	// when no origin slot is free to use it.
	if d.fileOpening == peer || d.files[peer] != nil || !d.originAvailable(now) {
		d.mu.Unlock()
		return firstCommand == nil
	}
	if _, reserved := d.files[peer]; !d.fileOpening.IsZero() || now.Before(d.nextFileLookup) || reserved {
		d.mu.Unlock()
		return false
	}
	d.fileOpening = peer
	d.nextFileLookup = now.Add(15 * time.Second)
	d.mu.Unlock()
	if !s.goOwnedRunWorker(s.runCtx.Done(), func() {
		retryFirst := false
		defer func() { s.finishFileLookup(peer, retryFirst) }()
		lookup, first, secret, err := s.lookupD2(s.runCtx, peer, true, 2, func() bool {
			return s.fileContact(peer) && s.isPeerReachable(peer)
		})
		if err != nil {
			// A key exchange and the announcement can consume the local
			// lookup budget. Both outcomes precede any stream write. Keep
			// the first reply instead of waiting for a remote chunk retry.
			fallback := errors.Is(err, context.DeadlineExceeded)
			if errors.Is(err, errD2Busy) {
				fallback = s.waitFileMesh(peer, now.Add(peerRequestTimeout))
			}
			if fallback && s.runCtx.Err() == nil && s.fileContact(peer) && s.isPeerReachable(peer) {
				d.allowFileMesh(peer, time.Now())
				if firstCommand != nil {
					s.sendOverlayFile(peer, firstCommand)
				} else {
					retryFirst = d.fileMeshAllowed(peer)
				}
			}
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
				s.d4FileSession(conn, peer, true, firstCommand)
			}
		})
	}) {
		s.finishFileLookup(peer, false)
		return false
	}
	return true
}

func (s *Service) finishFileLookup(peer domain.PeerIdentity, retryFirst bool) {
	d := &s.localD2.delivery
	d.mu.Lock()
	d.fileOpening = domain.PeerIdentity{}
	d.mu.Unlock()
	if s.runCtx.Err() != nil {
		return
	}
	manager, err := s.getFileTransferManager()
	if err != nil {
		return
	}
	manager.FileRouteChanged(peer)
	if !retryFirst {
		return
	}

	// A v33 relay can advertise the route before its transit snapshot
	// refreshes (up to 1.5s). Keep this worker for one check, without
	// holding a lookup slot or delaying the initial request.
	resumed := time.Now()
	select {
	case <-s.runCtx.Done():
		return
	case <-time.After(2 * time.Second):
	}
	if s.runCtx.Err() == nil && d.fileMeshAllowed(peer) && s.fileContact(peer) &&
		s.isPeerReachable(peer) && s.fileCanary(s.datagramLayer(), peer) == nil {
		manager.RetryFirstMeshChunks(peer, resumed)
	}
}

// A rejected lookup never reaches awaitLocalD2. Keep the one pending
// command while the reverse route converges, within the original deadline.
// No new FIND_NODE start or circuit is needed.
func (s *Service) waitFileMesh(peer domain.PeerIdentity, deadline time.Time) bool {
	ctx, cancel := context.WithDeadline(s.runCtx, deadline)
	defer cancel()
	var next time.Time
	for ctx.Err() == nil && s.fileContact(peer) {
		if s.isPeerReachable(peer) {
			return true
		}
		next = s.queryMissingMeshRoute(peer, time.Now(), next)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d4MeshPoll):
		}
	}
	return false
}

// No transfer data or keys enter the routing table. The authenticated
// endpoint must also be authorized by the ordinary file router on each
// command, including after a contact is removed while the stream is live.
func (s *Service) d4FileSession(conn net.Conn, peer domain.PeerIdentity, dialer bool, firstCommand []byte) {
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
	delete(d.fileMeshUntil, peer)
	d.mu.Unlock()
	s.presenceProber.deferDHTForFile()
	defer func() {
		d.mu.Lock()
		delete(d.files, peer)
		d.mu.Unlock()
		manager.FileRouteChanged(peer)
	}()
	if firstCommand != nil {
		if !s.fileContact(peer) || !s.sendOverlayFile(peer, firstCommand) {
			return
		}
	}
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
	if !s.dhtPrimary() || len(data) >= d4FileLine {
		return false
	}
	conn := s.fileOverlay(peer)
	if conn == nil {
		if s.localD2.delivery.fileMeshAllowed(peer) {
			return s.sendMeshFile(peer, data)
		}
		return s.openFileRoute(peer, data)
	}
	// A single TLS write keeps concurrent commands from interleaving.
	_, err := conn.Write(append(data, '\n'))
	return err == nil
}

// Let the accepted transfer exchange chunks and acknowledgements without a
// fresh timeout per command. The lookup interval bounds the number of
// entries. A successful stream supersedes the fallback immediately.
func (d *d4Delivery) allowFileMesh(peer domain.PeerIdentity, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, opening := d.files[peer]; opening {
		return
	}
	if d.fileMeshUntil == nil {
		d.fileMeshUntil = make(map[domain.PeerIdentity]time.Time)
	}
	for id, until := range d.fileMeshUntil {
		if !now.Before(until) {
			delete(d.fileMeshUntil, id)
		}
	}
	d.fileMeshUntil[peer] = now.Add(time.Minute)
}

func (d *d4Delivery) fileMeshAllowed(peer domain.PeerIdentity) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return time.Now().Before(d.fileMeshUntil[peer])
}

func (s *Service) sendMeshFile(peer domain.PeerIdentity, data []byte) bool {
	s.fileMu.RLock()
	router := s.fileRouter
	s.fileMu.RUnlock()
	return router != nil && s.fileContact(peer) && router.SendMeshFileCommand(peer, data) == nil
}
