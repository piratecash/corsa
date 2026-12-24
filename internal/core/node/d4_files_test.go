package node

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/routing"
	"github.com/piratecash/corsa/internal/core/service/filerouter"
)

func TestD4FileDownloadWithoutMesh(t *testing.T) {
	// Limit RIBs to direct hops. The pre-existing offer is registered offline:
	// neither a DM nor an earlier lookup can supply the missing route.
	nodes, keys, ids := d4TestChain(t, nil, 1)
	a, target := nodes[0], nodes[3]
	addLocalContact(t, a, keys[3])
	addLocalContact(t, target, keys[0])
	checkNoRoute := func() {
		t.Helper()
		if a.isPeerReachable(ids[3]) || target.isPeerReachable(ids[0]) {
			t.Fatal("file endpoints must have no direct or mesh route")
		}
	}
	checkNoRoute()
	untouched := offerDHTFile(t, a, target, []byte("not accepted"))
	// Seven chunks exceed one ticket after encryption and wire encoding.
	data := bytes.Repeat([]byte("abcdefgh"), 13<<10)
	id := offerDHTFile(t, a, target, data)
	if err := a.StartFileDownload(id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 6*time.Second, "first DHT file chunk", func() bool {
		got, _, _, _ := a.FileTransferProgress(id, false)
		return got > 0 && a.fileOverlay(ids[3]) != nil
	})
	checkNoRoute()
	first := a.fileOverlay(ids[3])
	for _, conn := range []net.Conn{first, target.fileOverlay(ids[0])} {
		if conn == nil || conn.SetDeadline(time.Now()) != nil {
			t.Fatal("could not interrupt the active file session")
		}
	}
	waitFor(t, 3*time.Second, "paused after stream interruption", func() bool {
		got, _, state, _ := a.FileTransferProgress(id, false)
		return state == "waiting_route" && got > 0 && got < uint64(len(data))
	})
	waitFor(t, 32*time.Second, "automatic DHT file resume and ack", func() bool {
		_, _, state, _ := a.FileTransferProgress(id, false)
		return state == "completed"
	})
	checkNoRoute()
	if resumed := a.fileOverlay(ids[3]); resumed == nil || resumed == first {
		t.Fatal("missing replacement session")
	}
	got, err := os.ReadFile(a.FileTransferFilePath(id, false))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes: %v", len(got), err)
	}
	if n, _, state, _ := a.FileTransferProgress(untouched, false); state != "available" || n != 0 {
		t.Fatal("unaccepted transfer was started")
	}
}

func TestD4FileStreamOnlyCarriesLocalCommands(t *testing.T) {
	_, owner := readyTestInputs(t)
	_, remote := readyTestInputs(t)
	self, peer := domain.PeerIdentityFromWire(owner.Address), domain.PeerIdentityFromWire(remote.Address)
	frame := protocol.FileCommandFrame{Type: protocol.FileCommandFrameType, SRC: peer, DST: self}
	accept := func(f protocol.FileCommandFrame) bool {
		raw, err := protocol.MarshalFileCommandFrame(f)
		if err != nil {
			t.Fatal(err)
		}
		return localOverlayFile(raw, peer, self)
	}
	if !accept(frame) {
		t.Fatal("local file frame refused")
	}
	for _, bad := range []protocol.FileCommandFrame{
		{Type: "ping", SRC: peer, DST: self},
		{Type: frame.Type, SRC: peer, DST: peer},
		{Type: frame.Type, SRC: self, DST: self},
	} {
		if accept(bad) {
			t.Fatal("accepted a non-file command, transit or mismatched author")
		}
	}
	if (&Service{}).discoverFileRoute(peer) {
		t.Fatal("started lookup with DHT disabled")
	}
}

func offerDHTFile(t *testing.T, a, target *Service, data []byte) domain.FileID {
	t.Helper()
	path := filepath.Join(t.TempDir(), "example.bin")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	hash, err := target.StoreFileForTransmit(path)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	id := domain.FileID(msg)
	size := uint64(len(data))
	token, err := target.PrepareFileAnnounce(hash, "example.bin", "application/octet-stream", size)
	if err != nil {
		t.Fatal(err)
	}
	if err := token.Commit(id, domain.PeerIdentityFromWire(a.Address())); err != nil {
		t.Fatal(err)
	}
	if err := a.RegisterIncomingFileTransfer(id, hash, "example.bin", "application/octet-stream", size, domain.PeerIdentityFromWire(target.Address())); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestD5PrimaryFile(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "DHT"
		if blocked {
			name = "blocked_then_resumed"
		}
		t.Run(name, func(t *testing.T) {
			nodes, keys, ids := d5Chain(t)
			a, target := nodes[0], nodes[3]
			addLocalContact(t, a, keys[3])
			addLocalContact(t, target, keys[0])
			var release func()
			if blocked {
				release = blockD5Circuits(t, a, ids[3])
			}
			data := bytes.Repeat([]byte("dht"), 8192)
			id := offerDHTFile(t, a, target, data)
			if err := a.StartFileDownload(id); err != nil {
				t.Fatal(err)
			}
			if blocked {
				if stats := a.DHTStats(); stats.LookupSuccesses != 0 || stats.LookupFailures != 0 {
					t.Fatalf("busy D4 spent a file lookup: %+v", stats)
				}
				if n, _, state, _ := a.FileTransferProgress(id, false); n != 0 || state != "waiting_route" {
					t.Fatalf("file escaped D4: bytes=%d state=%s", n, state)
				}
				release()
			}
			waitFor(t, 36*time.Second, "file and acknowledgement", func() bool {
				_, _, state, _ := a.FileTransferProgress(id, false)
				return state == "completed"
			})
			got, err := os.ReadFile(a.FileTransferFilePath(id, false))
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("file mismatch: %v", err)
			}
			if got := a.DHTStats().LookupSuccesses; got != 1 || a.fileOverlay(ids[3]) == nil {
				t.Fatalf("file path mismatch: lookups=%d blocked=%t", got, blocked)
			}
		})
	}
}

func TestD4FileMeshWithExhaustedLookupBudget(t *testing.T) {
	testFileMeshBudget(t, false)
}

func TestD4FileColdMesh(t *testing.T) {
	testFileMeshBudget(t, true)
}

func testFileMeshBudget(t *testing.T, cold bool) {
	t.Helper()
	nodes, keys, ids := d5Chain(t)
	receiver, sender := nodes[0], nodes[3]
	addLocalContact(t, receiver, keys[3])
	addLocalContact(t, sender, keys[0])
	data := bytes.Repeat([]byte("mixed"), 7000)
	id := offerDHTFile(t, receiver, sender, data)

	var reverse routing.RouteEntry
	var snapshots atomic.Int32
	if cold {
		// The first relay has advertised the destination but its file
		// router still reads an empty transit snapshot for the first request.
		relay := nodes[1]
		relay.fileMu.Lock()
		relay.fileRouter = filerouter.NewRouter(filerouter.RouterConfig{
			NonceCache: newDefaultNonceCache(), LocalID: ids[1], IsFullNode: relay.CanForward,
			RouteSnap: func() routing.Snapshot {
				if snapshots.Add(1) == 1 {
					return routing.Snapshot{}
				}
				return relay.loadRoutingSnapshot()
			},
			PeerRouteMeta: relay.fileTransferPeerRouteMeta,
			SessionSend:   relay.sendFileRawToPeer,
		})
		relay.fileMu.Unlock()
		// The sender learns the reverse route only after preparing the
		// reply. Keep periodic announcements from restoring it too early.
		reverse = sender.routingTable.Lookup(ids[0])[0]
		reverse.SeqNo += 1000
		if !sender.routingTable.WithdrawRoute(ids[0], reverse.NextHop, reverse.SeqNo) || sender.isPeerReachable(ids[0]) {
			t.Fatal("expected missing reverse route")
		}
	}

	// Reproduce both ends after key, DM and announcement lookups. The
	// receiver must wake up and the sender must retain its first reply.
	for _, s := range []*Service{receiver, sender} {
		d := s.localD2
		d.mu.Lock()
		for range d.starts {
			d.recordStart(time.Now(), nil)
		}
		d.mu.Unlock()
	}
	failures := sender.DHTStats().LookupFailures
	if err := receiver.StartFileDownload(id); err != nil {
		t.Fatal(err)
	}
	if cold {
		waitFor(t, 5*time.Second, "retried request at sender without a reverse route", func() bool {
			return snapshots.Load() > 1 && sender.DHTStats().LookupFailures > failures
		})
		if sender.isPeerReachable(ids[0]) {
			t.Fatal("reverse route appeared before the reply")
		}
		reverse.SeqNo++
		if _, err := sender.routingTable.UpdateRoute(reverse); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, "mesh download and ACK before the ordinary stall timeout", func() bool {
		_, _, state, _ := receiver.FileTransferProgress(id, false)
		return state == "completed"
	})
	if !receiver.localD2.delivery.fileMeshAllowed(ids[3]) || !sender.localD2.delivery.fileMeshAllowed(ids[0]) {
		t.Fatal("expected a mesh route on both endpoints")
	}
	got, err := os.ReadFile(receiver.FileTransferFilePath(id, false))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("downloaded %d bytes: %v", len(got), err)
	}
}

func TestD4FileMeshWindow(t *testing.T) {
	one := domain.PeerIdentityFromWire(mustGenerateIdentity(t).Address)
	two := domain.PeerIdentityFromWire(mustGenerateIdentity(t).Address)
	var d d4Delivery
	d.allowFileMesh(one, time.Now().Add(-time.Minute))
	if d.fileMeshAllowed(one) {
		t.Fatal("expired file route still selects mesh")
	}
	d.allowFileMesh(two, time.Now())
	if !d.fileMeshAllowed(two) || d.fileMeshAllowed(one) || len(d.fileMeshUntil) != 1 {
		t.Fatal("file fallback must be scoped to the timed-out peer")
	}
	d.files = map[domain.PeerIdentity]net.Conn{one: nil}
	d.allowFileMesh(one, time.Now())
	if d.fileMeshAllowed(one) {
		t.Fatal("fallback replaced a reserved stream")
	}
}
