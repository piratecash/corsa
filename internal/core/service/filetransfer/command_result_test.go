package filetransfer

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

// Each command crosses the same dispatch boundary used by both transports.
// Real mapping reloads and an unwritable path distinguish durable transitions
// from in-memory progress. Network errors after a commit cannot retract it.
func TestFileCommandResultsAcrossRestart(t *testing.T) {
	dir := testDownloadDir(t)
	tx := t.TempDir()
	store, err := NewFileStore(tx)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("abcdefgh")
	hash := hashContent(data)
	if err := os.WriteFile(filepath.Join(tx, hash+".bin"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	const id = domain.FileID("transfer")
	peer := domaintest.ID("peer")
	var sent []domain.FileAction
	var events int
	cfg := Config{
		Store: store, LocalID: ftFixtureIdentity(), DownloadDir: dir,
		MappingsPath:               filepath.Join(dir, "transfers.json"),
		OnReceiverDownloadComplete: func(ReceiverDownloadCompletedEvent) { events++ },
		SendCommand: func(_ domain.PeerIdentity, p domain.FileCommandPayload) error {
			sent = append(sent, p.Command)
			if p.Command == domain.FileActionChunkResp {
				var response domain.ChunkResponsePayload
				if json.Unmarshal(p.Data, &response) != nil || response.Data != base64.RawURLEncoding.EncodeToString(data) {
					t.Fatalf("request size not clamped: %s", p.Data)
				}
				return nil
			}
			return errors.New("offline after commit")
		},
	}
	m := NewFileTransferManager(cfg)
	out, in := ftOutgoingRef(m, id, peer), ftIncomingRef(m, id, peer)
	m.senderMaps[out] = &senderFileMapping{Ref: out, FileID: id, FileHash: hash, FileSize: 8, FileName: "data", Recipient: peer, State: senderAnnounced}
	m.receiverMaps[in] = testReceiverMapping(m, id, peer, hash, "data", 8, 4, receiverDownloading)
	if err := m.saveMappingsLockedErr(); err != nil {
		t.Fatal(err)
	}
	restart := func() {
		t.Helper()
		m = NewFileTransferManager(cfg)
		if m.Err() != nil || m.senderMaps[out] == nil || m.receiverMaps[in] == nil {
			t.Fatalf("missing restored mappings: %v", m.Err())
		}
	}
	check := func(action domain.FileAction, body any, want CommandResult) {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		p := &domain.FileCommandPayload{Command: action, Data: raw}
		if result := m.HandleLocalFileCommand(domaintest.ID("other"), p); result != CommandRejected {
			t.Fatalf("%s accepted foreign sender", action)
		}
		if result := m.HandleLocalFileCommand(peer, &domain.FileCommandPayload{Command: action, Data: json.RawMessage("{")}); result != CommandRejected {
			t.Fatalf("%s accepted malformed JSON", action)
		}
		n := len(sent)
		if result := m.HandleLocalFileCommand(peer, p); result != want {
			t.Fatalf("%s: got %d want %d", action, result, want)
		}
		if want != CommandAccepted && n != len(sent) {
			t.Fatalf("%s sent a follow-up despite failure", action)
		}
	}
	failCommit := func(action domain.FileAction, body any) {
		t.Helper()
		// A regular file as the parent works even when testing as root.
		m.mappingsPath = filepath.Join(cfg.MappingsPath, "blocked")
		check(action, body, CommandFailed)
		m.mappingsPath = cfg.MappingsPath
	}

	req := domain.ChunkRequestPayload{FileID: id, Size: ^uint32(0)}
	check(domain.FileActionChunkReq, domain.ChunkRequestPayload{FileID: id, Offset: 8}, CommandRejected)
	failCommit(domain.FileActionChunkReq, req)
	if sm := m.senderMaps[out]; sm.State != senderAnnounced || sm.ServingEpoch != 0 {
		t.Fatal("failed commit published a serving epoch")
	}
	check(domain.FileActionChunkReq, req, CommandAccepted)
	restart()
	check(domain.FileActionChunkReq, req, CommandAccepted)
	if sm := m.senderMaps[out]; sm.State != senderServing || sm.ServingEpoch != 1 || sm.ProgressBytes != 8 {
		t.Fatal("duplicate request changed serving run")
	}

	resp := domain.ChunkResponsePayload{FileID: id, Epoch: 1, Data: base64.RawURLEncoding.EncodeToString(data[:4])}
	rm := m.receiverMaps[in]
	partial := rm.PartialPath
	rm.PartialPath = dir
	check(domain.FileActionChunkResp, resp, CommandFailed)
	rm.PartialPath = partial
	failCommit(domain.FileActionChunkResp, resp)
	if rm.ServingEpoch != 0 || rm.BytesReceived != 0 || rm.NextOffset != 0 {
		t.Fatal("failed commit advanced receiver")
	}
	check(domain.FileActionChunkResp, resp, CommandAccepted)
	restart()
	check(domain.FileActionChunkResp, resp, CommandRejected)
	resp.Offset = 4
	resp.Data = base64.RawURLEncoding.EncodeToString(data[4:])
	resp.Epoch = 0
	check(domain.FileActionChunkResp, resp, CommandRejected)
	resp.Epoch = 1
	failCommit(domain.FileActionChunkResp, resp)
	if rm := m.receiverMaps[in]; rm.State != receiverDownloading || rm.NextOffset != 4 || events != 0 {
		t.Fatal("uncommitted final chunk finished download")
	}
	// The bytes are already on disk at EOF but the durable mapping still
	// names the last chunk. A restart must allow that same offset again.
	restart()
	if rm := m.receiverMaps[in]; rm.State != receiverDownloading || rm.NextOffset != 4 {
		t.Fatal("restart skipped an uncommitted final chunk")
	}
	check(domain.FileActionChunkResp, resp, CommandAccepted)
	restart()
	check(domain.FileActionChunkResp, resp, CommandRejected)
	if m.receiverMaps[in].State != receiverWaitingAck || events != 1 {
		t.Fatal("final chunk was not verified exactly once")
	}

	dl := domain.FileDownloadedPayload{FileID: id}
	check(domain.FileActionDownloaded, dl, CommandRejected)
	dl.Epoch = 1
	failCommit(domain.FileActionDownloaded, dl)
	if m.senderMaps[out].State != senderServing {
		t.Fatal("failed completion freed serving state")
	}
	check(domain.FileActionDownloaded, dl, CommandAccepted)
	when := m.senderMaps[out].CompletedAt
	restart()
	check(domain.FileActionDownloaded, dl, CommandAccepted)
	if !m.senderMaps[out].CompletedAt.Equal(when) || len(sent) != 6 || sent[4] != domain.FileActionDownloadedAck || sent[5] != domain.FileActionDownloadedAck {
		t.Fatalf("duplicate completion must only repeat the ack, sent=%v", sent)
	}
	ack := domain.FileDownloadedAckPayload{FileID: id}
	check(domain.FileActionDownloadedAck, ack, CommandRejected)
	ack.Epoch = 1
	failCommit(domain.FileActionDownloadedAck, ack)
	if m.receiverMaps[in].State != receiverWaitingAck {
		t.Fatal("failed ack suppressed retries")
	}
	check(domain.FileActionDownloadedAck, ack, CommandAccepted)
	restart()
	check(domain.FileActionDownloadedAck, ack, CommandRejected)
	if m.receiverMaps[in].State != receiverCompleted || m.senderMaps[out].State != senderCompleted || events != 1 {
		t.Fatal("completion did not survive restart")
	}
}

// Simulate a crash after the last chunk and its verifying state were
// committed, before the verifier could publish the completed download.
func TestFileCommandLastChunkRestartBeforeRename(t *testing.T) {
	dir := testDownloadDir(t)
	peer := domaintest.ID("peer")
	const id = domain.FileID("last-chunk")
	data := []byte("abcdef")
	cfg := Config{LocalID: ftFixtureIdentity(), DownloadDir: dir, MappingsPath: filepath.Join(dir, "transfers.json"),
		SendCommand: func(domain.PeerIdentity, domain.FileCommandPayload) error { return nil }}
	m := NewFileTransferManager(cfg)
	rm := testReceiverMapping(m, id, peer, hashContent(data), "file.bin", 6, 4, receiverDownloading)
	m.receiverMaps[rm.Ref] = rm
	if err := os.WriteFile(rm.PartialPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	rm.BytesReceived, rm.NextOffset = 4, 4
	_, status := m.commitChunkProgressLocked(rm.Ref, 4, 2, rm.Generation, 7)
	m.mu.Unlock()
	if status != chunkCommitOK || rm.State != receiverVerifying {
		t.Fatal("missing durable final chunk")
	}
	m = NewFileTransferManager(cfg)
	rm = m.receiverMaps[rm.Ref]
	if rm == nil || rm.State != receiverWaitingRoute || rm.NextOffset != 4 || rm.ServingEpoch != 7 {
		t.Fatal("restart would try to resume at EOF or forget the epoch")
	}
	m.tickReceiverMappings()
	if got := m.HandleChunkResponse(peer, domain.ChunkResponsePayload{FileID: id, Offset: 4, Epoch: 7, Data: base64.RawURLEncoding.EncodeToString(data[4:])}); got != CommandAccepted || rm.State != receiverWaitingAck {
		t.Fatalf("final chunk after restart: result=%v state=%v", got, rm.State)
	}
}

func TestFileCommandLateSendFailurePreservesCommittedChunk(t *testing.T) {
	m := newTestTransferManager(t, testDownloadDir(t), nil)
	const id = domain.FileID("late-send")
	peer := domaintest.ID("peer")
	rm := testReceiverMapping(m, id, peer, hashContent([]byte("abcdef")), "file.bin", 6, 4, receiverAvailable)
	m.receiverMaps[rm.Ref] = rm
	m.sendCommand = func(_ domain.PeerIdentity, _ domain.FileCommandPayload) error {
		if rm.NextOffset == 0 {
			got := m.HandleChunkResponse(peer, domain.ChunkResponsePayload{FileID: id, Data: base64.RawURLEncoding.EncodeToString([]byte("abcd")), Epoch: 3})
			if got != CommandAccepted {
				t.Fatalf("response result %d", got)
			}
		}
		return errors.New("late send error")
	}
	if err := m.StartDownloadRef(rm.Ref); err == nil {
		t.Fatal("missing send error")
	}
	if rm.NextOffset != 4 || rm.State != receiverDownloading || rm.ServingEpoch != 3 {
		t.Fatal("late send error rolled back accepted chunk")
	}
}

// Every send returns an ambiguous error before its peer receives the command.
// The FIFO must still drain once, without an immediate retransmission, even
// when the download starts through a deferred or manual resume.
func TestUnconfirmedFileSendAcceptsLateReplies(t *testing.T) {
	for _, path := range []string{"initial", "manual_resume", "auto_resume", "stalled"} {
		t.Run(path, func(t *testing.T) {
			tx := t.TempDir()
			store, err := NewFileStore(tx)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("delayed")
			hash := hashContent(data)
			if err := os.WriteFile(filepath.Join(tx, hash+".bin"), data, 0o600); err != nil {
				t.Fatal(err)
			}
			a, b := domaintest.ID("sender"), domaintest.ID("receiver")
			wire := &epochWire{t: t, peers: make(map[domain.PeerIdentity]*Manager)}
			send := func(from domain.PeerIdentity) func(domain.PeerIdentity, domain.FileCommandPayload) error {
				return func(to domain.PeerIdentity, payload domain.FileCommandPayload) error {
					if err := wire.sendCommandFrom(from)(to, payload); err != nil {
						return err
					}
					return fmt.Errorf("late queue outcome: %w", ErrSendUnconfirmed)
				}
			}
			s := NewFileTransferManager(Config{LocalID: ftFixtureIdentityFor(a), Store: store, SendCommand: send(a)})
			r := NewFileTransferManager(Config{LocalID: ftFixtureIdentityFor(b), DownloadDir: testDownloadDir(t), SendCommand: send(b)})
			wire.peers[a], wire.peers[b] = s, r
			const id = domain.FileID("uncertain")
			out := ftOutgoingRef(s, id, b)
			sm := &senderFileMapping{Ref: out, FileID: id, FileHash: hash, FileSize: uint64(len(data)), FileName: "file.bin", Recipient: b, State: senderAnnounced}
			s.senderMaps[out] = sm
			rm := testReceiverMapping(r, id, a, hash, "file.bin", sm.FileSize, domain.DefaultChunkSize, receiverAvailable)
			r.receiverMaps[rm.Ref] = rm
			switch path {
			case "initial":
				err = r.StartDownloadRef(rm.Ref)
			case "manual_resume":
				rm.State = receiverWaitingRoute
				err = r.ForceRetryChunkRef(rm.Ref)
			case "auto_resume":
				rm.State = receiverWaitingRoute
				r.tickReceiverMappings()
			case "stalled":
				rm.State = receiverDownloading
				r.tickReceiverMappings()
			}
			if err != nil || rm.State != receiverDownloading || len(wire.queue) != 1 {
				t.Fatalf("must remain pending: state=%s queue=%d err=%v", rm.State, len(wire.queue), err)
			}
			wire.deliverAll()
			if sm.State != senderCompleted || rm.State != receiverCompleted || sm.ServingEpoch != 1 || rm.ServingEpoch != 1 || len(wire.emitted) != 4 {
				t.Fatalf("late replies: sender=%s receiver=%s epochs=%d/%d commands=%d", sm.State, rm.State, sm.ServingEpoch, rm.ServingEpoch, len(wire.emitted))
			}
		})
	}
}

func TestFileCommandRefusals(t *testing.T) {
	m := newTestTransferManager(t, testDownloadDir(t), nil)
	const id = domain.FileID("owned")
	peer := domaintest.ID("peer")
	other := domaintest.ID("other")
	out := ftOutgoingRef(m, id, peer)
	m.senderMaps[out] = &senderFileMapping{Ref: out, FileID: id, Recipient: peer, State: senderServing, ServingEpoch: 4}
	rm := testReceiverMapping(m, id, peer, hashContent([]byte("abcd")), "data", 4, 4, receiverDownloading)
	rm.ServingEpoch = 4
	m.receiverMaps[rm.Ref] = rm

	check := func(action domain.FileAction, body any) {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		p := &domain.FileCommandPayload{Command: action, Data: raw}
		unknown, wrong := m.CommandRefusals()
		if got := m.HandleLocalFileCommand(other, p); got != CommandRejected {
			t.Fatal("accepted wrong sender")
		}
		if action == domain.FileActionDownloadedAck {
			rm.State = receiverWaitingAck
		}
		if got := m.HandleObservedFileCommand(peer, p, nil); got != CommandRejected {
			t.Fatal("accepted wrong epoch or unavailable store")
		}
		if action != domain.FileActionChunkReq {
			wrong++
		}
		if u, w := m.CommandRefusals(); u != unknown+1 || w != wrong {
			t.Fatalf("%s: refusals %d/%d, want %d/%d", action, u, w, unknown+1, wrong)
		}
	}
	check(domain.FileActionChunkReq, domain.ChunkRequestPayload{FileID: id})
	check(domain.FileActionChunkResp, domain.ChunkResponsePayload{FileID: id, Epoch: 3, Data: base64.RawURLEncoding.EncodeToString([]byte("abcd"))})
	check(domain.FileActionDownloaded, domain.FileDownloadedPayload{FileID: id, Epoch: 5})
	check(domain.FileActionDownloadedAck, domain.FileDownloadedAckPayload{FileID: id, Epoch: 3})
	m.HandleFileDownloaded(peer, domain.FileDownloadedPayload{FileID: "unknown"})
	m.HandleLocalFileCommand(peer, &domain.FileCommandPayload{Command: domain.FileActionDownloadedAck, Data: json.RawMessage("{")})
	if unknown, wrong := m.CommandRefusals(); unknown != 5 || wrong != 3 {
		t.Fatalf("refusals %d/%d, want 5/3", unknown, wrong)
	}
}
