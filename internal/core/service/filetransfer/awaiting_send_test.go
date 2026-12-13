package filetransfer

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

// awaiting_send_test.go covers the sender mapping of a file announce held
// for its recipient's post-quantum key: it keeps the blob, survives a
// restart, is never served before the announce leaves, and is bounded.

// storeBlobForTest puts one transmit blob into the manager's store and
// returns its hash.
func storeBlobForTest(t *testing.T, m *Manager, content string) string {
	t.Helper()
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, []byte(content), 0o600); err != nil {
		t.Fatalf("write source: %v", err)
	}
	hash, err := m.StoreFileForTransmit(source)
	if err != nil {
		t.Fatalf("store blob: %v", err)
	}
	return hash
}

// holdAnnounceForTest commits an awaiting mapping for a fresh announce of
// hash to peer.
func holdAnnounceForTest(t *testing.T, m *Manager, hash string, id domain.FileID, peer domain.PeerIdentity) domain.MessageRef {
	t.Helper()
	token, err := m.PrepareFileAnnounce(hash, "photo.jpg", "image/jpeg", 9)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	ref := ftOutgoingRef(m, id, peer)
	if err := token.CommitAwaitingRef(ref, peer); err != nil {
		t.Fatalf("commit awaiting: %v", err)
	}
	return ref
}

func TestAwaitingAnnounceIsNotServedUntilItLeaves(t *testing.T) {
	m, _, _ := newCleanupIntentManager(t)
	peer := domaintest.ID("bob")
	const id = domain.FileID("51515151-5151-4515-8515-515151515151")
	ref := holdAnnounceForTest(t, m, storeBlobForTest(t, m, "nine byte"), id, peer)

	if _, _, state, found := m.SenderProgressRef(ref); !found || state != "awaiting_send" {
		t.Fatalf("state = %q (found %v), want awaiting_send", state, found)
	}
	m.mu.Lock()
	_, err := m.validateChunkRequest(peer, domain.ChunkRequestPayload{FileID: id, Offset: 0, Size: 9})
	m.mu.Unlock()
	if err == nil {
		t.Fatal("a chunk of an announce that has not left was served")
	}
	if active := m.activeSenderCountLocked(); active != 0 {
		t.Fatalf("an awaiting announce takes %d active slots", active)
	}

	if err := m.ActivateAwaitingSendRef(ref); err != nil {
		t.Fatalf("activate: %v", err)
	}
	if _, _, state, _ := m.SenderProgressRef(ref); state != "announced" {
		t.Fatalf("state after the announce left = %q, want announced", state)
	}
	m.mu.Lock()
	_, err = m.validateChunkRequest(peer, domain.ChunkRequestPayload{FileID: id, Offset: 0, Size: 9})
	m.mu.Unlock()
	if err != nil {
		t.Fatalf("the announced file is not served: %v", err)
	}
	if err := m.ActivateAwaitingSendRef(ref); !errors.Is(err, ErrAwaitingSendMissing) {
		t.Fatalf("second activation = %v, want ErrAwaitingSendMissing", err)
	}
}

func TestAwaitingAnnounceSurvivesARestart(t *testing.T) {
	m, _, _ := newCleanupIntentManager(t)
	peer := domaintest.ID("bob")
	const id = domain.FileID("52525252-5252-4525-8525-525252525252")
	hash := storeBlobForTest(t, m, "nine byte")
	ref := holdAnnounceForTest(t, m, hash, id, peer)

	restarted := &Manager{
		localID:      m.localID,
		senderMaps:   make(map[domain.MessageRef]*senderFileMapping),
		receiverMaps: make(map[domain.MessageRef]*receiverFileMapping),
		store:        m.store,
		downloadDir:  m.downloadDir,
		mappingsPath: m.mappingsPath,
		stopCh:       make(chan struct{}),
	}
	active := restarted.loadMappings()

	if _, _, state, found := restarted.SenderProgressRef(ref); !found || state != "awaiting_send" {
		t.Fatalf("after a restart state = %q (found %v), want awaiting_send", state, found)
	}
	if active[hash] != 1 {
		t.Fatalf("the awaiting announce does not keep its blob across a restart: refs %d", active[hash])
	}
	if !restarted.AwaitingSendReady(ref) {
		t.Fatal("the restored awaiting announce is not ready to leave")
	}
	if held := m.RestoredAwaitingSendRefs(); len(held) != 0 {
		t.Fatalf("an announce held in this run is listed as restored: %v", held)
	}
	if held := restarted.RestoredAwaitingSendRefs(); len(held) != 1 || held[0] != ref {
		t.Fatalf("restored held announces = %v, want [%v]", held, ref)
	}
}

func TestAwaitingAnnounceWithoutItsBlobIsNotReady(t *testing.T) {
	m, transmitDir, _ := newCleanupIntentManager(t)
	peer := domaintest.ID("bob")
	hash := storeBlobForTest(t, m, "nine byte")
	ref := holdAnnounceForTest(t, m, hash, "53535353-5353-4535-8535-535353535353", peer)
	if !m.AwaitingSendReady(ref) {
		t.Fatal("an awaiting announce with its blob is not ready")
	}

	entries, err := os.ReadDir(transmitDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(transmitDir, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}

	if m.AwaitingSendReady(ref) {
		t.Fatal("an awaiting announce whose blob is gone is ready to leave")
	}
	if m.AwaitingSendReady(ftOutgoingRef(m, "54545454-5454-4545-8545-545454545454", peer)) {
		t.Fatal("an announce with no mapping at all is ready to leave")
	}
}

func TestAwaitingAnnouncesAreBounded(t *testing.T) {
	m, _, _ := newCleanupIntentManager(t)
	peer := domaintest.ID("bob")
	hash := storeBlobForTest(t, m, "nine byte")
	for i := 0; i < maxAwaitingSendMappings; i++ {
		m.senderMaps[ftOutgoingRef(m, domain.FileID(fmt.Sprintf("%08x-0000-4000-8000-000000000000", i)), peer)] = &senderFileMapping{
			FileHash: hash, Recipient: peer, State: senderAwaitingSend,
		}
	}

	_, err := m.PrepareFileAnnounce(hash, "photo.jpg", "image/jpeg", 9)

	if !errors.Is(err, ErrAwaitingSendLimitReached) {
		t.Fatalf("prepare past the bound = %v, want ErrAwaitingSendLimitReached", err)
	}
}
