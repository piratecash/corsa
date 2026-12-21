package node

import (
	"slices"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestDatagramSelectionRequiresDestinationProofAndExplicitChoice(t *testing.T) {
	s, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	peer := domain.PeerIdentityFromWire(dst.Address())
	network := s.datagramLayer().network
	types := []domain.DType{domain.DTypeDMControl, domain.DTypeFileTransfer, domain.DTypeDeliveryReceipt, domain.DTypeDM}
	addLocalContact(t, s, dst.identity)
	issue := func(seq int, supportsDeletion, supportsRecovery bool) {
		t.Helper()
		record, err := protocol.BuildSignedIdentityRecord(dst.identity, protocol.IdentityRecordSpec{
			Network: network, Seq: domain.IdentityRecordSeq(seq), IssuedAt: uint64(time.Now().Unix()), DM: true,
			DTypes: domain.ExplicitDTypes(types), DMDeleteV1: supportsDeletion, DMRecoveryV1: supportsRecovery,
		})
		if err != nil {
			t.Fatal(err)
		}
		body, err := protocol.VerifyIdentityRecord(record, network, peer)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.adoptLiveLayerRecord(network, record, body, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	issue(1, false, false)
	if err := s.SetDatagramPeers(domain.DTypeDMRecovery, peer); err != nil {
		t.Fatal(err)
	}
	for _, dtype := range types {
		if s.preferDatagram(peer, dtype) {
			t.Fatalf("implicit selection for %s", dtype)
		}
		if err := s.SetDatagramPeers(dtype, peer); err != nil {
			t.Fatal(err)
		}
		if s.preferDatagram(peer, dtype) != (dtype != domain.DTypeDMControl) {
			t.Fatalf("reaction-only record mishandled for %s", dtype)
		}
	}
	issue(2, true, false)
	if s.preferDatagram(peer, domain.DTypeDMRecovery) {
		t.Fatal("deletion support alone enabled recovery")
	}
	issue(3, true, true)
	if !s.preferDatagram(peer, domain.DTypeDMRecovery) {
		t.Fatal("live recovery record ignored")
	}
	for _, dtype := range types {
		if !s.preferDatagram(peer, dtype) {
			t.Fatalf("missing selection for %s", dtype)
		}
		if err := s.SetDatagramPeers(dtype, peer, domain.PeerIdentity{}); err == nil || !s.preferDatagram(peer, dtype) {
			t.Fatalf("invalid update changed %s selection", dtype)
		}
	}
	if err := s.SetDatagramPeers(domain.DTypeFileTransfer); err != nil {
		t.Fatal(err)
	}
	if s.preferDatagram(peer, domain.DTypeFileTransfer) || !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("file reset affected another family")
	}
	// A stale retry after waking must not invalidate a fresh declaration.
	const deletion = domain.DMCommandConversationDelete
	const stale = `{"request_id":"stale"}`
	s.noteDatagramAttempt(peer, domain.DTypeDMControl, string(deletion), stale)
	key := datagramAttemptKey(peer, string(deletion), stale)
	s.datagramChoices.mu.Lock()
	s.datagramChoices.pending[domain.DTypeDMControl].times[key] = time.Now().Add(-datagramSupportLifetime)
	s.datagramChoices.mu.Unlock()
	s.NoteDeleteDatagramRetry(peer, deletion, stale)
	if !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("expired handoff invalidated current proof")
	}
	// Only a retry of the actual queued attempt invalidates the proof.
	const payload = `{"request_id":"first"}`
	s.noteDatagramAttempt(peer, domain.DTypeDMControl, string(domain.DMCommandConversationDelete), payload)
	if err := s.SetDatagramPeers(domain.DTypeDMControl, peer); err != nil {
		t.Fatal(err)
	}
	s.NoteDeleteDatagramRetry(peer, domain.DMCommandConversationDelete, "unrelated")
	if !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("unrelated retry revoked deletion support")
	}
	s.NoteDeleteDatagramRetry(peer, domain.DMCommandConversationDelete, payload)
	if s.preferDatagram(peer, domain.DTypeDMControl) || !s.preferDatagram(peer, domain.DTypeDMRecovery) {
		t.Fatal("deletion timeout should invalidate only deletion support")
	}
	issue(4, true, true)
	s.NoteDeleteDatagramRetry(peer, domain.DMCommandConversationDelete, payload)
	if !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("a second conventional retry revoked fresh confirmation")
	}
	// A transient ACK keeps the retry scheduled, but confirms transport.
	s.noteDatagramAttempt(peer, domain.DTypeDMControl, string(domain.DMCommandConversationDelete), payload)
	s.NoteDeleteDatagramAck(peer, domain.DMCommandConversationDelete, payload)
	s.NoteDeleteDatagramRetry(peer, domain.DMCommandConversationDelete, payload)
	if !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("retry after a matching ACK treated as a delivery timeout")
	}
	seen := protocol.DeliveryReceipt{Sender: s.Address(), Recipient: dst.Address(), NegotiatedSignature: true,
		MessageID: "one", Status: protocol.ReceiptStatusSeen}
	s.noteReceiptRetry(seen)
	if !s.preferDatagram(peer, domain.DTypeDeliveryReceipt) {
		t.Fatal("a conventional receipt retry revoked confirmation")
	}
	s.noteDatagramAttempt(peer, domain.DTypeDeliveryReceipt, seen.Status, string(seen.MessageID))
	s.noteReceiptRetry(seen)
	if s.preferDatagram(peer, domain.DTypeDeliveryReceipt) || !s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("receipt timeout should invalidate only receipt support")
	}
	// Existing sessions have priority over a cached record, even on downgrade.
	installDatagramPeer(t, s, peer, datagramPeerConn{version: datagramTestPeerVersion, connectedAt: time.Now()})
	if s.preferDatagram(peer, domain.DTypeDMControl) {
		t.Fatal("record overrode live session lacking dm_delete_v1")
	}
}

func TestDatagramSelectionNoConversationStore(t *testing.T) {
	cfg, id := readyTestInputs(t)
	cfg.EnableDatagramV1, cfg.NoConversationStore = true, true
	cfg.DisableDirectMessages = false
	s := NewService(cfg, id, nil)
	t.Cleanup(s.WaitBackground)
	_, body := s.SelfIdentityRecord()
	if !body.DM || body.DMRecoveryV1 || slices.Contains(s.localHandshakeCapabilities(), domain.CapDMRecoveryV1) || body.DMDeleteV1 || slices.Contains(s.localHandshakeCapabilities(), domain.CapDMDeleteV1) {
		t.Fatal("a node without a chatlog must not offer deletions or recovery")
	}
}

func TestDatagramSelectionDeleteDeclaration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		svc := newDatagramLayerService(t, enabled)
		_, body := svc.SelfIdentityRecord()
		peer := domain.PeerIdentityFromWire(svc.Address())
		name := domain.CapDMDeleteV1.String()
		if body.DMRecoveryV1 != enabled ||
			slices.Contains(svc.nodeHelloFrame().Capabilities, domain.CapDMRecoveryV1.String()) != enabled ||
			slices.Contains(svc.welcomeFrame("", "").Capabilities, domain.CapDMRecoveryV1.String()) != enabled ||
			slices.Contains(body.DTypes.Types(), domain.DTypeDMRecovery) ||
			body.DMDeleteV1 != enabled ||
			slices.Contains(svc.nodeHelloFrame().Capabilities, name) != enabled ||
			slices.Contains(svc.welcomeFrame("", "").Capabilities, name) != enabled {
			t.Fatalf("control advertisement disagrees with plane enabled=%v", enabled)
		}
		if err := svc.SetDatagramPeers(domain.DTypeDMControl, peer); err == nil {
			t.Fatal("accepted self")
		}
	}
}
