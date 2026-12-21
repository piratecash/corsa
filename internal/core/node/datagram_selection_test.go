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
	types := []domain.DType{domain.DTypeDMControl, domain.DTypeFileTransfer, domain.DTypeDeliveryReceipt}
	addLocalContact(t, s, dst.identity)
	issue := func(seq int, supportsDeletion bool) {
		t.Helper()
		record, err := protocol.BuildSignedIdentityRecord(dst.identity, protocol.IdentityRecordSpec{
			Network: network, Seq: domain.IdentityRecordSeq(seq), IssuedAt: uint64(time.Now().Unix()), DM: true,
			DTypes: domain.ExplicitDTypes(types), DMDeleteV1: supportsDeletion,
		})
		if err != nil {
			t.Fatal(err)
		}
		body, err := protocol.VerifyIdentityRecord(record, network, peer)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.importVerifiedIdentityRecord(network, record, body); err != nil {
			t.Fatal(err)
		}
	}
	issue(1, false)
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
	issue(2, true)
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
	if !body.DM || body.DMDeleteV1 || slices.Contains(s.localHandshakeCapabilities(), domain.CapDMDeleteV1) {
		t.Fatal("a node accepting DMs without a chatlog must not offer deletion")
	}
}

func TestDatagramSelectionDeleteDeclaration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		svc := newDatagramLayerService(t, enabled)
		_, body := svc.SelfIdentityRecord()
		peer := domain.PeerIdentityFromWire(svc.Address())
		name := domain.CapDMDeleteV1.String()
		if body.DMDeleteV1 != enabled ||
			slices.Contains(svc.nodeHelloFrame().Capabilities, name) != enabled ||
			slices.Contains(svc.welcomeFrame("", "").Capabilities, name) != enabled {
			t.Fatalf("deletion advertisement disagrees with plane enabled=%v", enabled)
		}
		if err := svc.SetDatagramPeers(domain.DTypeDMControl, peer); err == nil {
			t.Fatal("accepted self")
		}
	}
}
