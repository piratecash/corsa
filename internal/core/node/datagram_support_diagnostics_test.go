package node

import (
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2/sessionv2test"
)

func readDatagramSupport(t *testing.T, s *Service, peer domain.PeerIdentity) map[domain.DType]datagramFamilySupport {
	t.Helper()
	raw, err := s.ExplainDatagramSupport(peer)
	if err != nil {
		t.Fatal(err)
	}
	var report datagramSupportReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if !report.Enabled || len(report.Families) != len(datagramFamilies) {
		t.Fatal(string(raw))
	}
	for _, family := range datagramFamilies {
		got, ok := report.Families[family]
		if !ok || got.PreferDatagram != s.confirmDatagramChoice(s.datagramLayer(), peer, family, false) {
			t.Fatalf("diagnostic disagrees with selection for %s: %s", family, raw)
		}
	}
	return report.Families
}

func TestExplainDatagramSupportRecord(t *testing.T) {
	s, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	peer := domain.PeerIdentityFromWire(dst.Address())
	addLocalContact(t, s, dst.identity)
	for _, family := range []domain.DType{domain.DTypeDM, domain.DTypeDMRecovery} {
		if err := s.SetDatagramPeers(family, peer); err != nil {
			t.Fatal(err)
		}
	}
	before := s.datagramSelectionStats()
	dm := func() datagramFamilySupport { return readDatagramSupport(t, s, peer)[domain.DTypeDM] }
	if got := dm(); !got.Selected || got.Source != "none" || got.Fresh || got.Confirmed || got.AgeSeconds != nil || got.FallbackReason != "unconfirmed" {
		t.Fatal(got)
	}
	network := s.LayerNetwork()
	record, err := protocol.BuildSignedIdentityRecord(dst.identity, protocol.IdentityRecordSpec{
		Network: network, Seq: 1, IssuedAt: uint64(time.Now().Unix()), DM: true, DMDeleteV1: true,
		DTypes: domain.ExplicitDTypes([]domain.DType{domain.DTypeDM, domain.DTypeDMControl}),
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
	if got := dm(); got.Source != "identity_record" || got.AgeSeconds != nil || got.Fresh || got.FallbackReason != "unconfirmed" {
		t.Fatal("cache import counted as proof", got)
	}
	s.trust.noteDatagramProof(network, peer, record, time.Now().Add(-datagramSupportLifetime))
	if got := dm(); got.Fresh || got.AgeSeconds == nil || *got.AgeSeconds < 86400 || got.FallbackReason != "expired" {
		t.Fatal("expected expired proof", got)
	}
	s.trust.noteDatagramProof(network, peer, record, time.Now().Add(-time.Minute))
	families := readDatagramSupport(t, s, peer)
	if got := families[domain.DTypeDM]; !got.Fresh || !got.Confirmed || !got.PreferDatagram || got.FallbackReason != "" || got.AgeSeconds == nil || *got.AgeSeconds < 60 {
		t.Fatal(got)
	}
	if got := families[domain.DTypeDMControl]; got.Selected || !got.Confirmed || got.FallbackReason != "not_selected" {
		t.Fatal(got)
	}
	if got := families[domain.DTypeDMRecovery]; !got.Fresh || got.Confirmed || got.FallbackReason != "record_unsupported" {
		t.Fatal(got)
	}
	s.InvalidateDatagramSupport(peer, domain.DTypeDM)
	if got := dm(); got.Fresh || got.Confirmed || got.FallbackReason != "invalidated" {
		t.Fatal(got)
	}
	if !maps.Equal(before, s.datagramSelectionStats()) {
		t.Fatal("diagnostics modified transport counters")
	}
}

func TestExplainDatagramSupportDirect(t *testing.T) {
	s := newDatagramLayerService(t, true)
	peer, _ := sessionv2test.NewProvenPeer(t)
	decl := datagramPeerDeclarations()
	decl.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeDM})
	installDatagramPeer(t, s, peer.Identity, datagramPeerConn{
		version: datagramTestPeerVersion, connectedAt: time.Now().Add(-time.Hour), declared: &decl,
	})
	if err := s.SetDatagramPeers(domain.DTypeDM, peer.Identity); err != nil {
		t.Fatal(err)
	}
	dm := func() datagramFamilySupport { return readDatagramSupport(t, s, peer.Identity)[domain.DTypeDM] }
	if got := dm(); got.Source != "direct_session" || got.Confirmed || got.FallbackReason != "session_unsupported" {
		t.Fatal(got)
	}
	// A passive refusal must not fence this session or require a reconnect.
	s.peerMu.Lock()
	for _, sess := range s.sessions {
		sess.proven = &peer
	}
	s.peerMu.Unlock()
	if got := dm(); !got.PreferDatagram || !got.Fresh || got.AgeSeconds == nil || *got.AgeSeconds < 3600 {
		t.Fatal(got)
	}
	s.InvalidateDatagramSupport(peer.Identity, domain.DTypeDM)
	if err := s.SetDatagramPeers(domain.DTypeDM); err != nil {
		t.Fatal(err)
	}
	if got := dm(); got.Confirmed || got.Fresh || got.FallbackReason != "not_selected" {
		t.Fatal("deselection revived direct proof", got)
	}
	if err := s.SetDatagramPeers(domain.DTypeDM, peer.Identity); err != nil {
		t.Fatal(err)
	}
	if got := dm(); got.Fresh || got.FallbackReason != "invalidated" {
		t.Fatal(got)
	}
}
