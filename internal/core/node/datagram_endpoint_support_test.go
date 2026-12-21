package node

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/sessionv2/sessionv2test"
)

func TestDatagramSupportFreshness(t *testing.T) {
	s, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	peer := domain.PeerIdentityFromWire(dst.Address())
	network := s.datagramLayer().network
	addLocalContact(t, s, dst.identity)
	record, _ := dst.SelfIdentityRecord()
	body, err := protocol.VerifyIdentityRecord(record, network, peer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.importVerifiedIdentityRecord(network, record, body); err != nil {
		t.Fatal(err)
	}
	const file = domain.DTypeFileTransfer
	selectFile := func(peers ...domain.PeerIdentity) {
		t.Helper()
		if err := s.SetDatagramPeers(file, peers...); err != nil {
			t.Fatal(err)
		}
	}
	selectFile(peer)
	if s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("cache import counted as proof")
	}
	adopt := func(at time.Time) {
		t.Helper()
		if _, err := s.adoptLiveLayerRecord(network, record, body, at); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	adopt(now.Add(-25 * time.Hour))
	if s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("expired answer counted as proof")
	}
	adopt(now)
	if !s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("same signed record was not refreshed by live answer")
	}
	for _, tc := range []struct {
		age   time.Duration
		valid bool
	}{{-time.Second, false}, {24*time.Hour - time.Second, true}, {24 * time.Hour, false}} {
		if got := s.trust.datagramRecordSupport(network, peer, file, time.Time{}, now.Add(tc.age)); (got.state == supportConfirmed) != tc.valid || got.fresh() != tc.valid {
			t.Fatalf("age %s: support=%v fresh=%v", tc.age, got.state, got.fresh())
		}
	}
	restarted, err := loadTrustStore(s.trust.path, trustedContact{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := restarted.recordLocked(trustRecordKey{network: network.String(), address: peer.String()}); !ok {
		t.Fatal("test setup: no record on disk")
	}
	if got := restarted.datagramRecordSupport(network, peer, file, time.Time{}, now); got.state != supportUnconfirmed || got.fresh() {
		t.Fatal("restart revived proof")
	}
	s.InvalidateDatagramSupport(peer, file)
	selectFile()
	selectFile(peer)
	if s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("reset revived refused declaration")
	}
	adopt(time.Now())
	if !s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("failure permanently disabled datagrams")
	}
	s.revokeDisconnectedDatagrams(peer)
	selectFile()
	selectFile(peer)
	if s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("disconnect revived cached proof")
	}
	adopt(time.Now())

	replacement, err := protocol.BuildSignedIdentityRecord(dst.identity, protocol.IdentityRecordSpec{
		Network: network, Seq: body.Seq + 1, DM: true, IssuedAt: uint64(time.Now().Unix()), DTypes: domain.ExplicitDTypes([]domain.DType{file}),
	})
	if err != nil {
		t.Fatal(err)
	}
	next, err := protocol.VerifyIdentityRecord(replacement, network, peer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.importVerifiedIdentityRecord(network, replacement, next); err != nil {
		t.Fatal(err)
	}
	if _, err := s.adoptLiveLayerRecord(network, record, body, time.Now()); err == nil {
		t.Fatal("older answer accepted")
	}
	if s.ExplainFileTransport(peer).PreferDatagram {
		t.Fatal("new sequence inherited old proof")
	}
}

// A recipient can roll back to a build without DM datagrams while the
// sender still has a fresh, owner-confirmed record from the newer build.
func TestDMDatagramRecipientRollback(t *testing.T) {
	s, dst := newDatagramLayerService(t, true), newDatagramLayerService(t, true)
	peer := sessionv2test.ProvenPeer(t, dst.identity)
	const dm = domain.DTypeDM
	addLocalContact(t, s, dst.identity)
	if err := s.SetDatagramPeers(dm, peer.Identity); err != nil {
		t.Fatal(err)
	}
	record, _ := dst.SelfIdentityRecord()
	body, err := protocol.VerifyIdentityRecord(record, s.LayerNetwork(), peer.Identity)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.adoptLiveLayerRecord(s.LayerNetwork(), record, body, time.Now()); err != nil {
		t.Fatal(err)
	}
	if !s.preferDatagram(peer.Identity, dm) {
		t.Fatal("expected a live DM declaration before rollback")
	}

	decl := datagramPeerDeclarations()
	decl.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeDMControl})
	addr := installDatagramPeer(t, s, peer.Identity, datagramPeerConn{
		version: datagramTestPeerVersion, connectedAt: time.Now(), declared: &decl,
	})[false]
	s.peerMu.Lock()
	s.sessions[addr].proven = &peer
	s.peerMu.Unlock()
	if got := readDatagramSupport(t, s, peer.Identity)[dm]; got.FallbackReason != "session_unsupported" || s.preferDatagram(peer.Identity, dm) {
		t.Fatalf("cached DM capability overrode the current session: %+v", got)
	}
	s.peerMu.Lock()
	delete(s.sessions, addr)
	s.peerMu.Unlock()
	if got := readDatagramSupport(t, s, peer.Identity)[dm]; got.FallbackReason != "invalidated" {
		t.Fatalf("old DM declaration revived on the indirect route: %+v", got)
	}
}

func TestDatagramSupportParallelSessions(t *testing.T) {
	s := newDatagramLayerService(t, true)
	peer, _ := sessionv2test.NewProvenPeer(t)
	decl := datagramPeerDeclarations()
	decl.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeDMControl})
	conn := datagramPeerConn{version: datagramTestPeerVersion, connectedAt: time.Now(), declared: &decl}
	installDatagramPeer(t, s, peer.Identity, conn, conn)
	s.peerMu.Lock()
	var incompatible *peerSession
	for _, sess := range s.sessions {
		sess.proven = &peer
		sess.capabilities = append(sess.capabilities, domain.CapDMDeleteV1)
		if incompatible == nil {
			incompatible = sess
		} else {
			sess.capabilities = append(sess.capabilities, domain.CapDMRecoveryV1)
		}
	}
	s.peerMu.Unlock()
	for _, family := range []domain.DType{domain.DTypeDMControl, domain.DTypeDMRecovery} {
		if err := s.SetDatagramPeers(family, peer.Identity); err != nil {
			t.Fatal(err)
		}
	}
	if !s.preferDatagram(peer.Identity, domain.DTypeDMControl) || s.preferDatagram(peer.Identity, domain.DTypeDMRecovery) {
		t.Fatal("only deletion is supported on both paths")
	}
	s.peerMu.Lock()
	delete(s.sessions, incompatible.address)
	s.peerMu.Unlock()
	if err := s.SetDatagramPeers(domain.DTypeDMRecovery); err != nil {
		t.Fatal(err)
	}
	if err := s.SetDatagramPeers(domain.DTypeDMRecovery, peer.Identity); err != nil {
		t.Fatal(err)
	}
	if s.preferDatagram(peer.Identity, domain.DTypeDMRecovery) {
		t.Fatal("off and on silently overrode the refusal on the old session")
	}
	s.peerMu.Lock()
	for addr := range s.sessions {
		s.health[addr].LastConnectedAt = time.Now()
	}
	s.peerMu.Unlock()
	if !s.preferDatagram(peer.Identity, domain.DTypeDMRecovery) {
		t.Fatal("fresh session with recovery ignored")
	}
}

func TestSeenRefreshAfterDirectFallback(t *testing.T) {
	author, _ := startReceiptDatagramEndpoint(t, "")
	reader, _ := startDatagramEndpointOfType(t, author.cfg.ListenAddress, domain.NodeTypeClient)
	addLocalContact(t, reader, author.identity)
	peer := domain.PeerIdentityFromWire(author.Address())
	const family = domain.DTypeDeliveryReceipt
	if err := reader.SetDatagramPeers(family, peer); err != nil {
		t.Fatal(err)
	}
	confirmed := func() bool {
		return reader.confirmDatagramChoice(reader.datagramLayer(), peer, family, false)
	}
	waitFor(t, 12*time.Second, "live receipt session", confirmed)
	reader.InvalidateDatagramSupport(peer, family)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	seen := protocol.DeliveryReceipt{
		MessageID: id, Sender: reader.Address(), Recipient: author.Address(), Status: protocol.ReceiptStatusSeen,
		DeliveredAt: time.Now().UTC().Truncate(time.Second), NegotiatedSignature: true,
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(id), Sender: author.Address(), Recipient: reader.Address()}
	seen.Signature, err = protocol.SignDeliveryReceipt(reader.LayerNetwork(), ref, seen, reader.identity)
	if err != nil {
		t.Fatal(err)
	}
	if reader.sendReceiptDatagram(t.Context(), seen) {
		t.Fatal("invalidated proof allowed seen")
	}
	c := &reader.datagramChoices
	c.mu.Lock()
	started := !c.nextRefresh.IsZero()
	c.mu.Unlock()
	if started {
		t.Fatal("support refresh raced the signed seen")
	}
	reader.sendNegotiatedSignedReceipt(seen)
	waitFor(t, 12*time.Second, "fresh proof after direct seen", confirmed)
}

func TestDatagramSupportRefreshThroughDHT(t *testing.T) {
	relay := startFileDatagramEndpoint(t, "")
	reader := startFileDatagramEndpoint(t, relay.cfg.ListenAddress)
	owner := startFileDatagramEndpoint(t, relay.cfg.ListenAddress)
	peer := domain.PeerIdentityFromWire(owner.Address())
	addLocalContact(t, reader, owner.identity)
	waitFor(t, 12*time.Second, "file route via relay", func() bool { return datagramReachableNow(t, reader, peer, domain.DTypeFileTransfer) })
	refreshAt := func() time.Time {
		c := &reader.datagramChoices
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.nextRefresh
	}
	const file = domain.DTypeFileTransfer
	if reader.preferDatagram(peer, file) || !refreshAt().IsZero() {
		t.Fatal("unselected peer triggered discovery")
	}
	if err := reader.SetDatagramPeers(file, peer); err != nil {
		t.Fatal(err)
	}
	if readDatagramSupport(t, reader, peer)[file].PreferDatagram || reader.ExplainFileTransport(peer).PreferDatagram || !refreshAt().IsZero() {
		t.Fatal("diagnostics activated discovery")
	}
	if reader.preferDatagram(peer, file) || refreshAt().IsZero() {
		t.Fatal("first attempt should fall back while refreshing proof")
	}
	deadline := refreshAt()
	waitFor(t, 12*time.Second, "target-authenticated support via D4", func() bool { return reader.ExplainFileTransport(peer).PreferDatagram })
	reader.InvalidateDatagramSupport(peer, file)
	if reader.preferDatagram(peer, file) || !refreshAt().Equal(deadline) {
		t.Fatal("failure bypassed refresh cooldown")
	}
}
