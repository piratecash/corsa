package node

import (
	"bytes"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestD4KeysRequireOneVerifiedPair(t *testing.T) {
	s := newDatagramLayerService(t, false)
	owner := mustGenerateIdentity(t)
	key := layerKeyOf(t, owner)
	other := layerKeyOf(t, mustGenerateIdentity(t))
	req := layerKeyRequestFor(t, domain.PeerIdentityFromWire(owner.Address), domain.None[domain.LayerKeyAnnouncement]())
	record, _ := issueLayerTestRecord(t, owner, req.Network, 7, announcementOf(key))
	material, err := (protocol.KeyMaterialResponse{Key: key}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	good := d4Keys{Record: record, Material: material}
	reject := func(name string, request domain.LayerKeyRequest, answer d4Keys) {
		t.Helper()
		if got := s.d4AdoptKeys(request, answer); got.Record.Present() || got.Key.Present() {
			t.Fatalf("%s: accepted an invalid answer", name)
		}
		if _, ok := s.VerifiedRecord(req.Network, req.Peer); ok {
			t.Fatalf("%s: published a record before checking the key", name)
		}
	}
	wrong := req
	wrong.Peer = domain.PeerIdentityFromWire(s.Address())
	reject("wrong target", wrong, good)
	wrong = req
	wrong.Pinned = domain.Some(announcementOf(other))
	reject("pin conflict", wrong, good)
	bad := good
	bad.Record.Sig = bytes.Clone(record.Sig)
	bad.Record.Sig[0] ^= 1
	reject("signature", req, bad)
	bad.Record, _ = issueLayerTestRecord(t, owner, "different-network", 7, announcementOf(key))
	reject("network", req, bad)
	bad.Record, _ = issueLayerTestRecord(t, owner, req.Network, 7)
	reject("no announcement", req, bad)
	bad = good
	bad.Material = bytes.Clone(material)
	bad.Material[len(material)-1] ^= 1
	reject("substituted material", req, bad)
	bad.Material = material[:len(material)-1]
	reject("truncated material", req, bad)

	req.Pinned = domain.Some(announcementOf(key))
	result := s.d4AdoptKeys(req, good)
	if got, ok := result.Key.Get(); !ok || !announcementOf(key).Names(got) || !result.LiveAnswer().Valid() {
		t.Fatal("verified pair did not resolve the pinned key")
	}
	stale, _ := issueLayerTestRecord(t, owner, req.Network, 6, announcementOf(key))
	if got := s.d4AdoptKeys(req, d4Keys{Record: stale, Material: material}); got.Key.Present() || got.Record.Present() {
		t.Fatal("stale signed record became a live answer")
	}
}
