package service

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// layer_knowledge_support_test.go stores what a resolution of a contact
// leaves in a client's layer requirements, for the tests whose subject is
// not the resolution itself.

func clientLayerKey(t *testing.T, c *DesktopClient, peer domain.PeerIdentity) domain.ContactLayerRequirementKey {
	t.Helper()
	key, err := domain.NewContactLayerRequirementKey(c.localNode.LayerNetwork(), domain.PeerIdentityFromWire(c.id.Address), peer, domain.LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func clientLayerRecorder(c *DesktopClient) *contactLayerRequirementRecorder {
	return newContactLayerRequirementRecorder(contactLayerRequirementRecorderOpts{
		Store: c.layerRequirements,
		Clock: func() time.Time { return time.Now().UTC() },
		Log:   zerolog.Nop(),
	})
}

// knowContactLayer stores a contact of this build: its record requires the
// layer and its published key is cached under the pin.
func knowContactLayer(t *testing.T, c *DesktopClient, peer *identity.Identity) {
	t.Helper()
	network := c.localNode.LayerNetwork()
	layerKey, err := peer.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.PublishedGeneration(network))
	if err != nil {
		t.Fatal(err)
	}
	address := domain.PeerIdentityFromWire(peer.Address)
	key := clientLayerKey(t, c, address)
	recorder := clientLayerRecorder(c)
	record := domain.VerifiedRecordView{
		Peer:      address,
		Seq:       1,
		LayerKeys: domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{{Kind: layerKey.Kind, Gen: layerKey.Gen, KID: layerKey.KID}}, nil),
		StoredAt:  time.Now().UTC(),
	}
	if _, err := recorder.ApplyVerifiedRecord(context.Background(), key, record); err != nil {
		t.Fatal(err)
	}
	if _, err := recorder.CacheLayerKey(context.Background(), key, layerKey); err != nil {
		t.Fatal(err)
	}
}

// knowContactIsClassic stores a contact of a build without the layer: its
// own node answered live, just now, with a record listing no layer key.
func knowContactIsClassic(t *testing.T, c *DesktopClient, peer domain.PeerIdentity) {
	t.Helper()
	now := time.Now().UTC()
	record := domain.VerifiedRecordView{
		Peer:       peer,
		Seq:        1,
		LayerKeys:  domain.AbsentRecordLayerKeys(),
		StoredAt:   now,
		LiveAnswer: domain.TimeOf(now),
	}
	if _, err := clientLayerRecorder(c).ApplyVerifiedRecord(context.Background(), clientLayerKey(t, c, peer), record); err != nil {
		t.Fatal(err)
	}
}
