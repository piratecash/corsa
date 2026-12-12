package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layer_key_exchange_pipeline_test.go drives answers through the real
// receive path of a node — handleDatagramFrame, the pipeline's reverse
// record and its probe budget — rather than calling the authorizer
// directly. A wrong answer is refused before the claim and spends one probe
// of the record, not the record: while a probe is left, the next valid
// answer on the same label still completes the call. The answer that spends
// the last probe exhausts the label: a valid answer after it is dropped by
// the pipeline and does not complete the call.

// keyMaterialPipelineFixture is a plane-enabled node with the target
// installed as a neighbour that declares key_material.
type keyMaterialPipelineFixture struct {
	svc       *Service
	contact   *identity.Identity
	target    domain.PeerIdentity
	neighbour datagramNeighbour
}

func newKeyMaterialPipelineFixture(t *testing.T) keyMaterialPipelineFixture {
	t.Helper()
	svc := newDatagramLayerService(t, true)
	contact := mustGenerateIdentity(t)
	target := domain.PeerIdentityFromWire(contact.Address)
	declared := datagramPeerDeclarations()
	declared.DeclaredDTypes = domain.ExplicitDTypes([]domain.DType{domain.DTypeKeyMaterial})
	addresses := installDatagramPeer(t, svc, target, datagramPeerConn{
		version: datagramTestPeerVersion, connectedAt: time.Now().Add(-time.Minute), declared: &declared,
	})
	svc.peerMu.RLock()
	session := svc.sessions[addresses[false]]
	svc.peerMu.RUnlock()
	return keyMaterialPipelineFixture{svc: svc, contact: contact, target: target, neighbour: svc.sessionDatagramNeighbour(session)}
}

// nextLabel waits for a label the exchange registered and that is not in seen.
func (f keyMaterialPipelineFixture) nextLabel(t *testing.T, seen map[domain.PeerIdentity]bool) domain.PeerIdentity {
	t.Helper()
	exchange := f.svc.datagramLayer().layerKeys
	var label domain.PeerIdentity
	waitForConditionMsg(t, 10*time.Second, "no new request was registered", func() bool {
		exchange.mu.Lock()
		defer exchange.mu.Unlock()
		for registered := range exchange.pending {
			if !seen[registered] {
				label = registered
				return true
			}
		}
		return false
	})
	seen[label] = true
	return label
}

func (f keyMaterialPipelineFixture) answer(t *testing.T, label domain.PeerIdentity, payload []byte) {
	t.Helper()
	line := mustDatagramLine(t, protocol.DatagramFrame{
		Version: domain.DatagramHeaderVersion, Mode: domain.DatagramModeResponse, Class: domain.DatagramClassControl,
		Src: f.target, Dst: label, TTL: datagram.ResponseTTL(), DType: domain.DTypeKeyMaterial, Payload: payload,
	})
	f.svc.handleDatagramFrame(context.Background(), line, f.neighbour)
}

func (f keyMaterialPipelineFixture) drops(reason string) uint64 {
	return f.svc.datagramMetrics.Snapshot().DropsByReason[reason]
}

type fetchedLayerKey struct {
	key domain.LayerPublicKey
	err error
}

func (f keyMaterialPipelineFixture) request(ctx context.Context, want domain.LayerKeyAnnouncement) <-chan fetchedLayerKey {
	done := make(chan fetchedLayerKey, 1)
	go func() {
		got, err := f.svc.RequestLayerKey(ctx, f.target, want)
		done <- fetchedLayerKey{got, err}
	}()
	return done
}

func requireFetchedKey(t *testing.T, done <-chan fetchedLayerKey, want domain.LayerPublicKey) {
	t.Helper()
	select {
	case result := <-done:
		if result.err != nil || result.key.KID != want.KID {
			t.Fatalf("RequestLayerKey = %v, want the key", result.err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the call was not completed")
	}
}

func TestLayerKeyWrongAnswersSpendProbesNotTheSlot(t *testing.T) {
	t.Parallel()
	f := newKeyMaterialPipelineFixture(t)
	key := layerKeyOf(t, f.contact)
	wrong := keyMaterialResponsePayload(t, layerKeyOf(t, mustGenerateIdentity(t)))
	done := f.request(context.Background(), announcementOf(key))
	label := f.nextLabel(t, map[domain.PeerIdentity]bool{})

	refusedBefore := f.drops("unauthorized")
	for i := 0; i < datagram.DefaultReverseProbeBudget-1; i++ {
		f.answer(t, label, wrong)
	}
	if refused := f.drops("unauthorized") - refusedBefore; refused != datagram.DefaultReverseProbeBudget-1 {
		t.Fatalf("%d wrong answers refused by the authorizer, want %d", refused, datagram.DefaultReverseProbeBudget-1)
	}
	f.answer(t, label, keyMaterialResponsePayload(t, key))
	requireFetchedKey(t, done, key)
	requireNoLayerKeyCalls(t, f.svc.datagramLayer().layerKeys)
}

func TestLayerKeyExhaustedLabelTakesNoAnswer(t *testing.T) {
	t.Parallel()
	f := newKeyMaterialPipelineFixture(t)
	key := layerKeyOf(t, f.contact)
	valid := keyMaterialResponsePayload(t, key)
	wrong := keyMaterialResponsePayload(t, layerKeyOf(t, mustGenerateIdentity(t)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := f.request(ctx, announcementOf(key))
	first := f.nextLabel(t, map[domain.PeerIdentity]bool{})

	for i := 0; i < datagram.DefaultReverseProbeBudget; i++ {
		f.answer(t, first, wrong)
	}
	exhaustedBefore := f.drops("reverse_probe_exhausted")
	f.answer(t, first, valid)
	if f.drops("reverse_probe_exhausted") != exhaustedBefore+1 {
		t.Fatal("the answer after the last probe was not refused as probe-exhausted")
	}
	cancel()
	if result := <-done; result.err == nil || len(result.key.EK) != 0 {
		t.Fatalf("an exhausted label completed the call: %v", result.err)
	}
}
