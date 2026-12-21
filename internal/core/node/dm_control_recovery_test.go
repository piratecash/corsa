package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestRecoveryDatagramRefusals(t *testing.T) {
	svc := newDatagramLayerService(t, true)
	peer := controlTestPeer("77")
	for _, dtype := range []domain.DType{domain.DTypeDMRecovery, domain.DTypeDMControl} {
		if err := svc.SetDatagramPeers(dtype, peer); err != nil {
			t.Fatal(err)
		}
	}
	sent := domain.DMControlCommand(domain.DMCommandDecryptFailed)
	other := domain.DMControlCommand(domain.DMCommandLayerRejected)
	svc.dmControl.noteSpokeTo(peer, sent)
	svc.noteCommandRefused(peer, other)
	if svc.dmControl.refuses(peer, other) || !svc.datagramChoices.peers[domain.DTypeDMRecovery][peer].IsZero() {
		t.Fatal("unrelated refusal changed support")
	}
	svc.noteCommandRefused(peer, sent)
	if !svc.dmControl.refuses(peer, sent) || svc.datagramChoices.peers[domain.DTypeDMRecovery][peer].IsZero() || !svc.datagramChoices.peers[domain.DTypeDMControl][peer].IsZero() {
		t.Fatal("matched refusal should invalidate only recovery")
	}
}

type recoveryNotice struct {
	peer domain.PeerIdentity
	cmd  domain.DMCommand
	data string
}
type recoverySink struct {
	recordingControlStore
	got chan recoveryNotice
}

func (s *recoverySink) ApplyRecoveryCommand(_ context.Context, peer domain.PeerIdentity, cmd domain.DMCommand, data []byte) (bool, error) {
	select {
	case s.got <- recoveryNotice{peer, cmd, string(data)}:
	default:
	}
	return true, nil
}

func TestRecoveryDatagramLayerRejected(t *testing.T) {
	cfg, keys := readyTestInputs(t)
	cfg.ListenAddress = freeAddress(t)
	cfg.ListenerSet, cfg.ListenerEnabled, cfg.EnableDatagramV1 = true, true, true
	author, err := NewDHTService(deriveTestAdvertisePort(cfg), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	author.connManager.config.MaxSlotsFn = func() int { return 0 }
	sink := &recoverySink{got: make(chan recoveryNotice, 1)}
	author.RegisterConversationControlStore(sink)
	ctx, cancel := context.WithCancel(t.Context())
	_, stop := startTestService(t, ctx, cancel, author)
	t.Cleanup(stop)
	recipient := startFileDatagramEndpoint(t, author.cfg.ListenAddress)
	addLocalContact(t, recipient, author.identity)
	addLocalContact(t, author, recipient.identity)
	peer := domain.PeerIdentityFromWire(author.Address())
	waitFor(t, 10*time.Second, "dm_control negotiation", func() bool { return datagramReachableNow(t, recipient, peer, domain.DTypeDMControl) })
	if err := recipient.SetDatagramPeers(domain.DTypeDMControl, peer); err != nil {
		t.Fatal(err)
	}
	if recipient.preferDatagram(peer, domain.DTypeDMRecovery) {
		t.Fatal("delete selection enabled recovery")
	}
	if err := recipient.SetDatagramPeers(domain.DTypeDMRecovery, peer); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, "recovery negotiation", func() bool { return recipient.preferDatagram(peer, domain.DTypeDMRecovery) })
	createdAt := time.Now().UTC().Truncate(time.Second)
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	body, fp := refusedEnvelopeForTest(t, recipient, author.identity, id, createdAt)
	arriveRefusedForTest(t, recipient, author.identity, id, createdAt, body)
	select {
	case notice := <-sink.got:
		p, err := domain.UnmarshalLayerRejectedPayload(notice.data)
		if err != nil || notice.peer.String() != recipient.Address() || notice.cmd != domain.DMCommandLayerRejected || string(p.MessageID) != string(id) || p.Fingerprint != fp {
			t.Fatalf("incorrect notice: %+v err=%v", notice, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no layer_rejected: %+v", recipient.datagramSelectionStats())
	}
}
