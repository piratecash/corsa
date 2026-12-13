package node

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// own_dm_replacement_test.go pins the node's half of replacing a pending
// message in place (docs/protocol/layered-encryption.md §20): the sealed
// envelope of a message that waited for a layer key is handed to the store
// in the replacement mode, which never inserts. A replacement whose row the
// user deleted in the meantime is discarded: the node marks nothing, keeps
// nothing, sends nothing, registers no delivery and tells nobody.

type replacementFixture struct {
	svc       *Service
	bus       *ebus.Bus
	recipient *identity.Identity
	store     *MockMessageStore
}

func newReplacementFixture(t *testing.T) *replacementFixture {
	t.Helper()
	bus := ebus.New()
	svc := NewService(config.Node{
		ListenAddress:     "127.0.0.1:64646",
		TrustStorePath:    filepath.Join(t.TempDir(), "trust.json"),
		Type:              config.NodeTypeFull,
		AllowPrivatePeers: true,
	}, mustGenerateIdentity(t), bus)
	t.Cleanup(svc.WaitBackground)
	store := NewMockMessageStore(t)
	svc.RegisterMessageStore(store)
	return &replacementFixture{svc: svc, bus: bus, recipient: mustGenerateIdentity(t), store: store}
}

// ownFrame is a sealed own direct message to the fixture's recipient, the
// frame the service hands over once a pending message is sealed.
func (f *replacementFixture) ownFrame(t *testing.T) (protocol.Frame, domain.MessageRef) {
	t.Helper()
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	// The composition time of a message that waited: an hour ago.
	createdAt := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	body := sealDMBody(t, f.svc.identity, f.recipient.Address, identity.BoxPublicKeyBase64(f.recipient.BoxPublicKey))
	frame := sendMessageFrame("dm", string(id), f.svc.Address(), f.recipient.Address,
		string(protocol.MessageFlagAnyDelete), createdAt.Format(time.RFC3339), 0, body)
	return frame, domain.MessageRef{Topic: "dm", ID: string(id), Sender: f.svc.Address(), Recipient: f.recipient.Address}
}

func (f *replacementFixture) awaiting(ref domain.MessageRef) bool {
	f.svc.deliveryMu.RLock()
	defer f.svc.deliveryMu.RUnlock()
	_, awaiting := f.svc.awaitingDelivered[f.svc.ownMessageIdentity(protocol.MessageID(ref.ID), ref.Recipient)]
	return awaiting || f.svc.sentDMIDs.Has(ref.Key())
}

func (f *replacementFixture) seen(ref domain.MessageRef) bool {
	f.svc.gossipMu.RLock()
	defer f.svc.gossipMu.RUnlock()
	return f.svc.seen.Has(ref.Key())
}

func (f *replacementFixture) pendingFrames() int {
	f.svc.deliveryMu.RLock()
	defer f.svc.deliveryMu.RUnlock()
	total := 0
	for _, frames := range f.svc.pending {
		total += len(frames)
	}
	return total
}

// TestDiscardedReplacementLeavesNoTrace: the row of the pending message is
// gone — deleted between the barrier and the replacement — so the store
// discards the envelope, and the node answers with its own code and does
// nothing else: no seen mark, no backlog, no frame, no delivery, no event.
func TestDiscardedReplacementLeavesNoTrace(t *testing.T) {
	t.Parallel()
	f := newReplacementFixture(t)
	frame, ref := f.ownFrame(t)
	f.store.EXPECT().StoreMessage(mock.Anything, mock.Anything, StoreModeOwnReplacement).RunAndReturn(
		func(_ context.Context, envelope protocol.Envelope, _ StoreMode) StoreResult {
			if string(envelope.ID) != ref.ID || envelope.Via != "" {
				t.Errorf("the store was handed %s via %q", envelope.ID, envelope.Via)
			}
			return StoreDiscarded
		}).Once()
	events := make(chan protocol.LocalChangeEvent, 1)
	f.bus.Subscribe(ebus.TopicMessageNew, func(event protocol.LocalChangeEvent) { events <- event })

	reply := f.svc.SubmitOwnReplacement(t.Context(), frame)
	if reply.Type != "error" || reply.Code != protocol.ErrCodeStoreDiscarded {
		t.Fatalf("reply %s/%s, want error %s", reply.Type, reply.Code, protocol.ErrCodeStoreDiscarded)
	}
	if !errors.Is(protocol.ErrorFromCode(reply.Code), protocol.ErrStoreDiscarded) {
		t.Fatal("the reply code does not decode to ErrStoreDiscarded")
	}
	if f.seen(ref) {
		t.Error("a discarded replacement was marked seen")
	}
	if backlogHas(f.svc, protocol.MessageID(ref.ID)) {
		t.Error("a discarded replacement entered the backlog")
	}
	if f.awaiting(ref) {
		t.Error("a discarded replacement registered a delivery")
	}
	if pending := f.pendingFrames(); pending != 0 {
		t.Errorf("a discarded replacement queued %d frames", pending)
	}
	select {
	case event := <-events:
		t.Fatalf("a discarded replacement was announced: %+v", event)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestReplacementIsDeliveredLikeASend: a replacement the store applied is an
// ordinary own send from then on — the delivery is registered and the
// message is announced as queued, under its original composition time.
func TestReplacementIsDeliveredLikeASend(t *testing.T) {
	t.Parallel()
	f := newReplacementFixture(t)
	frame, ref := f.ownFrame(t)
	f.store.EXPECT().StoreMessage(mock.Anything, mock.Anything, StoreModeOwnReplacement).Return(StoreInserted).Once()
	events := make(chan protocol.LocalChangeEvent, 1)
	f.bus.Subscribe(ebus.TopicMessageNew, func(event protocol.LocalChangeEvent) { events <- event })

	reply := f.svc.SubmitOwnReplacement(t.Context(), frame)
	if reply.Type != "message_stored" || reply.ID != ref.ID {
		t.Fatalf("reply %s/%s, want message_stored", reply.Type, reply.Code)
	}
	if !f.awaiting(ref) {
		t.Fatal("the replacement did not register its delivery")
	}
	select {
	case event := <-events:
		if event.MessageID != ref.ID || event.Status != protocol.MessageStatusQueued || event.CreatedAt != mustParseFrameTime(t, frame.CreatedAt).Format(time.RFC3339Nano) {
			t.Fatalf("announced %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the replacement was never announced")
	}
}

// TestOrdinarySendIsNeverAReplacement: a local send_message stores in the
// own-outgoing mode, and an incoming message in the incoming mode.
func TestOrdinarySendIsNeverAReplacement(t *testing.T) {
	t.Parallel()
	f := newReplacementFixture(t)
	frame, _ := f.ownFrame(t)
	f.store.EXPECT().StoreMessage(mock.Anything, mock.Anything, StoreModeOwnOutgoing).Return(StoreInserted).Once()
	if reply := f.svc.HandleLocalFrame(frame); reply.Type != "message_stored" {
		t.Fatalf("send_message: %s/%s", reply.Type, reply.Code)
	}
}

// TestReplacementModeNeedsLocalOrigin: the replacement mode is chosen only
// for an own message of the replacement origin handed in locally (Via ""):
// the same message arriving from the network is an echo and stores as an
// own outgoing message, which can never overwrite a pending row.
func TestReplacementModeNeedsLocalOrigin(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		msg         incomingMessage
		ownAuthored bool
		want        StoreMode
	}{
		"local replacement":            {msg: incomingMessage{origin: messageOriginLocalReplacement}, ownAuthored: true, want: StoreModeOwnReplacement},
		"replacement from the network": {msg: incomingMessage{origin: messageOriginLocalReplacement, Via: "10.0.0.1:64646"}, ownAuthored: true, want: StoreModeOwnOutgoing},
		"local send":                   {msg: incomingMessage{origin: messageOriginLocalSend}, ownAuthored: true, want: StoreModeOwnOutgoing},
		"own echo":                     {msg: incomingMessage{origin: messageOriginUntrusted, Via: "10.0.0.1:64646"}, ownAuthored: true, want: StoreModeOwnOutgoing},
		"someone else's":               {msg: incomingMessage{origin: messageOriginLocalReplacement}, ownAuthored: false, want: StoreModeIncoming},
	}
	for name, tc := range cases {
		if got := messageStoreModeFor(tc.msg, tc.ownAuthored); got != tc.want {
			t.Errorf("%s: %s, want %s", name, got, tc.want)
		}
	}
}

// TestSubmitOwnReplacementRefusesWhatIsNoOwnPendingMessage: only an own
// direct message of topic dm in the dm-v1 form can replace a pending row;
// anything else is refused before the store is asked.
func TestSubmitOwnReplacementRefusesWhatIsNoOwnPendingMessage(t *testing.T) {
	t.Parallel()
	f := newReplacementFixture(t)
	refused := map[string]func(protocol.Frame) protocol.Frame{
		"another author": func(frame protocol.Frame) protocol.Frame { frame.Address = f.recipient.Address; return frame },
		"control topic": func(frame protocol.Frame) protocol.Frame {
			frame.Topic = protocol.TopicControlDM
			return frame
		},
		"broadcast":  func(frame protocol.Frame) protocol.Frame { frame.Topic = "global"; frame.Recipient = "*"; return frame },
		"to oneself": func(frame protocol.Frame) protocol.Frame { frame.Recipient = f.svc.Address(); return frame },
		"dm-v2 body": func(frame protocol.Frame) protocol.Frame {
			frame.Body = directmsg.V2EnvelopePrefix + frame.Body
			return frame
		},
		"another frame type": func(frame protocol.Frame) protocol.Frame { frame.Type = "import_message"; return frame },
	}
	for name, change := range refused {
		frame, _ := f.ownFrame(t)
		if reply := f.svc.SubmitOwnReplacement(t.Context(), change(frame)); reply.Type != "error" || reply.Code != protocol.ErrCodeInvalidSendMessage {
			t.Errorf("%s: %s/%s, want error %s", name, reply.Type, reply.Code, protocol.ErrCodeInvalidSendMessage)
		}
	}
}

func mustParseFrameTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed.UTC()
}
