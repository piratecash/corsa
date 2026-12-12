package node

import (
	"bufio"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// delivery_stop_test.go pins StopOutgoingDelivery: the node's half of a
// terminal status (docs/protocol/layered-encryption.md, "Stopping delivery
// at a terminal status"). After it nothing in the node puts the message on
// the wire again; unlike a withdrawal it asks the peer for nothing and
// claims nothing about whether the message went out.

func ownDMRef(svc *Service, recipient *identity.Identity, id protocol.MessageID) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: string(id), Sender: svc.Address(), Recipient: recipient.Address}
}

func TestStopOutgoingDeliveryClearsEveryDeliveryHook(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient := mustGenerateIdentity(t)
	const target = protocol.MessageID("stop-hooks-1")
	storeOwnOutgoingDM(t, svc, recipient, target)

	frame := protocol.Frame{Type: "send_message", ID: string(target), Topic: "dm", Address: svc.Address(), Recipient: recipient.Address}
	message := svc.ownMessageIdentity(target, recipient.Address)
	svc.deliveryMu.Lock()
	svc.pending[domain.PeerAddress("127.0.0.1:64646")] = []pendingFrame{{Frame: frame, QueuedAt: time.Now().UTC()}}
	svc.pendingKeys[pendingFrameKey(domain.PeerAddress("127.0.0.1:64646"), frame)] = struct{}{}
	svc.noteOutboundQueuedLocked(frame, "")
	_, registered := svc.awaitingDelivered[message]
	_, claimedBefore := svc.markedNeverEmitted[message]
	svc.deliveryMu.Unlock()
	if !registered || !backlogHas(svc, target) {
		t.Fatal("precondition: the own DM must be registered and backlogged")
	}

	result, err := svc.StopOutgoingDelivery(context.Background(), ownDMRef(svc, recipient, target), domain.UndeliverableLayerRejected)
	if err != nil {
		t.Fatalf("StopOutgoingDelivery: %v", err)
	}
	if !result.BacklogRemoved || !result.RetryStopped || !result.OutboundCleared || result.PendingFrames != 1 {
		t.Fatalf("result = %+v, want every hook reported removed", result)
	}

	if backlogHas(svc, target) {
		t.Error("the envelope is still in the backlog")
	}
	svc.deliveryMu.RLock()
	_, stillAwaiting := svc.awaitingDelivered[message]
	_, stillOutbound := svc.outbound[message]
	_, claimedAfter := svc.markedNeverEmitted[message]
	pendingLeft := svc.countPendingFramesLocked(message)
	svc.deliveryMu.RUnlock()
	if stillAwaiting || stillOutbound || pendingLeft != 0 {
		t.Fatalf("left behind: retry %v, outbound %v, %d frames", stillAwaiting, stillOutbound, pendingLeft)
	}
	// The row stays — it now reads undeliverable — so whatever it claims
	// about ever having gone out is still its claim: the stop neither makes
	// nor withdraws one.
	if claimedAfter != claimedBefore {
		t.Fatalf("the never-emitted claim changed from %v to %v", claimedBefore, claimedAfter)
	}
}

func TestStopOutgoingDeliveryIsIdempotent(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient := mustGenerateIdentity(t)
	const target = protocol.MessageID("stop-twice-1")
	storeOwnOutgoingDM(t, svc, recipient, target)
	ref := ownDMRef(svc, recipient, target)

	if _, err := svc.StopOutgoingDelivery(context.Background(), ref, domain.UndeliverableNoSignedReceipt); err != nil {
		t.Fatalf("first stop: %v", err)
	}
	again, err := svc.StopOutgoingDelivery(context.Background(), ref, domain.UndeliverableNoSignedReceipt)
	if err != nil {
		t.Fatalf("second stop: %v", err)
	}
	if again.Stopped() {
		t.Fatalf("the second stop found something to stop: %+v", again)
	}
}

func TestStopOutgoingDeliveryRefusesWhatIsNotAnOwnDM(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	recipient := mustGenerateIdentity(t)
	stranger := mustGenerateIdentity(t)
	own := ownDMRef(svc, recipient, "stop-refused-1")

	foreign := own
	foreign.Sender = stranger.Address
	global := own
	global.Topic = "global"
	noID := own
	noID.ID = ""
	noRecipient := own
	noRecipient.Recipient = ""

	cases := map[string]struct {
		ref    domain.MessageRef
		reason domain.UndeliverableReason
	}{
		"another author's message": {foreign, domain.UndeliverableLayerRejected},
		"not a direct message":     {global, domain.UndeliverableLayerRejected},
		"no id":                    {noID, domain.UndeliverableLayerRejected},
		"no recipient":             {noRecipient, domain.UndeliverableLayerRejected},
		"no reason":                {own, domain.UndeliverableReason(0)},
	}
	for name, tc := range cases {
		if _, err := svc.StopOutgoingDelivery(context.Background(), tc.ref, tc.reason); !errors.Is(err, ErrInvalidStopDelivery) {
			t.Fatalf("%s: %v, want ErrInvalidStopDelivery", name, err)
		}
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.StopOutgoingDelivery(cancelled, own, domain.UndeliverableLayerRejected); !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled caller = %v, want context.Canceled", err)
	}
}

// pushedMessageIDs collects the ids of push_message frames a subscriber
// receives until the reader is closed.
type pushedMessageIDs struct {
	mu  sync.Mutex
	ids []string
}

func collectPushedMessageIDs(reader *bufio.Reader) *pushedMessageIDs {
	collected := &pushedMessageIDs{}
	go func() {
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			frame, err := protocol.ParseFrameLine(line[:len(line)-1])
			if err != nil || frame.Type != "push_message" || frame.Item == nil {
				continue
			}
			collected.mu.Lock()
			collected.ids = append(collected.ids, string(frame.Item.ID))
			collected.mu.Unlock()
		}
	}()
	return collected
}

func (p *pushedMessageIDs) has(id protocol.MessageID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pushed := range p.ids {
		if pushed == string(id) {
			return true
		}
	}
	return false
}

// TestNoFrameLeavesAfterTheTerminalStatus is §14 "After a terminal status":
// a stopped message is not sent again by the retry engine, while a message
// that was not stopped goes out on the same tick — the control that shows
// the tick did run and the subscriber did listen.
func TestNoFrameLeavesAfterTheTerminalStatus(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, config.NodeTypeFull)
	stoppedFor := mustGenerateIdentity(t)
	controlFor := mustGenerateIdentity(t)
	const stopped, control = protocol.MessageID("stop-terminal-1"), protocol.MessageID("stop-control-1")
	storeOwnOutgoingDM(t, svc, stoppedFor, stopped)
	storeOwnOutgoingDM(t, svc, controlFor, control)

	if _, err := svc.StopOutgoingDelivery(context.Background(), ownDMRef(svc, stoppedFor, stopped), domain.UndeliverableLayerRejected); err != nil {
		t.Fatalf("StopOutgoingDelivery: %v", err)
	}
	stoppedPushes := collectPushedMessageIDs(attachPushObserver(t, svc, stoppedFor.Address, netcore.ConnID(7501)))
	controlPushes := collectPushedMessageIDs(attachPushObserver(t, svc, controlFor.Address, netcore.ConnID(7502)))

	// Far enough ahead that every entry still registered is due.
	svc.retryDueDeliveries(time.Now().UTC().Add(2 * time.Hour))

	waitForConditionMsg(t, 5*time.Second, "the control message was not re-sent", func() bool { return controlPushes.has(control) })
	// The control frame proves the tick ran; give the stopped one the same
	// chance to appear before concluding it never does.
	time.Sleep(300 * time.Millisecond)
	if stoppedPushes.has(stopped) {
		t.Fatal("a message stopped at its terminal status was sent again")
	}
}
