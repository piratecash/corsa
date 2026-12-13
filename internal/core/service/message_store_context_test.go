package service

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// outgoingDMForContextTest is a dm-v1 envelope the adapter's author sends to
// a fresh recipient, carrying an explicit legacy receipt policy so the policy
// gate never decides the outcome of these tests.
func outgoingDMForContextTest(t *testing.T, author *identity.Identity) (protocol.Envelope, *identity.Identity) {
	t.Helper()
	recipient, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	body, err := directmsg.EncryptForParticipants(author, domain.DMRecipient{
		Address: domain.PeerIdentityFromWire(recipient.Address), BoxKeyBase64: identity.BoxPublicKeyBase64(recipient.BoxPublicKey),
	}, domain.OutgoingDM{CreatedAt: domain.TimeOf(time.Now().UTC()), Body: "context"})
	if err != nil {
		t.Fatal(err)
	}
	return protocol.Envelope{ID: id, Topic: "dm", Sender: author.Address, Recipient: recipient.Address,
		Flag: protocol.MessageFlagAnyDelete, CreatedAt: time.Now().UTC(), Payload: []byte(body),
		ReceiptSignature: domain.ReceiptSignatureUnsigned}, recipient
}

func endedContexts(t *testing.T) map[string]context.Context {
	t.Helper()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	t.Cleanup(expire)
	return map[string]context.Context{"cancelled": cancelled, "deadline exceeded": expired}
}

// TestStoreMessageUnderEndedContextIsDeferred: a call whose context had ended
// before it began writes nothing and is not a write failure. StoreFailed would
// keep the message only in the node's memory and still acknowledge it to the
// sender, so a node shutting down would lose it on restart; deferred leaves it
// with the sender, who tries again.
func TestStoreMessageUnderEndedContextIsDeferred(t *testing.T) {
	t.Parallel()
	for name, ctx := range endedContexts(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, store, author := policyAdapterForTest(t)
			envelope, _ := outgoingDMForContextTest(t, author)
			if got := adapter.StoreMessage(ctx, envelope, node.StoreModeOwnOutgoing); got != node.StoreDeferred {
				t.Fatalf("StoreMessage = %v, want StoreDeferred", got)
			}
			_, found, err := store.EntryByRef(t.Context(), domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient})
			if err != nil || found {
				t.Fatalf("row found=%v err=%v, want no row", found, err)
			}
		})
	}
}

// TestDeliveryStatusUnderEndedContextIsNotRecorded: a receipt whose caller had
// already stopped is not written and is reported as not recorded, so the node
// does not end the retry for a status that is on no disk.
func TestDeliveryStatusUnderEndedContextIsNotRecorded(t *testing.T) {
	t.Parallel()
	for name, ctx := range endedContexts(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, store, author := policyAdapterForTest(t)
			envelope, recipient := outgoingDMForContextTest(t, author)
			if got := adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != node.StoreInserted {
				t.Fatalf("StoreMessage = %v, want StoreInserted", got)
			}
			receipt := protocol.DeliveryReceipt{MessageID: envelope.ID, Sender: recipient.Address, Recipient: author.Address,
				Status: protocol.ReceiptStatusDelivered, DeliveredAt: time.Now().UTC()}
			if adapter.UpdateDeliveryStatus(ctx, receipt) {
				t.Fatal("UpdateDeliveryStatus reported a receipt recorded under an ended context")
			}
			row, found, err := store.EntryByRef(t.Context(), domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient})
			if err != nil || !found || row.DeliveryStatus != chatlog.StatusSent {
				t.Fatalf("row found=%v status=%q err=%v, want the row still sent", found, row.DeliveryStatus, err)
			}
		})
	}
}

// TestReceiptPolicyUnderEndedContextIsAnError: a caller that had already
// stopped gets an error, not a policy: nothing was read, and the node's receipt
// gates fail closed only on an error.
func TestReceiptPolicyUnderEndedContextIsAnError(t *testing.T) {
	t.Parallel()
	for name, ctx := range endedContexts(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, _, author := policyAdapterForTest(t)
			envelope, _ := outgoingDMForContextTest(t, author)
			if got := adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != node.StoreInserted {
				t.Fatalf("StoreMessage = %v, want StoreInserted", got)
			}
			ref := domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient}
			if policy, err := adapter.ReceiptSignaturePolicy(ctx, ref); err == nil {
				t.Fatalf("ReceiptSignaturePolicy = %v, nil; want an error", policy)
			}
		})
	}
}

// cancelMidCall cancels the returned context at a random moment within the
// first few hundred microseconds — while a store call made with it is, most
// of the time, already inside the database.
func cancelMidCall(t *testing.T) (context.Context, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	timer := time.AfterFunc(time.Duration(rand.IntN(300))*time.Microsecond, cancel)
	return ctx, func() {
		timer.Stop()
		cancel()
	}
}

// TestStoreMessageDeferredOnlyWhenNothingWasWritten: StoreDeferred tells the
// node that the message is on no disk, so the sender keeps it. A cancellation
// that lands while the INSERT is running must not turn a committed row into
// that answer — the node would then refuse a message it holds, and a retry
// would meet a duplicate that is never routed.
func TestStoreMessageDeferredOnlyWhenNothingWasWritten(t *testing.T) {
	t.Parallel()
	adapter, store, author := policyAdapterForTest(t)
	var lies int
	for range 400 {
		envelope, _ := outgoingDMForContextTest(t, author)
		ctx, stop := cancelMidCall(t)
		got := adapter.StoreMessage(ctx, envelope, node.StoreModeOwnOutgoing)
		stop()
		_, found, err := store.EntryByRef(t.Context(), domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient})
		if err != nil {
			t.Fatal(err)
		}
		if (got == node.StoreDeferred) == found {
			lies++
		}
	}
	if lies != 0 {
		t.Fatalf("%d of 400 answers disagree with the disk: deferred means no row, inserted means a row", lies)
	}
}

// TestDeliveryStatusUnrecordedOnlyWhenNothingWasWritten: false tells the node
// the status is on no disk, so it keeps retrying for a receipt the row may
// already show. The answer must match what the UPDATE actually committed.
func TestDeliveryStatusUnrecordedOnlyWhenNothingWasWritten(t *testing.T) {
	t.Parallel()
	adapter, store, author := policyAdapterForTest(t)
	var lies int
	for range 400 {
		envelope, recipient := outgoingDMForContextTest(t, author)
		if got := adapter.StoreMessage(t.Context(), envelope, node.StoreModeOwnOutgoing); got != node.StoreInserted {
			t.Fatalf("StoreMessage = %v, want StoreInserted", got)
		}
		receipt := protocol.DeliveryReceipt{MessageID: envelope.ID, Sender: recipient.Address, Recipient: author.Address,
			Status: protocol.ReceiptStatusDelivered, DeliveredAt: time.Now().UTC()}
		ctx, stop := cancelMidCall(t)
		recorded := adapter.UpdateDeliveryStatus(ctx, receipt)
		stop()
		row, _, err := store.EntryByRef(t.Context(), domain.MessageRef{Topic: "dm", ID: string(envelope.ID), Sender: envelope.Sender, Recipient: envelope.Recipient})
		if err != nil {
			t.Fatal(err)
		}
		if recorded != (row.DeliveryStatus == chatlog.StatusDelivered) {
			lies++
		}
	}
	if lies != 0 {
		t.Fatalf("%d of 400 answers disagree with the disk", lies)
	}
}

// cancelledAfterTheDoor is a context that is cancelled the moment anything
// starts waiting on it. Err() alone — the store's check at the door — sees it
// live; the database, which watches Done() for the whole statement, sees it
// cancelled. It models a cancellation that arrives just after the store
// decided to write and before the statement ran.
type cancelledAfterTheDoor struct {
	context.Context
	cancel context.CancelFunc
}

func newCancelledAfterTheDoor(t *testing.T) *cancelledAfterTheDoor {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &cancelledAfterTheDoor{Context: ctx, cancel: cancel}
}

func (c *cancelledAfterTheDoor) Done() <-chan struct{} {
	c.cancel()
	return c.Context.Done()
}

// TestStoreWorkPastTheDoorIsFinished: once a store call has started, a
// cancellation does not make it report a failure the database never had. A
// request that sent a dm-v2 message and asks whether the row is its own must
// get the row's answer, not "store failed" for a row that is there.
func TestStoreWorkPastTheDoorIsFinished(t *testing.T) {
	t.Parallel()
	adapter, _, author := policyAdapterForTest(t)
	written, _ := outgoingDMForContextTest(t, author)
	if got := adapter.StoreMessage(newCancelledAfterTheDoor(t), written, node.StoreModeOwnOutgoing); got != node.StoreInserted {
		t.Errorf("StoreMessage past the door = %v, want StoreInserted", got)
	}
	stored, _ := outgoingDMForContextTest(t, author)
	if got := adapter.StoreMessage(t.Context(), stored, node.StoreModeOwnOutgoing); got != node.StoreInserted {
		t.Fatalf("StoreMessage = %v, want StoreInserted", got)
	}
	ref := domain.MessageRef{Topic: "dm", ID: string(stored.ID), Sender: stored.Sender, Recipient: stored.Recipient}
	if _, exact, err := adapter.StoredDirectDMV2Outgoing(newCancelledAfterTheDoor(t), ref, string(stored.Payload)); err != nil || !exact {
		t.Errorf("StoredDirectDMV2Outgoing past the door = exact %v, err %v; want the stored row", exact, err)
	}
	if _, err := adapter.ReceiptSignaturePolicy(newCancelledAfterTheDoor(t), ref); err != nil {
		t.Errorf("ReceiptSignaturePolicy past the door: %v", err)
	}
}
