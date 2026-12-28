package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/rpc"
)

func TestGlobalPublicationRPCUsesRuntimeAndSQLiteWithoutRecursion(t *testing.T) {
	runtime, err := New(testRuntimeConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, rpcCall := range []bool{false, true} {
		var id string
		if rpcCall {
			raw, err := runtime.ExecuteContext(t.Context(), "publishGlobal", map[string]interface{}{"body": "rpc global"})
			if err != nil {
				t.Fatal(err)
			}
			var result domain.GlobalPublication
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatal(err)
			}
			id = string(result.Message.ID)
			if result.Outcome != domain.GlobalStoredLocally {
				t.Fatal("RPC overstated local result")
			}
		} else {
			result, err := runtime.PublishGlobalMessage(t.Context(), "own global")
			if err != nil {
				t.Fatal(err)
			}
			id = result.ID
			if result.ClaimedSender != runtime.Address() || result.Outcome != "stored_locally" {
				t.Fatal("publisher accepted foreign identity")
			}
		}
		row, found, err := runtime.client.ChatlogGateway().Store().EntryByID(t.Context(), domain.MessageID(id))
		if err != nil || !found || row.Sender != runtime.Address() || row.Recipient != "*" || row.Flag != "immutable" {
			t.Fatal("publisher did not commit real SQLite row", err)
		}
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := runtime.PublishGlobalMessage(cancelled, "cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.PublishGlobalMessage(t.Context(), "closed"); !errors.Is(err, errClosed) {
		t.Fatal("closed runtime accepted global", err)
	}
	if _, err := runtime.Execute("publishGlobal", map[string]interface{}{"body": "closed"}); !errors.Is(err, errClosed) {
		t.Fatal("closed RPC runtime accepted global", err)
	}
}

func TestGlobalPublicationRealSQLiteFailure(t *testing.T) {
	runtime, err := New(testRuntimeConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := runtime.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := runtime.database.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := runtime.PublishGlobalMessage(t.Context(), "must not emit"); err == nil {
		t.Fatal("closed SQLite acknowledged own publication")
	}
}

type blockingGlobalStore struct{ entered, release chan struct{} }

func (s *blockingGlobalStore) StoreMessage(context.Context, protocol.Envelope, node.StoreMode) node.StoreResult {
	close(s.entered)
	<-s.release
	return node.StoreInserted
}
func (*blockingGlobalStore) UpdateDeliveryStatus(context.Context, protocol.DeliveryReceipt) bool {
	return true
}

// RecordUnsignedDelivered answers as a store without the message would.
func (*blockingGlobalStore) RecordUnsignedDelivered(context.Context, domain.MessageRef, time.Time) (node.UnsignedDeliveredVerdict, error) {
	return node.UnsignedDeliveredNotApplicable, nil
}

// ReceiptSignaturePolicy answers as a store without the message would.
func (*blockingGlobalStore) ReceiptSignaturePolicy(context.Context, domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	return domain.ReceiptSignatureUnsigned, nil
}
func TestGlobalRPCOperationLeaseDrainsBeforeClose(t *testing.T) {
	runtime, err := New(testRuntimeConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	store := &blockingGlobalStore{entered: make(chan struct{}), release: make(chan struct{})}
	runtime.nodeService.RegisterMessageStore(store)
	publishDone := make(chan error, 1)
	go func() {
		_, err := runtime.ExecuteContext(t.Context(), "publishGlobal", map[string]interface{}{"body": "leased"})
		publishDone <- err
	}()
	select {
	case <-store.entered:
	case <-time.After(time.Second):
		t.Fatal("RPC did not enter direct typed publisher")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- runtime.Close() }()
	select {
	case <-closeDone:
		close(store.release)
		t.Fatal("Close bypassed admitted publisher")
	case <-time.After(20 * time.Millisecond):
	}
	close(store.release)
	if err := <-publishDone; err != nil {
		t.Fatal("committed publication result lost during cancellation", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
}

// Pause between the command handler's validation and the SDK provider.
type pausedGlobalPublisher struct {
	next    globalRPCPublisher
	entered chan struct{}
	resume  chan struct{}
	result  chan error
}

func (p *pausedGlobalPublisher) PublishGlobalMessage(ctx context.Context, command domain.OutgoingGlobalMessage) (domain.GlobalPublication, error) {
	close(p.entered)
	<-ctx.Done()
	<-p.resume
	publication, err := p.next.PublishGlobalMessage(ctx, command)
	p.result <- err
	return publication, err
}

func TestGlobalCommandCloseBeforeProvider(t *testing.T) {
	for _, path := range []string{"named", "console"} {
		t.Run(path, func(t *testing.T) {
			r, err := New(testRuntimeConfig(t))
			if err != nil {
				t.Fatal(err)
			}
			p := &pausedGlobalPublisher{
				next: globalRPCPublisher{runtime: r}, entered: make(chan struct{}),
				resume: make(chan struct{}), result: make(chan error, 1),
			}
			rpc.RegisterGlobalPublisherCommand(r.cmdTable, p)
			commandDone := make(chan error, 1)
			go func() {
				var err error
				if path == "named" {
					_, err = r.Execute("publishGlobal", map[string]any{"body": "before close"})
				} else {
					_, err = r.ExecuteCommand("publishGlobal body=closing")
				}
				commandDone <- err
			}()
			select {
			case <-p.entered:
			case err := <-commandDone:
				t.Fatalf("command missed provider: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("command did not start")
			}
			closed := make(chan error, 1)
			go func() { closed <- r.Close() }()
			select {
			case <-r.commands.Done():
			case <-time.After(2 * time.Second):
				close(p.resume)
				t.Fatal("Close did not cancel commands")
			}
			// A request without an SDK command context must still acquire
			// its own lease. It must see the closed gate during the drain.
			external := make(chan error, 1)
			go func() {
				_, err := p.next.PublishGlobalMessage(context.Background(), domain.OutgoingGlobalMessage{Body: "too late"})
				external <- err
			}()
			select {
			case err := <-external:
				close(p.resume)
				if !errors.Is(err, errClosed) {
					t.Fatalf("external RPC bypassed admission: %v", err)
				}
			case <-time.After(2 * time.Second):
				close(p.resume)
				t.Fatal("new admission blocked behind its own drain")
			}
			select {
			case err := <-p.result:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("provider tried to acquire another lease: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("admitted publisher blocked during shutdown")
			}
			if err := <-commandDone; err == nil {
				t.Fatal("cancelled publication succeeded")
			}
			if err := <-closed; err != nil {
				t.Fatal(err)
			}
		})
	}
}
