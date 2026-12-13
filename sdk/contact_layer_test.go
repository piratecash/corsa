package sdk

import (
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_layer_test.go runs the public mark "classic until it has keys"
// over two runtimes without the datagram plane — the SDK default, where no
// contact's layer can be resolved.

func TestRuntimeMarkSendsClassicToAContactThatCannotBeResolved(t *testing.T) {
	t.Setenv("CORSA_CONNECT_ONLY", "")
	ctx := t.Context()
	readerCfg := ownDMRuntimeConfig(t, []string{})
	authorCfg := ownDMRuntimeConfig(t, []string{readerCfg.Node.ListenAddress})
	readerCfg.Node.EnableDatagramV1 = false
	authorCfg.Node.EnableDatagramV1 = false
	reader, author := newReceiptSigningRuntime(t, readerCfg), newReceiptSigningRuntime(t, authorCfg)
	ownDMRuntimeContact(t, author, reader)
	// Started: a held message is sent by the runtime's queue, which runs
	// only in a started runtime.
	if err := author.Start(ctx); err != nil {
		t.Fatal(err)
	}
	readerID, err := ParsePeerIdentity(reader.Address())
	if err != nil {
		t.Fatal(err)
	}

	// Without the mark nothing sends classic by itself: the contact cannot
	// be resolved, so the message is stored to wait for the key, and the
	// send answers at once that it waits.
	held, err := author.SendDirectMessage(ctx, reader.Address(), "held")
	if err != nil || held.Protection == nil || *held.Protection != SendProtectionAwaitingKey {
		t.Fatalf("send to an unresolved contact = %+v, %v; want it held", held, err)
	}
	if history, err := author.client.FetchConversation(ctx, readerID); err != nil || len(history) != 1 || history[0].ReceiptStatus != string(domain.DeliveryStatusAwaitingKey) {
		t.Fatalf("history = %+v, %v; want the one message, awaiting the key", history, err)
	}

	// The mark lets the held message go — classic, in its place — and the
	// next one is sent classic at once.
	if err := author.MarkContactClassicUntilKeys(ctx, readerID); err != nil {
		t.Fatalf("MarkContactClassicUntilKeys: %v", err)
	}
	waitForSDK(t, "the held message went out classic", func() bool {
		history, err := author.client.FetchConversation(ctx, readerID)
		return err == nil && len(history) == 1 && history[0].ID == held.ID && history[0].Protection.IsClassic() &&
			history[0].ReceiptStatus != string(domain.DeliveryStatusAwaitingKey)
	})
	sent, err := author.SendDirectMessage(ctx, reader.Address(), "classic until the reader has keys")
	if err != nil || sent == nil || sent.Protection == nil || *sent.Protection != SendProtectionQueued {
		t.Fatalf("send to a marked contact = %+v, %v; want it queued", sent, err)
	}
	history, err := author.client.FetchConversation(ctx, readerID)
	if err != nil || len(history) != 2 || history[1].ID != sent.ID || !history[1].Protection.IsClassic() {
		t.Fatalf("history = %+v, %v; want both messages, classic", history, err)
	}

	if err := author.ClearContactClassicUntilKeys(ctx, readerID); err != nil {
		t.Fatalf("ClearContactClassicUntilKeys: %v", err)
	}
	again, err := author.SendDirectMessage(ctx, reader.Address(), "held again")
	if err != nil || again.Protection == nil || *again.Protection != SendProtectionAwaitingKey {
		t.Fatalf("send after the mark is taken back = %+v, %v; want it held", again, err)
	}
}

// waitForSDK polls done until it holds or a few seconds pass.
func waitForSDK(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRuntimeMarkRefusesOneself(t *testing.T) {
	t.Parallel()
	runtime := newReceiptSigningRuntime(t, testRuntimeConfig(t))
	self, err := ParsePeerIdentity(runtime.Address())
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.MarkContactClassicUntilKeys(t.Context(), self); !errors.Is(err, domain.ErrInvalidContactLayerRequirement) {
		t.Fatalf("mark of oneself = %v, want ErrInvalidContactLayerRequirement", err)
	}
}

func TestRuntimeMarkAfterCloseIsRefused(t *testing.T) {
	t.Parallel()
	runtime, err := New(testRuntimeConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	peer, err := ParsePeerIdentity("1122334455667788112233445566778811223344")
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runtime.MarkContactClassicUntilKeys(t.Context(), peer); !errors.Is(err, errClosed) {
		t.Fatalf("mark after close = %v, want errClosed", err)
	}
}
