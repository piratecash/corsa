package sdk

import (
	"errors"
	"testing"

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
	readerID, err := ParsePeerIdentity(reader.Address())
	if err != nil {
		t.Fatal(err)
	}

	// Without the mark nothing sends classic by itself: the contact cannot
	// be resolved, so the message is held and nothing is stored.
	if _, err := author.SendDirectMessage(ctx, reader.Address(), "held"); !errors.Is(err, ErrLayerKeyPending) {
		t.Fatalf("send to an unresolved contact = %v, want ErrLayerKeyPending", err)
	}
	if history, err := author.client.FetchConversation(ctx, readerID); err != nil || len(history) != 0 {
		t.Fatalf("a held message was stored: %d rows, %v", len(history), err)
	}

	if err := author.MarkContactClassicUntilKeys(ctx, readerID); err != nil {
		t.Fatalf("MarkContactClassicUntilKeys: %v", err)
	}
	sent, err := author.SendDirectMessage(ctx, reader.Address(), "classic until the reader has keys")
	if err != nil || sent == nil {
		t.Fatalf("send to a marked contact: %v", err)
	}
	history, err := author.client.FetchConversation(ctx, readerID)
	if err != nil || len(history) != 1 || history[0].ID != sent.ID || !history[0].Protection.IsClassic() {
		t.Fatalf("history = %+v, %v; want the one message, classic", history, err)
	}

	if err := author.ClearContactClassicUntilKeys(ctx, readerID); err != nil {
		t.Fatalf("ClearContactClassicUntilKeys: %v", err)
	}
	if _, err := author.SendDirectMessage(ctx, reader.Address(), "held again"); !errors.Is(err, ErrLayerKeyPending) {
		t.Fatalf("send after the mark is taken back = %v, want ErrLayerKeyPending", err)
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
