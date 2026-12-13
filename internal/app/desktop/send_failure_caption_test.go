package desktop

import (
	"fmt"
	"testing"

	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/piratecash/corsa/internal/core/service"
)

// A deferred store is a waiting state: the status says so in the user's
// language instead of the router's raw error line.
func TestDeferredStoreSaysTryAgainShortly(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	w.router = newClosedTestRouter(t)
	w.router.SetSendStatus("send failed: raw")

	w.handleMessageSendFailed(ebus.MessageSendFailedResult{Err: fmt.Errorf("store: %w", protocol.ErrStoreDeferred)})

	if got, want := w.router.Snapshot().SendStatus, w.t("status.send_deferred"); got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
}

// A message held for the recipient's post-quantum key is not a failed send
// any more — it waits in the conversation, file announces included — so
// the error, should it reach the status line at all, has no caption of its
// own: the router's line stays.
func TestLayerKeyPendingHasNoSendFailureCaption(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	w.router = newClosedTestRouter(t)
	w.router.SetSendStatus("send failed: raw")

	w.handleMessageSendFailed(ebus.MessageSendFailedResult{Err: fmt.Errorf("seal: %w", service.ErrLayerKeyPending)})

	if got := w.router.Snapshot().SendStatus; got != "send failed: raw" {
		t.Fatalf("status = %q, want the router's line", got)
	}
}
