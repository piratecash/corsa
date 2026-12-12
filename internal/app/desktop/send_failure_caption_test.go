package desktop

import (
	"fmt"
	"testing"

	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/service"
)

// A message held for the recipient's post-quantum key is a waiting state:
// the status says what it waits for, in the user's language, instead of
// the router's raw error line.
func TestMessageHeldForTheLayerKeySaysWhatItWaitsFor(t *testing.T) {
	w := newIdentityLayoutTestWindow(t)
	w.router = newClosedTestRouter(t)
	w.router.SetSendStatus("send failed: raw")

	w.handleMessageSendFailed(ebus.MessageSendFailedResult{Err: fmt.Errorf("seal: %w", service.ErrLayerKeyPending)})

	if got, want := w.router.Snapshot().SendStatus, w.t("status.layer_key_pending"); got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
}
