package desktop

import (
	"testing"

	"github.com/piratecash/corsa/internal/core/service"
)

// newRouterForTest builds a router over client for a test of the window.
func newRouterForTest(t *testing.T, client *service.DesktopClient, opts service.DMRouterOpts) *service.DMRouter {
	t.Helper()
	router, err := service.NewDMRouter(client, opts)
	if err != nil {
		t.Fatalf("NewDMRouter: %v", err)
	}
	return router
}
