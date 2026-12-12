package service

import (
	"errors"
	"testing"
)

// dm_router_construction_test.go covers what NewDMRouter refuses to build:
// a router without its client.

func TestNewDMRouterRefusesAMissingClient(t *testing.T) {
	t.Parallel()
	var missing *DesktopClient
	router, err := NewDMRouter(missing, DMRouterOpts{})
	if !errors.Is(err, ErrDMRouterDependencyMissing) {
		t.Fatalf("err = %v, want ErrDMRouterDependencyMissing", err)
	}
	if router != nil {
		t.Fatal("a router was returned with the error")
	}
}

// newRouterForTest builds a router over client for a test of something
// other than its construction.
func newRouterForTest(t *testing.T, client *DesktopClient, opts DMRouterOpts) *DMRouter {
	t.Helper()
	router, err := NewDMRouter(client, opts)
	if err != nil {
		t.Fatalf("NewDMRouter: %v", err)
	}
	return router
}
