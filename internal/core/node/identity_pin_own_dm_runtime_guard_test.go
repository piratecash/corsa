package node

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

// Exact existing cross-package caller/type closure plus six reviewed original
// composition bodies. Formatting requires a finite rebind, not normalization.
func ownDMRuntimeSourceErrors(sources map[string][]byte) []string {
	failures := ownDMGuardErrors(sources, ownDMClosedReferences)
	pins := map[string]string{
		"node/runtime_unstarted_cleanup.go":        "94a78eef7dff84b575e0aff3e3790cd773847d7804ef217676d47bab50e38d6b",
		"node/identity_record_admission_own_dm.go": "8037b80af62d390fef07e9601362c653c7c4bf1e3eed8bffaf801e10fd19805b",
		"node/identity_pin_own_dm_runtime.go":      "39b178ddcdeb0ee8979a264484dd2f5eea37e3f9a869e9568a768a965a194abb",
		"node/find_node_ready_construction.go":     "9f7896557fae01bc33e7c211e9c1811f0e4b9cbb9f7bf5240de9be9c7510338e",
		"node/service.go":                          "e4dea74bf80d2b2c86a38b90c51f77cea3a1eaaf3a0359b09bc2abbc1f3a9cd5",
		"service/desktop.go":                       "d28178aef5f910488555ba1ae748bfe49b0d594a2919f56c9b628e3ba4430689",
		"sdk/runtime.go":                           "df0829fb9248f843952cda8ce21b9ae42d330d5a8cee4b01da5c5c6123aea5a5",
	}
	for p, want := range pins {
		if fmt.Sprintf("%x", sha256.Sum256(sources[p])) != want {
			failures = append(failures, "own-DM Runtime original composition changed: "+p)
		}
	}
	return failures
}
func TestOwnDMRuntimeClosedOriginalComposition(t *testing.T) {
	if failures := ownDMRuntimeSourceErrors(ownDMProductionSources(t)); len(failures) > 0 {
		t.Fatal(strings.Join(failures, "\n"))
	}
}
func TestOwnDMRuntimeRejectsDefaultActivationAndAlternateMint(t *testing.T) {
	baseline := ownDMProductionSources(t)
	if failures := ownDMRuntimeSourceErrors(baseline); len(failures) != 0 {
		t.Fatal("Runtime composition controls require a clean baseline", failures)
	}
	for _, tc := range []struct{ file, old, new string }{
		{"sdk/runtime.go", "if !nodeStarted && r.cancelConstruction != nil", "if r.cancelConstruction != nil"},
		{"sdk/runtime.go", "return newWithContext(ctx, cfg, nil)", "return newWithContext(ctx, cfg, &profile)"},
		{"node/identity_pin_own_dm_runtime.go", "return s, own.port, newUnstartedRuntimeCleanup(s, ready.originalCancel), nil", "return s, own.port, newUnstartedRuntimeCleanup(s, foreignCancel), nil"},
		{"node/find_node_ready_construction.go", "*r.ownDMRuntime != r.originalOwnDMRuntime", "false"},
		{"service/desktop.go", "c.prober = NewNodeProber(c.rpc, c.dm, c.info)", "c.prober = NewNodeProber(c.rpc, NewDMCrypto(c.rpc,c.chatlog,c.id), c.info)"},
		// The pre-M1 constructor must not regain acceptance after the pin rebind.
		{"sdk/runtime.go", "\t\tif !internalCfg.RPC.AuthEnabled() {\n\t\t\tabandon()\n\t\t\treturn nil, fmt.Errorf(\"create rpc server: %w\", ErrRPCAuthenticationRequired)\n\t\t}\n", ""},
	} {
		copy := map[string][]byte{}
		for p, b := range baseline {
			copy[p] = b
		}
		raw := string(copy[tc.file])
		if strings.Count(raw, tc.old) != 1 {
			t.Fatal("Runtime control anchor missing", tc.file)
		}
		copy[tc.file] = []byte(strings.Replace(raw, tc.old, tc.new, 1))
		if len(ownDMRuntimeSourceErrors(copy)) == 0 {
			t.Fatal("Runtime composition fault accepted", tc.file)
		}
	}
	copy := map[string][]byte{}
	for p, b := range baseline {
		copy[p] = b
	}
	copy["sdk/escape.go"] = []byte("package sdk;func escape(){_=corsanode.NewInactiveOwnDMRuntimeCandidate}")
	if len(ownDMRuntimeSourceErrors(copy)) == 0 {
		t.Fatal("alternate root escaped exact caller census")
	}
}
