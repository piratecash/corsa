package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Restrict worker, queue and writer operations to their owners.
func ownedFlowSourceErrors(sources map[string][]byte) []string {
	if !qualifiedD1DiagnosticSource(sources["internal/core/node/find_node_resource_diagnostic.go"]) ||
		!qualifiedD1MembershipSource(sources["internal/core/node/find_node_membership_checkpoint.go"]) {
		return []string{"diagnostic entry points must remain opt-in"}
	}
	var failures []string
	allowedFiles := map[string]bool{
		"internal/core/findnode/owned_bridge.go":                true,
		"internal/core/findnode/owned_bridge_answer.go":         true,
		"internal/core/findnode/owned_bridge_bootstrap.go":      true,
		"internal/core/findnode/owned_bridge_dispatch.go":       true,
		"internal/core/findnode/owned_bridge_local_target.go":   true,
		"internal/core/findnode/owned_bridge_round_dispatch.go": true,
		"internal/core/findnode/owned_bridge_round_execute.go":  true,
		"internal/core/findnode/owned_bridge_scratch.go":        true,
		"internal/core/findnode/owned_resources.go":             true,
		"internal/core/netcore/net_core.go":                     true,
		"internal/core/netcore/owned_findnode_answer_write.go":  true,
		"internal/core/netcore/owned_findnode_write.go":         true,
		"internal/core/netcore/owned_resources.go":              true,
		"internal/core/netcore/writer_queue_observation.go":     true,
		"internal/core/node/find_node_bridge_capture.go":        true,
		"internal/core/node/find_node_connection.go":            true,
		"internal/core/node/find_node_membership_checkpoint.go": true,
		"internal/core/node/find_node_owned_local_target.go":    true,
		"internal/core/node/find_node_owned_receive.go":         true,
		"internal/core/node/find_node_owned_round_loop.go":      true,
		"internal/core/node/find_node_owned_write.go":           true,
		"internal/core/node/find_node_ready_construction.go":    true,
		"internal/core/node/find_node_resource_diagnostic.go":   true,
		"internal/core/node/find_node_resources.go":             true,
		"internal/core/node/proof_transport_lifetime.go":        true,
	}
	unique := map[string]bool{"OwnedRoundBatch": true, "ownedRoundBatchState": true, "OwnedForwardWork": true, "OwnedQueuedForward": true, "OwnedWritePermit": true, "ownedForwardState": true, "ownedFindNodeRoundLoop": true, "ownedFindNodeSend": true, "finishObserver": true, "retirement": true, "roundLoop": true, "NewExecutingIntake": true, "NewExecutingFixtureIntake": true, "CloseOwnedRound": true, "OwnedRoundPending": true, "EndOriginalSession": true, "RouteTarget": true, "QueueForOriginal": true, "WaitDelay": true, "SendOwnedFindNode": true, "writeOwnedFindNode": true, "newOwnedFindNodeRoundLoop": true, "newFindNodeOwnedRoundCandidateService": true, "prepareFindNodeOwnedRoundConstruction": true, "signalOwnedFindNodeRound": true, "runOwnedFindNodeRoundLoop": true, "driveOwnedFindNodeRound": true, "queueOwnedFindNodeForward": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned flow production parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && unique[id.Name] && !allowed {
				failures = append(failures, "owned flow original type/API/role escaped: "+path+":"+id.Name)
			}
			return true
		})
	}
	return failures
}
func ownedFlowSources(t *testing.T) map[string][]byte {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	out := map[string][]byte{}
	for _, pkg := range []string{"node", "findnode", "netcore"} {
		paths, err := filepath.Glob(filepath.Join(root, "internal", "core", pkg, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			out["internal/core/"+pkg+"/"+filepath.Base(path)] = raw
		}
	}
	return out
}
func TestOwnedFlowClosedSource(t *testing.T) {
	if failures := ownedFlowSourceErrors(ownedFlowSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedFlowSourceControls(t *testing.T) {
	if failures := ownedFlowSourceErrors(ownedFlowSources(t)); len(failures) != 0 {
		t.Fatal("owned flow Source controls require a clean baseline", failures)
	}
	sources := ownedFlowSources(t)
	sources["internal/core/node/owned_flow_escape.go"] = []byte("package node\nfunc escapeOwnedFlow(s *Service){s.signalOwnedFindNodeRound()}\n")
	if len(ownedFlowSourceErrors(sources)) == 0 {
		t.Fatal("owned flow OTHERFILE caller escaped")
	}
}
