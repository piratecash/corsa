package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"
)

// Keep resource accounting within the existing custody paths.
func ownedResourcesSourceErrors(sources map[string][]byte) []string {
	var failures []string
	allowedFiles := map[string]bool{
		"internal/core/domain/resource_breakdown.go":        true,
		"internal/core/findnode/intake_owner.go":            true,
		"internal/core/findnode/owned_bridge.go":            true,
		"internal/core/findnode/owned_resources.go":         true,
		"internal/core/findnode/target_owner.go":            true,
		"internal/core/netcore/net_core.go":                 true,
		"internal/core/netcore/owned_findnode_write.go":     true,
		"internal/core/netcore/owned_resources.go":          true,
		"internal/core/netcore/writer_queue_observation.go": true,
		"internal/core/node/find_node_owned_round_loop.go":  true,
		"internal/core/node/find_node_resources.go":         true,
		"internal/core/node/resource_breakdown.go":          true,
	}
	closed := map[string]bool{"HoldResources": true, "OwnedResourceCustody": true, "ownedWriterResourceCounters": true, "holdOwnedResourceCustody": true, "WriterResourceSnapshot": true, "ownedResourceSizes": true, "OwnedQueueItemBytes": true, "holdOwnedResources": true, "releaseOwnedResources": true, "claimOwnedConsumer": true, "discardOwnedItem": true, "retireUnclaimedOwnedItem": true, "resourcesHeld": true, "custodyClaim": true, "resourceCustody": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned resources production parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !allowed {
				failures = append(failures, "owned resources custody escaped: "+path+":"+id.Name)
			}
			if path == "internal/core/findnode/owned_resources.go" {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					switch sel.Sel.Name {
					case "Sample", "TryReadClock", "ReserveAcceptedClock", "ReserveClock", "BeginCapture", "Lock", "RLock", "Wait", "Read", "Write", "SignPayload":
						failures = append(failures, "resource view acquired authority/wait")
					}
				}
				switch n.(type) {
				case *ast.GoStmt, *ast.SendStmt:
					failures = append(failures, "resource view acquired worker")
				}
			}
			return true
		})
	}
	return failures
}
func ownedResourcesSources(t *testing.T) map[string][]byte {
	t.Helper()
	out := ownedAnswerSources(t)
	path := "internal/core/domain/resource_breakdown.go"
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", filepath.FromSlash(path)))
	if err != nil {
		t.Fatal(err)
	}
	out[path] = raw
	return out
}
func TestOwnedResourcesClosedSource(t *testing.T) {
	if failures := ownedResourcesSourceErrors(ownedResourcesSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedResourcesSourceControls(t *testing.T) {
	if failures := ownedResourcesSourceErrors(ownedResourcesSources(t)); len(failures) != 0 {
		t.Fatal("resource Source controls require a clean baseline", failures)
	}
	sources := ownedResourcesSources(t)
	sources["internal/core/netcore/owned_resource_escape.go"] = []byte("package netcore\nvar resourceEscape OwnedResourceCustody\n")
	if len(ownedResourcesSourceErrors(sources)) == 0 {
		t.Fatal("resource OTHERFILE custody escaped")
	}
	sources = ownedResourcesSources(t)
	sources["internal/core/findnode/owned_resource_acquisition_escape.go"] = []byte("package findnode\nfunc leak(q OwnedQueuedForward){h:=q.HoldResources();h.Release();h.Release()}\n")
	if len(ownedResourcesSourceErrors(sources)) == 0 {
		t.Fatal("resource OTHERFILE acquisition/double release escaped")
	}
}
