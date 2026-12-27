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

// Restrict answer ownership to the node, relay and writer paths.
func ownedAnswerSourceErrors(sources map[string][]byte) []string {
	var failures []string
	allowedFiles := map[string]bool{
		"internal/core/findnode/owned_bridge_answer.go":         true,
		"internal/core/findnode/owned_bridge_forward_answer.go": true,
		"internal/core/findnode/owned_bridge_local_target.go":   true,
		"internal/core/findnode/owned_resources.go":             true,
		"internal/core/netcore/net_core.go":                     true,
		"internal/core/netcore/owned_findnode_answer_write.go":  true,
		"internal/core/netcore/owned_findnode_write.go":         true,
		"internal/core/netcore/owned_resources.go":              true,
		"internal/core/netcore/writer_queue_observation.go":     true,
		"internal/core/node/find_node_owned_answer.go":          true,
		"internal/core/node/find_node_owned_local_target.go":    true,
		"internal/core/node/find_node_owned_receive.go":         true,
		"internal/core/node/find_node_resources.go":             true,
		"internal/core/node/peer_management.go":                 true,
	}
	closed := map[string]bool{"OwnedRelayEndpointClock": true, "OwnedRelayEndpointClockUnknown": true, "OwnedRelayEndpointClockFixture": true, "OwnedRelayEndpointClockRuntime": true, "OwnedRelayWriteOutcome": true, "OwnedRelayWriteUnreported": true, "OwnedRelayWriteReportedOK": true, "OwnedRelayWriteReportedFailed": true, "OwnedRelayEndpointObservation": true, "RelayEndpointObservation": true, "OwnedTargetEndpointClock": true, "OwnedTargetEndpointClockUnknown": true, "OwnedTargetEndpointClockFixture": true, "OwnedTargetEndpointClockRuntime": true, "OwnedTargetEndpointObservation": true, "TargetEndpointObservation": true, "ownedRelayEndpointObservation": true, "relayEndpointObservation": true, "ownedAnswerWriteObservation": true, "ownedAnswerWriteUnreported": true, "ownedAnswerWriteReportedOK": true, "ownedAnswerWriteReportedFailed": true, "OwnedAnswerWork": true, "OwnedQueuedAnswer": true, "OwnedAnswerPermit": true, "ownedAnswerState": true, "mintOwnedAnswerWork": true, "OwnedReceivedAnswer": true, "ownedReceivedAnswerState": true, "SealAnswer": true, "MatchOwnedAnswer": true, "SourceSession": true, "QueueAnswerForOriginal": true, "CancelAnswer": true, "SendOwnedFindNodeAnswer": true, "writeOwnedFindNodeAnswer": true, "dispatchOwnedFindNodeAnswer": true, "dispatchOutboundOwnedFindNode": true, "queueOwnedFindNodeAnswer": true, "cancelOwned": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned answer Source parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !allowed {
				failures = append(failures, "owned answer original custody escaped: "+path+":"+id.Name)
			}
			return true
		})
	}
	return failures
}
func ownedAnswerSources(t *testing.T) map[string][]byte {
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
func TestOwnedAnswerClosedSource(t *testing.T) {
	if failures := ownedAnswerSourceErrors(ownedAnswerSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedAnswerSourceControls(t *testing.T) {
	if failures := ownedAnswerSourceErrors(ownedAnswerSources(t)); len(failures) != 0 {
		t.Fatal("owned answer Source controls require a clean baseline", failures)
	}
	sources := ownedAnswerSources(t)
	sources["internal/core/node/answer_escape.go"] = []byte("package node\nfunc answerEscape(s *Service){s.queueOwnedFindNodeAnswer(findnode.OwnedAnswerWork{})}\n")
	if len(ownedAnswerSourceErrors(sources)) == 0 {
		t.Fatal("owned answer OTHERFILE custody escaped")
	}
}
