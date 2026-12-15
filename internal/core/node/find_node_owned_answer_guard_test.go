package node

import (
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Finite exact current Source/custody closure, not a compiler/heap/global alias
// proof. The local and relay private mint sites share one typed answer cell;
// any new caller/type/field route needs an explicit reviewed Source change.
func ownedAnswerSourceErrors(sources map[string][]byte) []string {
	var failures []string
	pins := map[string]string{"internal/core/findnode/owned_resources.go": "7b3347cbe548e78ab4a92ebcf4c857545edd33d81d3a3af39c25a079b3aa036a", "internal/core/netcore/owned_resources.go": "59c2d0e4123a77aa5811210e4a6f91a25cafa4412e64eac5e94ea968a40858e2", "internal/core/node/find_node_resources.go": "14ecd1d16f6ff4a579136a3a9e72fd4651e6f7f191bccf79443a75e353a1aeab", "internal/core/node/find_node_owned_local_target.go": "3f72673fd435bb363ff434ef5fb728d61fc151e06f85b72a9e1a303599983915", "internal/core/findnode/owned_bridge_answer.go": "6cf27edfd3d0f5ce5595dd602cd8aac74f7848a3e85392dd20377affe8f6043e", "internal/core/findnode/owned_bridge_forward_answer.go": "a39370e32b2e5cf163c4a69ec50d92fba6584c0f4c311e9d7d049c9537c9af81", "internal/core/findnode/owned_bridge_local_target.go": "595b76ad48be85bcebc75992f578c5117b26e3458547c0252fbe028bed221a03", "internal/core/node/find_node_owned_answer.go": "41ef5e34d3572a9cf1d30d6bb770030f597da2b93c986e216233e37916774d69", "internal/core/node/find_node_owned_receive.go": "d04cda556d476697c4a2c45e9db4575a48b17f67a73b35aeb754f2028bedc7b8", "internal/core/node/peer_management.go": "704643ef4f149115547258f90bc7639c639d1293910a8e289078e39715b8b5dc", "internal/core/netcore/net_core.go": "4af631e1dae7af6d3ed574149d0d13f62ac438e85691533b2ac9b6d88e517449", "internal/core/netcore/owned_findnode_write.go": "57510a37151742afd70cdc2caf397fb55e98a39514847fd470272630f00218a8", "internal/core/netcore/owned_findnode_answer_write.go": "9cb9cdf7f3151208b9057cd109a48184babd5d192edc52f3e83d786768a7beb0"}
	pins["internal/core/netcore/writer_queue_observation.go"] = "b5fbcbd5fa047e83ee12791877ce9b643dc1ed9b49a1c9a95786f0e8bb82f240"
	for path, want := range pins {
		if fmt.Sprintf("%x", sha256.Sum256(sources[path])) != want {
			failures = append(failures, "owned answer exact Source changed: "+path)
		}
	}
	closed := map[string]bool{"OwnedRelayEndpointClock": true, "OwnedRelayEndpointClockUnknown": true, "OwnedRelayEndpointClockFixture": true, "OwnedRelayEndpointClockRuntime": true, "OwnedRelayWriteOutcome": true, "OwnedRelayWriteUnreported": true, "OwnedRelayWriteReportedOK": true, "OwnedRelayWriteReportedFailed": true, "OwnedRelayEndpointObservation": true, "RelayEndpointObservation": true, "OwnedTargetEndpointClock": true, "OwnedTargetEndpointClockUnknown": true, "OwnedTargetEndpointClockFixture": true, "OwnedTargetEndpointClockRuntime": true, "OwnedTargetEndpointObservation": true, "TargetEndpointObservation": true, "ownedRelayEndpointObservation": true, "relayEndpointObservation": true, "ownedAnswerWriteObservation": true, "ownedAnswerWriteUnreported": true, "ownedAnswerWriteReportedOK": true, "ownedAnswerWriteReportedFailed": true, "OwnedAnswerWork": true, "OwnedQueuedAnswer": true, "OwnedAnswerPermit": true, "ownedAnswerState": true, "mintOwnedAnswerWork": true, "OwnedReceivedAnswer": true, "ownedReceivedAnswerState": true, "SealAnswer": true, "MatchOwnedAnswer": true, "SourceSession": true, "QueueAnswerForOriginal": true, "CancelAnswer": true, "SendOwnedFindNodeAnswer": true, "writeOwnedFindNodeAnswer": true, "dispatchOwnedFindNodeAnswer": true, "dispatchOutboundOwnedFindNode": true, "queueOwnedFindNodeAnswer": true, "cancelOwned": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned answer Source parse")
		}
		_, pinned := pins[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !pinned {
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
	for _, tc := range []struct{ name, path, before, after string }{
		{"answer-unclaimed", "internal/core/node/find_node_owned_receive.go", "kind != protocol.FindNodeAnswerFrameType", "true"},
		{"command-bypass", "internal/core/node/find_node_owned_answer.go", "if !s.outboundControlFrameAllowed(session)", "if false"},
		{"target-rebind", "internal/core/node/find_node_owned_answer.go", "entry.common != cell.transport.life", "false"},
		{"no-one-use", "internal/core/findnode/owned_bridge_forward_answer.go", "cell.consumed.CompareAndSwap(false, true)", "true"},
		{"body-target-mismatch", "internal/core/findnode/owned_bridge_forward_answer.go", "entry.request.Target != cell.body.Target", "false"},
		{"foreign-forwarded-id", "internal/core/findnode/owned_bridge_forward_answer.go", "pendingKey{cell.target, cell.body.ID}", "pendingKey{cell.target, 0}"},
		{"signed-body-rewrite", "internal/core/findnode/owned_bridge_forward_answer.go", "answer.ID = request.ID", "answer.ID = 0"},
		{"expiry-refresh", "internal/core/findnode/owned_bridge_forward_answer.go", "mintOwnedAnswerWork(owner, source, answer, expires)", "mintOwnedAnswerWork(owner, source, answer, expires+responderTimeout)"},
		{"writer-deadline-equality", "internal/core/findnode/owned_bridge_answer.go", "Instant(at.Elapsed()) >= a.expires", "Instant(at.Elapsed()) > a.expires"},
		{"partial-nil-success", "internal/core/netcore/owned_findnode_answer_write.go", "err == nil && written == len(data)", "err == nil"},
		{"no-mandatory-finish", "internal/core/netcore/owned_findnode_answer_write.go", "finishErr := permit.Finish(writeOK)", "finishErr := error(nil)"},
		{"union-no-answer-cancel", "internal/core/netcore/owned_findnode_write.go", "_ = item.answer.Cancel()", "_ = item.answer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sources := ownedAnswerSources(t)
			raw := string(sources[tc.path])
			if strings.Count(raw, tc.before) != 1 {
				t.Fatal("owned answer exact control anchor", tc.name)
			}
			sources[tc.path] = []byte(strings.Replace(raw, tc.before, tc.after, 1))
			if len(ownedAnswerSourceErrors(sources)) == 0 {
				t.Fatal("owned answer control escaped", tc.name)
			}
		})
	}
	sources := ownedAnswerSources(t)
	sources["internal/core/node/answer_escape.go"] = []byte("package node\nfunc answerEscape(s *Service){s.queueOwnedFindNodeAnswer(findnode.OwnedAnswerWork{})}\n")
	if len(ownedAnswerSourceErrors(sources)) == 0 {
		t.Fatal("owned answer OTHERFILE custody escaped")
	}
}
