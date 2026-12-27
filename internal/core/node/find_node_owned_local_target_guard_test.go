package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// Keep local target operations inside construction, admission and completion.
func ownedLocalNodeSourceErrors(sources map[string][]byte) []string {
	if !qualifiedD1DiagnosticSource(sources["find_node_resource_diagnostic.go"]) ||
		!qualifiedD1MembershipSource(sources["find_node_membership_checkpoint.go"]) {
		return []string{"diagnostic entry points must remain opt-in"}
	}
	allowedFiles := map[string]bool{
		"find_node_bridge_capture.go":        true,
		"find_node_connection.go":            true,
		"find_node_membership_checkpoint.go": true,
		"find_node_owned_answer.go":          true,
		"find_node_owned_local_target.go":    true,
		"find_node_owned_receive.go":         true,
		"find_node_ready_construction.go":    true,
		"find_node_ready_target_timing.go":   true,
		"find_node_resource_diagnostic.go":   true,
		"find_node_resources.go":             true,
		"proof_transport_lifetime.go":        true,
	}
	closed := map[string]bool{"ownedFindNodeSigningTestGate": true, "signingGate": true, "ownedFindNodeLocalLoop": true, "newOwnedFindNodeLocalLoop": true, "newFindNodeOwnedLocalTargetCandidateService": true, "prepareFindNodeOwnedLocalTargetConstruction": true, "dispatchOwnedFindNodeLocalTarget": true, "runOwnedFindNodeLocalLoop": true, "runOwnedFindNodeLocalWork": true, "completeOwnedFindNodeLocalSignature": true, "OwnedLocalTarget": true, "OwnedLocalSignWork": true, "OwnedLocalSignPermit": true, "OwnedLocalResult": true, "NewLocalTarget": true, "ReserveReceived": true, "localTarget": true, "localLoop": true, "localRetirement": true}
	var failures []string
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned Node local production parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !allowed {
				failures = append(failures, "owned Node local authority outside exact frontier: "+path+":"+id.Name)
			}
			return true
		})
	}
	return failures
}
func TestOwnedLocalNodeClosedSource(t *testing.T) {
	if failures := ownedLocalNodeSourceErrors(ninN1Sources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedLocalNodeSourceControls(t *testing.T) {
	sources := ninN1Sources(t)
	sources["owned_local_node_escape.go"] = []byte("package node\nvar copiedLocalRetirement OwnedLocalTarget\n")
	if len(ownedLocalNodeSourceErrors(sources)) == 0 {
		t.Fatal("OTHERFILE local authority escaped")
	}
}
