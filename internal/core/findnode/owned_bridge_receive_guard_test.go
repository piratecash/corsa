package findnode

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"testing"
)

// Check the callers and owners of receive receipts.
func ownedReceiveSourceErrors(sources map[string][]byte) []string {
	var failures []string
	allowedFiles := map[string]bool{
		"intake_owner.go":                    true,
		"owned_bridge_commit.go":             true,
		"owned_bridge_dispatch.go":           true,
		"owned_bridge_forward_answer.go":     true,
		"owned_bridge_local_target.go":       true,
		"owned_bridge_local_target_stage.go": true,
		"owned_bridge_receive.go":            true,
		"owned_bridge_round_dispatch.go":     true,
		"owned_bridge_round_execute.go":      true,
		"owned_bridge_round_plan.go":         true,
		"owned_resources.go":                 true,
	}
	methods := map[string]bool{"SealReceived": true, "OfferReceived": true, "ownedReceivedMatches": true}
	types := map[string]bool{"ownedReceivedIdentity": true, "ownedReceivedState": true, "OwnedReceivedRequest": true}
	got := map[string]int{}
	declared := map[string]int{}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned receive Source parse")
		}
		for _, decl := range file.Decls {
			site := path + ":<package>"
			var definition *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok {
				site = path + ":" + fn.Name.Name
				definition = fn.Name
				if methods[fn.Name.Name] {
					declared[fn.Name.Name]++
					if path != "owned_bridge_receive.go" {
						failures = append(failures, "foreign receive declaration")
					}
				}
			}
			callees := map[*ast.Ident]bool{}
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if id, ok := call.Fun.(*ast.Ident); ok {
						callees[id] = true
					}
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						callees[sel.Sel] = true
					}
				}
				return true
			})
			ast.Inspect(decl, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok {
					if methods[id.Name] && id != definition {
						got[id.Name+":"+site]++
						if !callees[id] {
							failures = append(failures, "receive method value escape")
						}
					}
					if types[id.Name] || id.Name == "ownedReceived" || id.Name == "ownedIdentity" || id.Name == "receivedIdentity" || id.Name == "receivedRequest" {
						if !allowedFiles[path] {
							failures = append(failures, "receive opaque type escaped allowed files")
						}
					}
				}
				return true
			})
		}
	}
	if !reflect.DeepEqual(declared, map[string]int{"SealReceived": 1, "OfferReceived": 1, "ownedReceivedMatches": 1}) {
		failures = append(failures, "receive declarations changed")
	}
	if !reflect.DeepEqual(got, map[string]int{"ownedReceivedMatches:owned_bridge_dispatch.go:Take": 1, "ownedReceivedMatches:owned_bridge_forward_answer.go:MatchOwnedAnswer": 1, "ownedReceivedMatches:owned_bridge_round_plan.go:copyOwnedRoundPlanLocked": 1, "ownedReceivedMatches:owned_bridge_round_execute.go:validateOwnedRoundExecutionLocked": 1, "ownedReceivedMatches:owned_bridge_commit.go:commitOwnedFinalLocked": 1}) {
		failures = append(failures, "receive exact reference closure changed")
	}
	return failures
}
func TestOwnedReceiveClosedSource(t *testing.T) {
	if failures := ownedReceiveSourceErrors(preparedSessionSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedReceiveSourceControls(t *testing.T) {
	for _, extra := range []string{"package findnode\nvar escapedReceived *ownedReceivedState\n", "package findnode\nfunc extraOffer(i DormantIntake,r OwnedReceivedRequest,c OwnedCut,s Session){_=i.OfferReceived(r,s,c)}\n", "package findnode\nvar receiveValue=(DormantIntake{}).OfferReceived\n"} {
		sources := preparedSessionSources(t)
		sources["owned_receive_escape.go"] = []byte(extra)
		if len(ownedReceiveSourceErrors(sources)) == 0 {
			t.Fatal("receive OTHERFILE escaped")
		}
	}
}
