package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"
)

// Track the functions responsible for collecting raw connection facts.
func ownedRawF1Sites() map[string]bool {
	return map[string]bool{
		"captureFindNodePriorityClasses":      true,
		"findNodePriorityClassLocked":         true,
		"collectOwnedFindNodeRawFacts":        true,
		"collectOwnedFindNodeRawMemberLocked": true,
		"collectOwnedFindNodeRawClasses":      true,
	}
}

func ownedRawF1SourceErrors(sources map[string][]byte) []string {
	if !qualifiedD1MembershipSource(sources["find_node_membership_checkpoint.go"]) {
		return []string{"membership build tag changed"}
	}
	expected := map[string]map[string]int{
		"ownedFindNodeRawFacts":               {"find_node_connection.go:<package>": 1, "find_node_connection.go:collectOwnedFindNodeRawFacts": 9, "find_node_bridge_capture.go:<package>": 1},
		"ownedFindNodeRawWordsPerMember":      {"find_node_connection.go:<package>": 1, "find_node_connection.go:collectOwnedFindNodeRawFacts": 1, "find_node_bridge_construction.go:prepareFindNodeOwnedCaptureConstruction": 1, "find_node_bridge_construction.go:claim": 1},
		"collectOwnedFindNodeRawFacts":        {"find_node_bridge_capture.go:captureOwnedFindNodeObservation": 1},
		"collectOwnedFindNodeRawMemberLocked": {"find_node_connection.go:collectOwnedFindNodeRawFacts": 1, "find_node_owned_receive.go:takeOwnedFindNodeReceive": 1, "find_node_owned_answer.go:dispatchOwnedFindNodeAnswer": 1},
		"collectOwnedFindNodeRawClasses":      {"find_node_connection.go:collectOwnedFindNodeRawFacts": 1},
		"findNodePriorityClassLocked":         {"find_node_connection.go:captureFindNodePriorityClasses": 1, "find_node_connection.go:collectOwnedFindNodeRawClasses": 1},
	}
	expected["collectOwnedFindNodeRawMemberLocked"]["find_node_membership_checkpoint.go:CheckpointForService"] = 1
	expected["collectOwnedFindNodeRawMemberLocked"]["find_node_native_full_responder.go:GuardCurrentForService"] = 1
	expected["collectOwnedFindNodeRawMemberLocked"]["d2_local_lookup.go:d2Neighbor"] = 1
	expected["collectOwnedFindNodeRawMemberLocked"]["find_node_raw_admission.go:admitOwnedFindNodeRaw"] = 1
	functions := map[string]bool{"collectOwnedFindNodeRawFacts": true, "collectOwnedFindNodeRawMemberLocked": true, "collectOwnedFindNodeRawClasses": true, "findNodePriorityClassLocked": true}
	actual := map[string]map[string]int{}
	for name := range expected {
		actual[name] = map[string]int{}
	}
	wantSites, gotSites := ownedRawF1Sites(), map[string]bool{}
	var failures []string
	var fields []string
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return []string{"raw F1 SOURCE parse"}
		}
		for _, decl := range file.Decls {
			site := path + ":<package>"
			var declaration *ast.Ident
			var fn *ast.FuncDecl
			if value, ok := decl.(*ast.FuncDecl); ok {
				fn = value
				declaration = fn.Name
				site = path + ":" + fn.Name.Name
			}
			if fn != nil && path == "find_node_connection.go" && fn.Body != nil {
				if wantSites[fn.Name.Name] {
					if _, duplicate := gotSites[fn.Name.Name]; duplicate {
						failures = append(failures, "duplicate raw F1 body")
					}
					gotSites[fn.Name.Name] = true
				}
			}
			callees := map[ast.Node]bool{}
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					callees[call.Fun] = true
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						callees[sel.Sel] = true
					}
				}
				return true
			})
			ast.Inspect(decl, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id != declaration {
					if refs, tracked := actual[id.Name]; tracked {
						refs[site]++
						if functions[id.Name] && !callees[id] {
							failures = append(failures, "raw F1 function value escape")
						}
					}
				}
				if sel, ok := n.(*ast.SelectorExpr); ok && functions[sel.Sel.Name] && !callees[sel] {
					failures = append(failures, "raw F1 method value escape")
				}
				if typ, ok := n.(*ast.TypeSpec); ok && typ.Name.Name == "ownedFindNodeRawFacts" {
					shape, ok := typ.Type.(*ast.StructType)
					if !ok {
						failures = append(failures, "raw facts type escape")
						return true
					}
					for _, field := range shape.Fields.List {
						if len(field.Names) != 1 {
							failures = append(failures, "raw facts embedded/combined fields")
						}
						for _, name := range field.Names {
							fields = append(fields, name.Name)
						}
					}
				}
				if fn == nil || !functions[fn.Name.Name] {
					return true
				}
				switch v := n.(type) {
				case *ast.GoStmt, *ast.SendStmt:
					failures = append(failures, "raw F1 acquired background authority")
				case *ast.CallExpr:
					if sel, ok := v.Fun.(*ast.SelectorExpr); ok {
						switch sel.Sel.Name {
						case "BeginCapture", "ReserveClock", "TryReadClock", "Sample", "BeginPublication", "BeginClockedPublication", "SealConstruction", "NewSession", "PrepareSession", "Bind", "NewPrioritySnapshot", "findNodeMembers", "findNodePriorityMembers":
							failures = append(failures, "raw F1 acquired observation or replacement authority")
						}
					}
				}
				return true
			})
		}
	}
	if !reflect.DeepEqual(actual, expected) {
		failures = append(failures, "raw F1 exact unused/reference inventory changed")
	}
	if !reflect.DeepEqual(fields, []string{"allOriginal", "classes"}) {
		failures = append(failures, "raw facts authority/field shape changed")
	}
	if !reflect.DeepEqual(gotSites, wantSites) {
		failures = append(failures, "raw F1 method set changed")
	}
	compact := func(s string) string { return strings.Join(strings.Fields(s), "") }
	frontdoor := compact("if s.findNode != nil && s.findNode.owned != nil { return findnode.PrioritySnapshot{}, 0, findnode.ErrNotReady } if s.findNode == nil")
	if strings.Count(compact(string(sources["find_node_connection.go"])), frontdoor) != 1 {
		failures = append(failures, "owned historical frontdoor reached class state")
	}
	return failures
}

func TestOwnedRawF1ClosedUnusedSource(t *testing.T) {
	if failures := ownedRawF1SourceErrors(ninN1Sources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}

func TestOwnedRawF1GuardRejectsOnlineCaller(t *testing.T) {
	sources := ninN1Sources(t)
	sources["raw_f1_extra.go"] = []byte("package node\nimport \"context\"\nfunc rawF1OnlineEscape(s *Service, ctx context.Context, p findNodePriorityProfile) { _, _ = s.collectOwnedFindNodeRawFacts(ctx, p) }\n")
	if len(ownedRawF1SourceErrors(sources)) == 0 {
		t.Fatal("raw F1 accepted an additional online caller")
	}
}
