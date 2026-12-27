package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// Keep local role references inside the construction and dispatch paths.
func findNodeLocalRoleSourceErrors(sources map[string][]byte) []string {
	allowedFiles := map[string]bool{
		"capabilities.go":                    true,
		"find_node_bridge_construction.go":   true,
		"find_node_local_role.go":            true,
		"find_node_native_full_responder.go": true,
		"find_node_owned_receive.go":         true,
		"find_node_raw_admission.go":         true,
		"find_node_ready_construction.go":    true,
		"find_node_resource_diagnostic.go":   true,
		"service.go":                         true,
	}
	tracked := map[string]bool{"findNodeLocalRole": true, "findNodeRoleOff": true, "findNodeRoleTarget": true, "findNodeRoleResponder": true, "localFindNodeRole": true, "LocalRole": true, "localRole": true, "originalLocalRole": true}
	var failures []string
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "local role Source parse")
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && tracked[id.Name] {
				if !allowedFiles[path] {
					failures = append(failures, "unlisted local role reference")
				}
			}
			if literal, ok := n.(*ast.BasicLit); ok && literal.Kind == token.STRING {
				for name := range tracked {
					if strings.Contains(literal.Value, name) {
						failures = append(failures, "local role reflection/name escape")
					}
				}
			}
			return true
		})
	}
	return failures
}

func TestFindNodeLocalRoleClosedSource(t *testing.T) {
	if failures := findNodeLocalRoleSourceErrors(ninN1Sources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestFindNodeLocalRoleSourceControls(t *testing.T) {
	baseline := ninN1Sources(t)
	if failures := findNodeLocalRoleSourceErrors(baseline); len(failures) != 0 {
		t.Fatal("local role Source requires clean baseline", failures)
	}
	for _, source := range []string{
		"package node\nvar escapedRole=findNodeRoleResponder\n",
		"package node\nfunc escape(s *Service){s.localFindNodeRole=findNodeRoleResponder}\n",
		"package node\nfunc escape(){_=reflect.ValueOf(Service{}).FieldByName(\"localFindNodeRole\")}\n",
	} {
		mutated := map[string][]byte{}
		for path, raw := range baseline {
			mutated[path] = raw
		}
		mutated["role_escape.go"] = []byte(source)
		if len(findNodeLocalRoleSourceErrors(mutated)) == 0 {
			t.Fatal("OTHERFILE local role escape accepted")
		}
	}
}
