package node

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// Finite Source closure: exact construction/advertisement/dispatch code and
// no unlisted typed role reference, setter, alias or reflection-name escape.
func findNodeLocalRoleSourceErrors(sources map[string][]byte) []string {
	pins := map[string]string{
		"find_node_local_role.go":          "783cd95a4c74a9e0461c5befef72da6b5ed33bc2ace1b9376d3d3df567d4b466",
		"find_node_bridge_construction.go": "8aea4067463cb259a8829b41d6bd18e58c920927f90f84fb2a0187c5d03762be",
		"find_node_ready_construction.go":  "9f7896557fae01bc33e7c211e9c1811f0e4b9cbb9f7bf5240de9be9c7510338e",
		"service.go":                       "e4dea74bf80d2b2c86a38b90c51f77cea3a1eaaf3a0359b09bc2abbc1f3a9cd5",
		"capabilities.go":                  "16a5320459085791a91f49ce466cd0ac3b190e38ecd04d163056c67445eb837d",
		"find_node_owned_receive.go":       "6bd90ef736a51eecedd45e1c2ae18cf3c0ea5dc91e90b65cd00f6c73af6571ec",
		"find_node_resource_diagnostic.go": "e97c7f60a858b6380569d957646ab4338cc16a1bd638dcb25494924b66e91556",
	}
	pins["find_node_native_full_responder.go"] = "899ff68356f0fdca3d37905e634c1fe886f58f1e766d585a558b50f641bf30eb"
	pins["find_node_raw_admission.go"] = "1bf679effe7ddf81bb02a9ca2c42a7e8643d3e2d62b6b095539a78580427c694"
	tracked := map[string]bool{"findNodeLocalRole": true, "findNodeRoleOff": true, "findNodeRoleTarget": true, "findNodeRoleResponder": true, "localFindNodeRole": true, "LocalRole": true, "localRole": true, "originalLocalRole": true}
	var failures []string
	for path, want := range pins {
		if fmt.Sprintf("%x", sha256.Sum256(sources[path])) != want {
			failures = append(failures, "local role exact Source changed: "+path)
		}
	}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "local role Source parse")
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && tracked[id.Name] {
				if _, closed := pins[path]; !closed {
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
	for _, tc := range []struct{ name, path, before, after string }{
		{"forward gate", "find_node_owned_receive.go", "if s.localFindNodeRole == findNodeRoleOff || (!selfTarget && s.localFindNodeRole != findNodeRoleResponder) {", "if false {"},
		{"first literal", "service.go", "localFindNodeRole:            construction.localFindNodeRole,", "localFindNodeRole:            findNodeRoleResponder,"},
		{"Ready role binding", "find_node_ready_construction.go", "s.localFindNodeRole != r.localRole", "false"},
		{"client responder", "find_node_local_role.go", "case findNodeRoleResponder:\n\t\treturn kind == domain.NodeTypeFull", "case findNodeRoleResponder:\n\t\treturn true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutated := map[string][]byte{}
			for path, raw := range baseline {
				mutated[path] = bytes.Clone(raw)
			}
			if bytes.Count(mutated[tc.path], []byte(tc.before)) != 1 {
				t.Fatal("local role unique source anchor", tc.name)
			}
			mutated[tc.path] = bytes.Replace(mutated[tc.path], []byte(tc.before), []byte(tc.after), 1)
			if len(findNodeLocalRoleSourceErrors(mutated)) == 0 {
				t.Fatal("local role mutation accepted")
			}
		})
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
