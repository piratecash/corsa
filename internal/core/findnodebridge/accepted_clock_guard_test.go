package findnodebridge

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Only accepted work may reserve the current generation clock.
func acceptedClockSourceErrors(sources map[string][]byte) []string {
	var failures []string
	refs := map[string]int{}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "accepted original Source parse")
		}
		for _, decl := range file.Decls {
			site := path + ":<package>"
			var definition *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok {
				site = path + ":" + fn.Name.Name
				if fn.Name.Name == "ReserveAcceptedClock" {
					definition = fn.Name
					if path != "internal/core/findnodebridge/domain.go" {
						failures = append(failures, "accepted port foreign declaration")
					}
				}
			}
			callees := map[*ast.Ident]bool{}
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						callees[sel.Sel] = true
					}
				}
				return true
			})
			ast.Inspect(decl, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id.Name == "ReserveAcceptedClock" && id != definition {
					refs[site]++
					if !callees[id] {
						failures = append(failures, "accepted port method value escaped")
					}
				}
				return true
			})
		}
	}
	if !reflect.DeepEqual(refs, map[string]int{"internal/core/findnode/owned_bridge_forward_answer.go:MatchOwnedAnswer": 1, "internal/core/findnode/owned_bridge_dispatch.go:Take": 1, "internal/core/findnode/owned_bridge_local_target.go:Take": 1, "internal/core/findnode/owned_bridge_answer.go:Take": 1}) {
		failures = append(failures, "accepted port used outside exact original Take")
	}
	return failures
}
func acceptedClockSources(t *testing.T) map[string][]byte {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	out := map[string][]byte{}
	for _, pkg := range []string{"findnodebridge", "findnode", "node", "netcore"} {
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
func TestAcceptedClockClosedSource(t *testing.T) {
	if failures := acceptedClockSourceErrors(acceptedClockSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestAcceptedClockSourceControls(t *testing.T) {
	for _, foreign := range []string{"package findnode\nfunc badAccepted(c interface{ReserveAcceptedClock()}){c.ReserveAcceptedClock()}\n", "package findnode\nfunc badValue(c interface{ReserveAcceptedClock()}){_=c.ReserveAcceptedClock}\n"} {
		sources := acceptedClockSources(t)
		sources["internal/core/findnode/accepted_escape.go"] = []byte(foreign)
		if len(acceptedClockSourceErrors(sources)) == 0 {
			t.Fatal("foreign accepted authority escaped")
		}
	}
}
