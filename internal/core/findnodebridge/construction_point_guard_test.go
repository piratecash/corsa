package findnodebridge

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestConstructionPointClosedSource(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	refs := map[string]int{}
	declarations := 0
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", ".gocache", ".gomodcache", ".golangci-lint-cache", "refactoring":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		for _, decl := range file.Decls {
			site := rel + ":<package>"
			var definition *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok {
				site = rel + ":" + fn.Name.Name
				definition = fn.Name
				if fn.Name.Name == "MatchesPoint" {
					declarations++
					if rel != "internal/core/findnodebridge/construction_point.go" {
						t.Error("foreign construction point declaration", site)
					}
				}
			}
			direct := map[*ast.Ident]bool{}
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						direct[sel.Sel] = true
					}
				}
				return true
			})
			ast.Inspect(decl, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && id.Name == "MatchesPoint" && id != definition {
					refs[site]++
					if !direct[id] {
						t.Error("construction point method-value escape", site)
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if declarations != 1 || !reflect.DeepEqual(refs, map[string]int{"internal/core/findnode/owned_bridge_bootstrap.go:NewExecutingBootstrapIntake": 2, "internal/core/findnode/owned_bridge_local_target.go:newLocalTarget": 1, "internal/core/findnode/owned_bridge_local_target.go:WaitDelay": 1, "internal/core/findnode/owned_bridge_local_target.go:Complete": 1}) {
		t.Fatal("construction point exact caller inventory", declarations, refs)
	}
}
