package node

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNativeFullResponderTaggedFactorySourceClosure(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	for _, candidate := range []bool{false, true} {
		ctx := build.Default
		ctx.GOOS = "linux"
		ctx.GOARCH = "arm64"
		ctx.BuildTags = nil
		if candidate {
			ctx.BuildTags = []string{"d1_o1a_native_responder"}
		}
		for name, want := range map[string]bool{"internal/core/node/find_node_native_full_responder.go": candidate, "internal/testutil/loadstand/fullnode/route_wire_factory_responder.go": candidate, "internal/testutil/loadstand/fullnode/route_wire_factory_stock.go": !candidate} {
			path := filepath.Join(root, filepath.FromSlash(name))
			got, err := ctx.MatchFile(filepath.Dir(path), filepath.Base(path))
			if err != nil || got != want {
				t.Fatal("ordinary/tagged factory selection differs", candidate, name, got, err)
			}
		}
	}
	caller := "internal/testutil/loadstand/fullnode/route_wire_factory_responder.go:newRouteWireFullNode"
	calls := map[string]int{}
	declarations := 0
	for _, folder := range []string{"internal", "cmd", "sdk"} {
		err := filepath.WalkDir(filepath.Join(root, folder), func(path string, e fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if e.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				scope := "<package>"
				var definition *ast.Ident
				if fn, ok := decl.(*ast.FuncDecl); ok {
					scope = fn.Name.Name
					definition = fn.Name
					if scope == "NewD1NativeFullResponderWithRouteWireCensus" {
						declarations++
						if filepath.ToSlash(rel) != "internal/core/node/find_node_native_full_responder.go" {
							return fmt.Errorf("unlisted native root declaration")
						}
					}
				}
				callee := map[ast.Node]bool{}
				selected := map[*ast.Ident]bool{}
				ast.Inspect(decl, func(n ast.Node) bool {
					if c, ok := n.(*ast.CallExpr); ok {
						callee[c.Fun] = true
					}
					if s, ok := n.(*ast.SelectorExpr); ok {
						selected[s.Sel] = true
					}
					return true
				})
				var invalid error
				ast.Inspect(decl, func(n ast.Node) bool {
					var ref ast.Node
					switch x := n.(type) {
					case *ast.SelectorExpr:
						if x.Sel.Name == "NewD1NativeFullResponderWithRouteWireCensus" {
							ref = x
						}
					case *ast.Ident:
						if x != definition && !selected[x] && x.Name == "NewD1NativeFullResponderWithRouteWireCensus" {
							ref = x
						}
					}
					if ref != nil {
						site := filepath.ToSlash(rel) + ":" + scope
						if !callee[ref] || site != caller {
							invalid = fmt.Errorf("unlisted native root call/alias: %s", site)
						}
						calls[site]++
					}
					return true
				})
				if invalid != nil {
					return invalid
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if declarations != 1 || len(calls) != 1 || calls[caller] != 1 {
		t.Fatal("native root not finite and single caller", declarations, calls)
	}
}
