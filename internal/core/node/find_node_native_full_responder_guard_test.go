package node

import (
	"crypto/sha256"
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
	pins := map[string]string{"internal/core/node/find_node_ready_construction.go": "d1921ad4fae20eb4048effa7bccf40f11512002a7510b2408823b672698dddbd",
		"internal/core/node/service.go":                                        "93d607885014432fd08ab2393ac23318973422d067be1112682c9b96ffec05c0",
		"internal/core/node/find_node_connection.go":                           "38304b96fa0839f33efb9d8f06540ceecf83322a2a8246140f4df006e8807f00",
		"internal/core/node/find_node_native_full_responder.go":                "899ff68356f0fdca3d37905e634c1fe886f58f1e766d585a558b50f641bf30eb",
		"internal/testutil/loadstand/fullnode/main.go":                         "8305f2ca7ffc9c33f6e86e3548d598b730b440b53de4f5d542ee110f52375bcf",
		"internal/testutil/loadstand/fullnode/route_wire_factory_stock.go":     "2402c39d8be8a7ee9af1c0b022bfbec404023c472a24211a92734dbf7fecaa42",
		"internal/testutil/loadstand/fullnode/route_wire_factory_responder.go": "965dbb9338ffb3e827ddb103635d4e266393bfa9b2f1bb282bb12a6ca6ebc139"}
	for name, want := range pins {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(raw)) != want {
			t.Fatal("native closed source differs", name, err)
		}
	}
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
