package findnode

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"
)

// Check the signatures, types and direct callers of the original session set.
func ownedOriginalSourceErrors(sources map[string][]byte) []string {
	var failures []string
	signatures := map[string]string{
		"prepareOwnedOriginalSet": "funcprepareOwnedOriginalSet(originals[]Session,maxMembersint)(ownedOriginalSet,error)",
		"sampleAndCheckOriginals": "func(setownedOriginalSet)sampleAndCheckOriginals(lease*findnodebridge.CommitReservation)(findnodebridge.OwnedInstant,error)",
	}
	seen := map[string]int{}
	allowedPrepare, allowedType, allowedSample := map[*ast.Ident]bool{}, map[*ast.Ident]bool{}, map[*ast.Ident]bool{}
	prepareCalls, cutTypes, sampleCalls := 0, 0, 0
	for path, raw := range sources {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, raw, 0)
		if err != nil {
			return []string{"originals production parse"}
		}
		declarations := map[*ast.Ident]bool{}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				declarations[fn.Name] = true
			}
		}
		// Only exact Seal preparation, its retained cut field and the typed final sample call extend S3B1.
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && ((path == "owned_bridge_commit.go" && fn.Name.Name == "commitOwnedFinalLocked") || (path == "owned_bridge_receive.go" && fn.Name.Name == "OfferReceived") || (path == "owned_bridge_local_target.go" && fn.Name.Name == "ReserveReceived")) {
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok || len(call.Args) != 1 {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "sampleAndCheckOriginals" {
						return true
					}
					receiver, ok := sel.X.(*ast.SelectorExpr)
					if !ok || receiver.Sel.Name != "originals" {
						return true
					}
					cut, ok := receiver.X.(*ast.Ident)
					lease, lok := call.Args[0].(*ast.Ident)
					if ok && lok && (cut.Name == "cut" || (path == "owned_bridge_local_target.go" && cut.Name == "c") || (path == "owned_bridge_receive.go" && cut.Name == "sealed")) && lease.Name == "lease" {
						allowedSample[sel.Sel] = true
						sampleCalls++
					}
					return true
				})
			}
			if fn, ok := decl.(*ast.FuncDecl); ok && path == "owned_bridge_cut.go" && fn.Name.Name == "Seal" {
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if call, ok := n.(*ast.CallExpr); ok {
						if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "prepareOwnedOriginalSet" {
							allowedPrepare[id] = true
							prepareCalls++
						}
					}
					return true
				})
			}
			if group, ok := decl.(*ast.GenDecl); ok && path == "owned_bridge_cut.go" {
				for _, spec := range group.Specs {
					if typ, ok := spec.(*ast.TypeSpec); ok && typ.Name.Name == "ownedCutState" {
						if structure, ok := typ.Type.(*ast.StructType); ok {
							for _, field := range structure.Fields.List {
								if len(field.Names) == 1 && field.Names[0].Name == "originals" {
									if id, ok := field.Type.(*ast.Ident); ok && id.Name == "ownedOriginalSet" {
										allowedType[id] = true
										cutTypes++
									}
								}
							}
						}
					}
				}
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			if _, tracked := signatures[id.Name]; tracked && (!declarations[id] || path != "owned_originals.go") && !allowedPrepare[id] && !allowedSample[id] {
				failures = append(failures, "originals helper gained production caller, duplicate declaration or value escape: "+path)
			}
			if id.Name == "ownedOriginalSet" && path != "owned_originals.go" && !allowedType[id] {
				failures = append(failures, "originals set escaped private unused source: "+path)
			}
			return true
		})
		if path != "owned_originals.go" {
			continue
		}
		imports := map[string]int{}
		for _, imp := range file.Imports {
			imports[strings.Trim(imp.Path.Value, "\"")]++
			if imp.Name != nil {
				failures = append(failures, "originals import alias")
			}
		}
		if !reflect.DeepEqual(imports, map[string]int{"strconv": 1, "github.com/piratecash/corsa/internal/core/domain": 1, "github.com/piratecash/corsa/internal/core/findnodebridge": 1}) {
			failures = append(failures, "originals exact imports changed")
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				_, ok := signatures[decl.Name.Name]
				if !ok || decl.Body == nil {
					failures = append(failures, "originals extra function")
					continue
				}
				seen[decl.Name.Name]++
				signature := raw[fset.Position(decl.Pos()).Offset:fset.Position(decl.Body.Pos()).Offset]
				if strings.Join(strings.Fields(string(signature)), "") != signatures[decl.Name.Name] {
					failures = append(failures, "originals exact signature changed: "+decl.Name.Name)
				}
			case *ast.GenDecl:
				if decl.Tok == token.IMPORT {
					continue
				}
				if decl.Tok != token.TYPE || len(decl.Specs) != 1 {
					failures = append(failures, "originals extra state declaration")
					continue
				}
				typ, ok := decl.Specs[0].(*ast.TypeSpec)
				if !ok || typ.Name.Name != "ownedOriginalSet" {
					failures = append(failures, "originals extra type")
					continue
				}
				seen["ownedOriginalSet"]++
			default:
				failures = append(failures, "originals extra declaration")
			}
		}
	}
	if prepareCalls != 1 || cutTypes != 1 || sampleCalls != 3 {
		failures = append(failures, "originals exact Seal prepare/cut type inventory changed")
	}
	if !reflect.DeepEqual(seen, map[string]int{"prepareOwnedOriginalSet": 1, "sampleAndCheckOriginals": 1, "ownedOriginalSet": 1}) {
		failures = append(failures, "originals declaration inventory changed")
	}
	return failures
}

func TestOwnedOriginalsClosedSourceAndNoProductionCallers(t *testing.T) {
	if failures := ownedOriginalSourceErrors(preparedSessionSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}

func TestOwnedOriginalsRejectsFunctionValue(t *testing.T) {
	sources := preparedSessionSources(t)
	sources["originals_escape.go"] = []byte("package findnode\nvar originalsEscape = prepareOwnedOriginalSet\n")
	if len(ownedOriginalSourceErrors(sources)) == 0 {
		t.Fatal("original set constructor escaped as a function value")
	}
}
