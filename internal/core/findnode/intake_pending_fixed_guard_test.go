package findnode

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// Check the pending book layout and the order of checks before a claim.
func pendingFixedSourceErrors(sources map[string][]byte) []string {
	var failures []string
	constructors := 0
	for name, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), name, raw, 0)
		if err != nil {
			return append(failures, err.Error())
		}
		for _, decl := range file.Decls {
			fn, _ := decl.(*ast.FuncDecl)
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok && fn != nil && fn.Name.Name == "newIntakeCoordinator" {
					if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "newCandidatePendingBook" {
						constructors++
						return false
					}
				}
				id, ok := n.(*ast.Ident)
				if !ok {
					return true
				}
				switch id.Name {
				case "candidatePendingBook":
					// The coordinator owns the book. Resource accounting measures its size.
					if name != "intake_pending_fixed.go" && name != "intake_owner.go" && name != "owned_resources.go" {
						failures = append(failures, "private pending book exposed in "+name)
					}
				case "newCandidatePendingBook":
					if fn == nil || fn.Name != id {
						failures = append(failures, "unexpected pending constructor reference in "+name)
					}
				}
				return true
			})
		}
	}
	if constructors != 1 {
		failures = append(failures, "expected one direct pending book constructor call")
	}
	book, err := parser.ParseFile(token.NewFileSet(), "intake_pending_fixed.go", sources["intake_pending_fixed.go"], 0)
	if err != nil {
		return append(failures, "pending SOURCE syntax: "+err.Error())
	}
	declared := 0
	for _, declaration := range book.Decls {
		ast.Inspect(declaration, func(node ast.Node) bool {
			typ, ok := node.(*ast.TypeSpec)
			if !ok || typ.Name.Name != "candidatePendingBook" {
				return true
			}
			declared++
			if typ.Assign.IsValid() {
				failures = append(failures, "pending book type alias")
			}
			structure, ok := typ.Type.(*ast.StructType)
			if !ok {
				failures = append(failures, "pending book not struct")
				return false
			}
			var fields []string
			entriesShape := false
			for _, field := range structure.Fields.List {
				if len(field.Names) == 0 {
					failures = append(failures, "pending book embedded authority")
				}
				for _, id := range field.Names {
					fields = append(fields, id.Name)
					if id.Name == "entries" {
						array, ok := field.Type.(*ast.ArrayType)
						if ok {
							bound, bok := array.Len.(*ast.Ident)
							pointer, pok := array.Elt.(*ast.StarExpr)
							if bok && pok {
								element, eok := pointer.X.(*ast.Ident)
								entriesShape = eok && bound.Name == "MaxPendingTotal" && element.Name == "pendingEntry"
							}
						}
					}
				}
			}
			if !entriesShape || !reflect.DeepEqual(fields, []string{"mu", "entries", "last", "counters", "published"}) {
				failures = append(failures, "pending fixed512 pointer/field shape changed")
			}
			return false
		})
	}
	if declared != 1 {
		failures = append(failures, "pending book declaration count changed")
	}
	owner := string(sources["intake_owner.go"])
	claim := strings.Index(owner, "entry.source.state.sourceWindows.CompareAndSwap(nil, source.windows)")
	check := strings.Index(owner, "sourceIndex := o.pending.sourceIndexLocked(pendingKey{entry.source, entry.request.ID})")
	collision := strings.Index(owner, "if o.pending.targetEntryLocked(pendingKey{entry.target, id}) != nil")
	final := strings.Index(owner, "currentCapacity, capacityErr := o.frozenCapacityLocked(now)")
	if check < 0 || collision <= check || final <= collision || claim <= final {
		failures = append(failures, "pending final joint preclaim order changed")
	}
	if strings.Contains(owner, "o.pending.byTarget") || strings.Contains(owner, "o.pending.bySource") || strings.Contains(owner, "o.pending.sources") || strings.Contains(owner, "o.pending.targets") {
		failures = append(failures, "pending old owned map authority survived")
	}
	return failures
}
func pendingFixedSources(t *testing.T) map[string][]byte {
	t.Helper()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]byte{}
	for _, name := range paths {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = raw
	}
	return out
}
func TestCandidatePendingBookClosedSourceInventory(t *testing.T) {
	sources := pendingFixedSources(t)
	if failures := pendingFixedSourceErrors(sources); len(failures) != 0 {
		t.Fatal("private pending SOURCE closure", failures)
	}
	sources["unrelated.go"] = []byte("package findnode\n// No access to candidatePendingBook.\n")
	if failures := pendingFixedSourceErrors(sources); len(failures) != 0 {
		t.Fatal("unrelated file rejected", failures)
	}
}
func TestCandidatePendingBookGuardCausalSelfControls(t *testing.T) {
	original := pendingFixedSources(t)
	if failures := pendingFixedSourceErrors(original); len(failures) != 0 {
		t.Fatal("pending SOURCE self-control baseline", failures)
	}
	for _, change := range []struct{ name, path, before, after string }{
		{"map-storage", "intake_pending_fixed.go", "entries   [MaxPendingTotal]*pendingEntry", "entries   map[int]*pendingEntry"},
		{"slice-storage", "intake_pending_fixed.go", "entries   [MaxPendingTotal]*pendingEntry", "entries   []*pendingEntry"},
		{"wrong-bound", "intake_pending_fixed.go", "entries   [MaxPendingTotal]*pendingEntry", "entries   [MaxPendingTotal+1]*pendingEntry"},
		{"embedded-reuse", "intake_pending_fixed.go", "entries   [MaxPendingTotal]*pendingEntry", "entries   [MaxPendingTotal]pendingEntry"},
		{"public-mode", "pending.go", "type PendingTable struct {", "type PendingTable struct {\n owned *candidatePendingBook"},
		{"book-reset", "intake_owner.go", "o.pending.entries[index] = entry", "o.pending = newCandidatePendingBook()\n o.pending.entries[index] = entry"},
		{"package-constructor-alias", "pending_escape.go", "", "package findnode\nvar pendingConstructorEscape = newCandidatePendingBook\n"},
		{"method-value", "pending_escape.go", "", "package findnode\nfunc pendingMethodEscape(p *candidatePendingBook) any { return p.sourceIndexLocked }\n"},
		{"foreign-write", "pending_escape.go", "", "package findnode\nfunc pendingForeignWrite(p *candidatePendingBook) { p.entries[0]=nil }\n"},
	} {
		t.Run(change.name, func(t *testing.T) {
			mutated := map[string][]byte{}
			for name, raw := range original {
				mutated[name] = bytes.Clone(raw)
			}
			if change.before == "" {
				if _, ok := mutated[change.path]; ok {
					t.Fatal("pending selfcase foreign path not absent")
				}
				mutated[change.path] = []byte(change.after)
			} else {
				raw := string(mutated[change.path])
				if strings.Count(raw, change.before) != 1 {
					t.Fatal("pending SOURCE self-control anchor changed", change.name)
				}
				mutated[change.path] = []byte(strings.Replace(raw, change.before, change.after, 1))
			}
			failures := pendingFixedSourceErrors(mutated)
			if len(failures) == 0 {
				t.Fatal("pending book guard accepted", change.name, failures)
			}
		})
	}
}
