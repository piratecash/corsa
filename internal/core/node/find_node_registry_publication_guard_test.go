package node

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"
)

// Track the functions that may publish or withdraw registry entries.
func registryPublicationSites() map[string]bool {
	return map[string]bool{
		"conn_registry.go:attachOutboundCoreLocked":               true,
		"conn_registry.go:beginRegistryPublication":               true,
		"conn_registry.go:bindProofTransportLocked":               true,
		"conn_registry.go:publishAcceptedProofTransport":          true,
		"conn_registry.go:registerInboundConnLocked":              true,
		"conn_registry.go:unregisterConnLocked":                   true,
		"connection_manager.go:deactivateSlotLocked":              true,
		"connection_manager.go:handleDialSucceeded":               true,
		"connection_manager.go:tearDownSession":                   true,
		"find_node_connection.go:prepareFindNodeCMAcceptedLocked": true,
		"find_node_connection.go:publishFindNodeCM":               true,
		"find_node_connection.go:publishFindNodeLocked":           true,
		"find_node_degree_terminal_bridge.go:endBridgeLocked":     true,
		"peer_sessions.go:finishPeerSessionForCM":                 true,
		"peer_sessions.go:markSessionHandshakeComplete":           true,
		"peer_sessions.go:onCMSessionEstablished":                 true,
		"peer_sessions.go:onCMSessionTeardown":                    true,
		"peer_sessions.go:registerCMSession":                      true,
		"peer_sessions.go:withdrawRefusedCMSession":               true,
		"peer_sessions.go:withdrawServedCMSession":                true,
		"proof_transport_lifetime.go:proofTransportLifetime.end":  true,
		"service.go:attachOutboundNetCore":                        true,
		"service.go:closeRegisteredInboundCore":                   true,
		"service.go:unregisterInboundConn":                        true,
	}
}
func registryPublicationSourceErrors(sources map[string][]byte) []string {
	expected := map[string]int{
		"conn_registry.go:bindProofTransportLocked":     1,
		"conn_registry.go:registerInboundConnLocked":    1,
		"conn_registry.go:attachOutboundCoreLocked":     1,
		"conn_registry.go:unregisterConnLocked":         1,
		"peer_sessions.go:markSessionHandshakeComplete": 2,
		"peer_sessions.go:finishPeerSessionForCM":       1,
		"peer_sessions.go:onCMSessionEstablished":       1,
		"peer_sessions.go:registerCMSession":            1,
		"peer_sessions.go:withdrawRefusedCMSession":     1,
		"peer_sessions.go:withdrawServedCMSession":      1,
		"peer_sessions.go:onCMSessionTeardown":          1,
	}
	// Direct original paired registry/session mutation membership: no wildcard.
	expectedWrites := map[string]int{
		"conn_registry.go:registerInboundConnLocked:conns:assign":           1,
		"conn_registry.go:registerInboundConnLocked:connIDByNetConn:assign": 1,
		"conn_registry.go:attachOutboundCoreLocked:conns:assign":            1,
		"conn_registry.go:attachOutboundCoreLocked:connIDByNetConn:assign":  1,
		"conn_registry.go:unregisterConnLocked:conns:delete":                1,
		"conn_registry.go:unregisterConnLocked:connIDByNetConn:delete":      1,
		"peer_sessions.go:registerCMSession:sessions:assign":                1,
		"peer_sessions.go:withdrawRefusedCMSession:sessions:delete":         1,
		"peer_sessions.go:withdrawServedCMSession:sessions:delete":          1,
		"peer_sessions.go:onCMSessionTeardown:sessions:delete":              1,
	}
	wantSites := registryPublicationSites()
	gotSites := map[string]bool{}
	refs, calls, writes := map[string]int{}, map[string]int{}, map[string]int{}
	var failures []string
	field := func(e ast.Expr) string {
		sel, ok := e.(*ast.SelectorExpr)
		if !ok {
			return ""
		}
		owner, ok := sel.X.(*ast.Ident)
		if !ok || owner.Name != "s" {
			return ""
		}
		switch sel.Sel.Name {
		case "conns", "connIDByNetConn", "sessions":
			return sel.Sel.Name
		}
		return ""
	}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			failures = append(failures, "registry SOURCE parse")
			continue
		}
		for _, decl := range file.Decls {
			site := path + ":<package>"
			if fn, ok := decl.(*ast.FuncDecl); ok {
				site = path + ":" + fn.Name.Name
				if path == "proof_transport_lifetime.go" && fn.Name.Name == "end" && fn.Recv != nil && len(fn.Recv.List) == 1 {
					if star, ok := fn.Recv.List[0].Type.(*ast.StarExpr); ok {
						if typ, ok := star.X.(*ast.Ident); ok {
							site = path + ":" + typ.Name + ".end"
						}
					}
				}
				if wantSites[site] && fn.Body != nil {
					if _, duplicate := gotSites[site]; duplicate {
						failures = append(failures, "duplicate registry body")
					}
					gotSites[site] = true
				}
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "beginRegistryPublication" {
					refs[site]++
				}
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "beginRegistryPublication" {
						calls[site]++
					}
					if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "delete" && len(call.Args) == 2 {
						if key := field(call.Args[0]); key != "" {
							writes[site+":"+key+":delete"]++
						}
					}
				}
				if assign, ok := n.(*ast.AssignStmt); ok {
					for _, lhs := range assign.Lhs {
						if idx, ok := lhs.(*ast.IndexExpr); ok {
							if key := field(idx.X); key != "" {
								writes[site+":"+key+":assign"]++
							}
						}
					}
				}
				return true
			})
		}
	}
	if !reflect.DeepEqual(gotSites, wantSites) {
		failures = append(failures, "registry publication method set changed")
	}
	if !reflect.DeepEqual(refs, expected) || !reflect.DeepEqual(calls, expected) {
		failures = append(failures, "registry publisher reference/call escaped expected sites")
	}
	if !reflect.DeepEqual(writes, expectedWrites) {
		failures = append(failures, "registry paired/session mutation membership changed")
	}
	return failures
}
func TestRegistryPublicationClosedSource(t *testing.T) {
	if failures := registryPublicationSourceErrors(pinPublicationSources(t)); len(failures) != 0 {
		t.Fatal("closed registry publication SOURCE", failures)
	}
}

// Exact AST-bounded function edits; an ambiguous anchor is infrastructure
// refusal, never accepted as causal SOURCE evidence.
func registryPublicationMutate(t *testing.T, sources map[string][]byte, path, name, before, after string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for n, raw := range sources {
		out[n] = bytes.Clone(raw)
	}
	raw := out[path]
	file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == name && fn.Body != nil {
			start, end := int(fn.Body.Pos())-1, int(fn.Body.End())-1
			body := string(raw[start:end])
			if strings.Count(body, before) != 1 {
				t.Fatal("registry negative anchor must be unique", path, name, before)
			}
			out[path] = append(append(bytes.Clone(raw[:start]), []byte(strings.Replace(body, before, after, 1))...), raw[end:]...)
			count++
		}
	}
	if count != 1 {
		t.Fatal("registry negative needs exact one original function", path, name)
	}
	return out
}
func TestRegistryPublicationSourceRejectsEscapes(t *testing.T) {
	sources := pinPublicationSources(t)
	if failures := registryPublicationSourceErrors(sources); len(failures) != 0 {
		t.Fatal("registry baseline SOURCE", failures)
	}
	for _, c := range []struct{ name, path, fn, before, after string }{
		{"outer-W-before-End", "conn_registry.go", "unregisterConnLocked", "entry.common.end()", "outer := s.beginRegistryPublication(); entry.common.end(); if outer != nil { outer.Complete() }"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if failures := registryPublicationSourceErrors(registryPublicationMutate(t, sources, c.path, c.fn, c.before, c.after)); len(failures) == 0 {
				t.Fatal("registry SOURCE escape accepted", c.name)
			}
		})
	}
	t.Run("method-value-other-file", func(t *testing.T) {
		changed := map[string][]byte{}
		for n, raw := range sources {
			changed[n] = bytes.Clone(raw)
		}
		changed["late_registry.go"] = []byte("package node; func lateRegistry(s *Service){ _ = s.beginRegistryPublication }")
		if len(registryPublicationSourceErrors(changed)) == 0 {
			t.Fatal("registry late method-value alias accepted")
		}
	})
}
