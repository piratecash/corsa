package node

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// Finite exact Source closure for two test-only retained cells. No callback,
// unbounded collector, mutable clock or new operational capability is allowed.
func automaticEndpointTraceSourceErrors(sources map[string][]byte) []string {
	allowedFiles := map[string]bool{
		"find_node_automatic_endpoint_trace_test.go": true,
		"find_node_owned_answer.go":                  true,
		"find_node_owned_local_target.go":            true,
		"service.go":                                 true,
	}
	var failures []string
	closed := map[string]bool{"ownedFindNodeEndpointTest": true, "ownedFindNodeEndpointTestSlot": true, "relayTraceClaim": true, "relayTraceReady": true, "relayTraceWork": true, "targetTraceClaim": true, "targetTraceReady": true, "targetTraceWork": true, "newOwnedAutomaticTraceService": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "automatic endpoint Source parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !allowed {
				failures = append(failures, "automatic endpoint retention escaped: "+path+":"+id.Name)
			}
			return true
		})
	}
	return failures
}
func TestOwnedAutomaticEndpointTraceClosedSource(t *testing.T) {
	if failures := automaticEndpointTraceSourceErrors(bareV2PilotSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedAutomaticEndpointTraceSourceControls(t *testing.T) {
	baseline := bareV2PilotSources(t)
	if failures := automaticEndpointTraceSourceErrors(baseline); len(failures) != 0 {
		t.Fatal("automatic endpoint baseline", failures)
	}
	for _, tc := range []struct{ name, source string }{
		{"normal-initializer", "package node\nvar traceEscape=&Service{ownedFindNodeEndpointTest:new(ownedFindNodeEndpointTestSlot)}\n"},
		{"late-setter", "package node\nfunc traceEscape(s *Service){s.ownedFindNodeEndpointTest=new(ownedFindNodeEndpointTestSlot)}\n"},
		{"field-address", "package node\nfunc traceEscape(s *Service){_= &s.ownedFindNodeEndpointTest}\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sources := map[string][]byte{}
			for name, raw := range baseline {
				sources[name] = bytes.Clone(raw)
			}
			sources["automatic_endpoint_escape.go"] = []byte(tc.source)
			if len(automaticEndpointTraceSourceErrors(sources)) == 0 {
				t.Fatal("automatic endpoint OTHERFILE escaped", tc.name)
			}
		})
	}
}
