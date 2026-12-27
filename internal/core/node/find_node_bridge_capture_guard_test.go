package node

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"
)

// Track the methods that can observe or publish a bridge snapshot.
func ownedNodeObservationSites() map[string]bool {
	return map[string]bool{
		"find_node_bridge_capture.go:sealOwnedFindNodeObservation":                 true,
		"find_node_bridge_construction.go:newFindNodeBridgeCandidateService":       true,
		"find_node_bridge_construction.go:prepareFindNodeBridgeConstruction":       true,
		"find_node_bridge_capture.go:captureOwnedFindNodeCut":                      true,
		"peer_state_degree_statistic.go:validDegreeStatisticKey":                   true,
		"find_node_bridge_construction.go:newFindNodeOwnedCaptureCandidateService": true,
		"find_node_bridge_construction.go:prepareFindNodeOwnedCaptureConstruction": true,
		"find_node_bridge_construction.go:claim":                                   true,
		"service.go:newServiceWithConstruction":                                    true,
		"find_node_bridge_capture.go:captureOwnedFindNodeObservation":              true,
		"find_node_degree_bridge.go:captureBridgeDegreeProjection":                 true,
		"find_node_degree_bridge.go:ownedDegreeProjectionFrontier":                 true,
		"peer_state_owned_degree_statistic.go:projectOwnedDegreeStatisticLocked":   true,
		"peer_state_owned_degree_statistic.go:projectOwnedDegreeBasisLocked":       true,
	}
}
func ownedNodeObservationSourceErrors(sources map[string][]byte) []string {
	if !qualifiedD1MembershipSource(sources["find_node_membership_checkpoint.go"]) {
		return []string{"membership build tag changed"}
	}
	if !qualifiedD1DiagnosticSource(sources["find_node_resource_diagnostic.go"]) {
		return []string{"diagnostic build tag changed"}
	}
	var failures []string
	expected := map[string]map[string]int{
		"newFindNodeOwnedCaptureCandidateService": {},
		"prepareFindNodeOwnedCaptureConstruction": {"find_node_bridge_construction.go:newFindNodeOwnedCaptureCandidateService": 1, "find_node_bridge_construction.go:prepareFindNodeBridgeConstruction": 1, "find_node_owned_round_loop.go:prepareFindNodeOwnedRoundConstruction": 1},
		"captureOwnedFindNodeObservation":         {"find_node_bridge_capture.go:captureOwnedFindNodeCut": 1, "find_node_owned_receive.go:dispatchOwnedFindNodeReceive": 1},
		"Seal":                                    {"find_node_bridge_capture.go:sealOwnedFindNodeObservation": 1, "dm_control_send.go:buildFrame": 1},
		"NewDormantIntake":                        {"find_node_bridge_construction.go:prepareFindNodeBridgeConstruction": 1},
		"NewDormantFixtureIntake":                 {},
		"newFindNodeBridgeCandidateService":       {},
		"prepareFindNodeBridgeConstruction":       {"find_node_bridge_construction.go:newFindNodeBridgeCandidateService": 1},
		"captureOwnedFindNodeCut":                 {"find_node_owned_round_loop.go:driveOwnedFindNodeRound": 1},
		"findNodeBridgeProfile":                   {"find_node_owned_local_target.go:newFindNodeOwnedLocalTargetCandidateService": 1, "find_node_owned_local_target.go:prepareFindNodeOwnedLocalTargetConstruction": 1, "find_node_owned_round_loop.go:newFindNodeOwnedRoundCandidateService": 1, "find_node_owned_round_loop.go:prepareFindNodeOwnedRoundConstruction": 1, "find_node_bridge_construction.go:<package>": 1, "find_node_bridge_construction.go:newFindNodeBridgeCandidateService": 1, "find_node_bridge_construction.go:prepareFindNodeBridgeConstruction": 1},
		"captureBridgeDegreeProjection":           {"find_node_bridge_capture.go:captureOwnedFindNodeObservation": 1},
		"ownedDegreeProjectionFrontier":           {"find_node_degree_bridge.go:captureBridgeDegreeProjection": 1},
		"projectOwnedDegreeBasisLocked":           {"peer_state_owned_degree_statistic.go:projectOwnedDegreeStatisticLocked": 1, "find_node_degree_bridge.go:captureBridgeDegreeProjection": 1},
		"findNodeOwnedCaptureProfile":             {"find_node_bridge_construction.go:<package>": 1, "find_node_bridge_capture.go:<package>": 1, "find_node_bridge_construction.go:newFindNodeOwnedCaptureCandidateService": 1, "find_node_bridge_construction.go:prepareFindNodeOwnedCaptureConstruction": 1},
		"findNodeBridgeCaptureContext":            {"find_node_owned_receive.go:<package>": 2, "find_node_bridge_capture.go:<package>": 2, "find_node_bridge_construction.go:<package>": 1, "find_node_bridge_construction.go:prepareFindNodeOwnedCaptureConstruction": 1, "service.go:<package>": 1, "service.go:newServiceWithConstruction": 1},
		"findNodeOwnedObservation":                {"find_node_owned_local_target.go:dispatchOwnedFindNodeLocalTarget": 1, "find_node_bridge_capture.go:sealOwnedFindNodeObservation": 1, "find_node_bridge_capture.go:<package>": 1, "find_node_bridge_capture.go:captureOwnedFindNodeObservation": 10},
		"bridgeDegreeProjection":                  {"find_node_degree_bridge.go:<package>": 1, "find_node_bridge_capture.go:<package>": 1, "find_node_degree_bridge.go:captureBridgeDegreeProjection": 8},
	}
	functions := map[string]bool{"Seal": true, "NewDormantIntake": true, "NewDormantFixtureIntake": true, "newFindNodeBridgeCandidateService": true, "prepareFindNodeBridgeConstruction": true, "captureOwnedFindNodeCut": true, "newFindNodeOwnedCaptureCandidateService": true, "prepareFindNodeOwnedCaptureConstruction": true, "captureOwnedFindNodeObservation": true, "captureBridgeDegreeProjection": true, "ownedDegreeProjectionFrontier": true, "projectOwnedDegreeBasisLocked": true}
	// Exact private Ready constructor sites; all existing closures stay strict.
	expected["findNodeBridgeCaptureContext"]["find_node_ready_construction.go:<package>"] = 1
	expected["prepareFindNodeOwnedCaptureConstruction"]["find_node_ready_construction.go:prepareFindNodeReadyConstruction"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_construction.go:prepareFindNodeReadyConstruction"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_construction.go:newFindNodeReadyCandidateService"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_construction.go:newFindNodeReadyLoadedInboundCandidateService"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_construction.go:newFindNodeReadyLoadedContactReconciliationCandidateService"] = 1
	expected["findNodeBridgeProfile"]["identity_pin_own_dm_runtime.go:NewInactiveOwnDMRuntimeCandidate"] = 1
	expected["findNodeOwnedCaptureProfile"]["identity_pin_own_dm_runtime.go:NewInactiveOwnDMRuntimeCandidate"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_target_timing.go:newFindNodeReadyTimedLoadedInboundCandidateService"] = 1
	expected["findNodeBridgeProfile"]["find_node_ready_target_timing.go:prepareFindNodeReadyTimedTestConstruction"] = 1
	expected["findNodeBridgeProfile"]["find_node_resource_diagnostic.go:NewD1FindNodeResourceDiagnostic"] = 1
	expected["findNodeOwnedCaptureProfile"]["find_node_resource_diagnostic.go:NewD1FindNodeResourceDiagnostic"] = 1
	expected["findNodeBridgeCaptureContext"]["find_node_resource_diagnostic.go:<package>"] = 2
	expected["findNodeBridgeProfile"]["find_node_ready_construction.go:prepareFindNodeReadyRole"] = 1
	expected["findNodeOwnedCaptureProfile"]["find_node_ready_construction.go:prepareFindNodeReadyRole"] = 1
	actual := map[string]map[string]int{}
	for name := range expected {
		actual[name] = map[string]int{}
	}
	wantSites := ownedNodeObservationSites()
	gotSites := map[string]bool{}
	shapes := map[string]string{
		"findNodeBridgeProfile":        "findNodeBridgeProfilestruct{LocalRolefindNodeLocalRoleCapturefindNodeOwnedCaptureProfileIntakefindnode.DormantIntakeProfile}",
		"findNodeOwnedCaptureProfile":  "findNodeOwnedCaptureProfilestruct{DegreedegreeProfilePriorityfindNodePriorityProfile}",
		"findNodeBridgeCaptureContext": "findNodeBridgeCaptureContextstruct{terminal*findNodeBridgeTerminalobserverfindnodebridge.Observerconsumerfindnodebridge.ConsumerpriorityfindNodePriorityProfileintakefindnode.DormantIntakesinkfindnode.ObservationSinkroundLoop*ownedFindNodeRoundLooplocalTargetfindnode.OwnedLocalTargetlocalLoop*ownedFindNodeLocalLoop}",
		"findNodeOwnedObservation":     "findNodeOwnedObservationstruct{owner*findNodeBridgeCaptureContextstampfindnodebridge.CaptureStampfactsownedFindNodeRawFactsdegreebridgeDegreeProjection}",
		"bridgeDegreeProjection":       "bridgeDegreeProjectionstruct{atfindnodebridge.OwnedInstantoutgoing,incoming,windowintdegreeValidBeforefindnodebridge.OwnedBoundary}",
	}
	gotShapes := map[string]string{}
	minted := map[string]int{}
	fieldRefs := map[string]int{}
	pairRefs := map[string]int{}
	for path, raw := range sources {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, raw, 0)
		if err != nil {
			return []string{"Node observation production parse"}
		}
		for _, decl := range file.Decls {
			site := path + ":<package>"
			var declaration *ast.Ident
			if fn, ok := decl.(*ast.FuncDecl); ok {
				site = path + ":" + fn.Name.Name
				declaration = fn.Name
				if wantSites[site] && fn.Body != nil {
					if _, duplicate := gotSites[site]; duplicate {
						failures = append(failures, "duplicate Node observation body")
					}
					gotSites[site] = true
				}
			}
			callees := map[ast.Node]bool{}
			ast.Inspect(decl, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					callees[call.Fun] = true
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						callees[sel.Sel] = true
					}
				}
				return true
			})
			ast.Inspect(decl, func(node ast.Node) bool {
				if id, ok := node.(*ast.Ident); ok {
					if sites, watched := actual[id.Name]; watched && id != declaration {
						sites[site]++
						if functions[id.Name] && !callees[id] {
							failures = append(failures, "Node observation function value escape")
						}
					}
				}
				if typ, ok := node.(*ast.TypeSpec); ok {
					if _, watched := shapes[typ.Name.Name]; watched {
						if _, duplicate := gotShapes[typ.Name.Name]; duplicate {
							failures = append(failures, "duplicate Node observation type")
						}
						start, end := fset.Position(typ.Pos()).Offset, fset.Position(typ.End()).Offset
						gotShapes[typ.Name.Name] = strings.Join(strings.Fields(string(raw[start:end])), "")
					}
				}
				if sel, ok := node.(*ast.SelectorExpr); ok && (sel.Sel.Name == "intake" || sel.Sel.Name == "sink") {
					pairRefs[site+":"+sel.Sel.Name]++
				}
				if sel, ok := node.(*ast.SelectorExpr); ok && sel.Sel.Name == "bridgeCapture" {
					fieldRefs[site]++
				}
				if call, ok := node.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "findnodebridge" && sel.Sel.Name == "NewRuntimeDomain" {
							minted[site]++
						}
					}
				}
				if assignment, ok := node.(*ast.AssignStmt); ok {
					for _, lhs := range assignment.Lhs {
						if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "bridgeCapture" {
							failures = append(failures, "Node capture late Service setter")
						}
					}
				}
				if wantSites[site] && site != "service.go:newServiceWithConstruction" {
					switch node.(type) {
					case *ast.GoStmt, *ast.SendStmt:
						failures = append(failures, "Node observation acquired worker")
					}
				}
				return true
			})
		}
	}
	if !reflect.DeepEqual(actual, expected) {
		failures = append(failures, "Node observation exact caller/type inventory changed")
	}
	if !reflect.DeepEqual(gotSites, wantSites) {
		failures = append(failures, "Node observation method set changed")
	}
	if !reflect.DeepEqual(gotShapes, shapes) {
		failures = append(failures, "Node observation private shape changed")
	}
	if !reflect.DeepEqual(pairRefs, map[string]int{"find_node_membership_checkpoint.go:CheckpointForService:intake": 1, "find_node_resource_diagnostic.go:boundTo:intake": 1, "find_node_resource_diagnostic.go:SnapshotForService:intake": 2, "find_node_ready_construction.go:prepareFindNodeReadyConstruction:intake": 1, "find_node_ready_construction.go:prepareFindNodeReadyConstruction:sink": 1, "find_node_ready_construction.go:bindings:intake": 2, "find_node_ready_construction.go:bindings:sink": 1, "find_node_resources.go:ownedFindNodeResourceView:intake": 1, "find_node_owned_local_target.go:prepareFindNodeOwnedLocalTargetConstruction:intake": 1, "find_node_owned_local_target.go:dispatchOwnedFindNodeLocalTarget:sink": 1, "find_node_bridge_construction.go:prepareFindNodeBridgeConstruction:intake": 1, "find_node_bridge_construction.go:prepareFindNodeBridgeConstruction:sink": 1, "find_node_bridge_construction.go:claim:intake": 1, "find_node_bridge_construction.go:claim:sink": 1, "find_node_bridge_capture.go:sealOwnedFindNodeObservation:sink": 2, "find_node_owned_receive.go:recordOwnedFindNodeLine:intake": 1, "find_node_owned_receive.go:recordOwnedFindNodeLine:sink": 1, "find_node_owned_receive.go:dispatchOwnedFindNodeReceive:intake": 1, "find_node_owned_receive.go:dispatchOwnedFindNodeReceive:sink": 1, "peer_management.go:readPeerSession:intake": 1, "find_node_owned_round_loop.go:prepareFindNodeOwnedRoundConstruction:intake": 1, "find_node_owned_round_loop.go:prepareFindNodeOwnedRoundConstruction:sink": 1, "find_node_owned_round_loop.go:runOwnedFindNodeRoundLoop:intake": 2, "find_node_owned_round_loop.go:driveOwnedFindNodeRound:intake": 1, "find_node_owned_answer.go:dispatchOwnedFindNodeAnswer:intake": 1, "find_node_owned_answer.go:dispatchOwnedFindNodeAnswer:sink": 1}) {
		failures = append(failures, "Node pair escaped exact original constructor/read sites")
	}
	if !reflect.DeepEqual(fieldRefs, map[string]int{"find_node_raw_admission.go:admitOwnedFindNodeRaw": 2, "find_node_resource_diagnostic.go:NewD1FindNodeResourceDiagnostic": 2, "find_node_resource_diagnostic.go:boundTo": 1, "find_node_owned_local_target.go:completeOwnedFindNodeLocalSignature": 1, "find_node_ready_construction.go:bindings": 1, "find_node_resources.go:ownedFindNodeResourceView": 1, "find_node_owned_local_target.go:dispatchOwnedFindNodeLocalTarget": 1, "find_node_owned_answer.go:dispatchOwnedFindNodeAnswer": 2, "find_node_bridge_capture.go:captureOwnedFindNodeObservation": 2, "find_node_degree_bridge.go:captureBridgeDegreeProjection": 2, "find_node_owned_receive.go:recordOwnedFindNodeReceive": 2, "find_node_owned_receive.go:takeOwnedFindNodeReceive": 2, "find_node_owned_receive.go:recordOwnedFindNodeLine": 3, "peer_management.go:readPeerSession": 2, "find_node_owned_round_loop.go:signalOwnedFindNodeRound": 3, "find_node_owned_round_loop.go:runOwnedFindNodeRoundLoop": 2, "find_node_owned_round_loop.go:driveOwnedFindNodeRound": 2}) {
		failures = append(failures, "Node context field read/alias/write escaped exact sites")
	}
	if !reflect.DeepEqual(minted, map[string]int{"find_node_bridge_construction.go:prepareFindNodeTerminalConstruction": 1, "find_node_bridge_construction.go:prepareFindNodeOwnedCaptureConstruction": 1}) {
		failures = append(failures, "Node runtime domain reminted outside original construction roots")
	}
	return failures
}
func TestOwnedNodeObservationClosedSource(t *testing.T) {
	if failures := ownedNodeObservationSourceErrors(ninN1Sources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}

// In-memory SOURCE controls only, not physical FUNCTIONAL qualification.
func TestOwnedNodeObservationSourceControls(t *testing.T) {
	for _, tc := range []struct{ name, file, before, after string }{
		{"skip-pair", "find_node_bridge_construction.go", "b.capture.intake, b.capture.sink = intake, sink", "_ = intake; _ = sink"},
		{"late-pair", "", "", ""},
		{"cut-method-value", "", "", ""},
		{"extra-caller", "", "", ""},
		{"late-context-field", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sources := ninN1Sources(t)
			switch tc.name {
			case "late-pair":
				sources["owned_pair_escape.go"] = []byte("package node\nfunc latePair(c *findNodeBridgeCaptureContext){c.sink=findnode.ObservationSink{}}\n")
			case "cut-method-value":
				sources["owned_cut_value_escape.go"] = []byte("package node\nfunc escapeCut(s *Service){_=s.captureOwnedFindNodeCut}\n")
			case "late-context-field":
				sources["owned_node_context_escape.go"] = []byte("package node\nfunc lateNodeContext(s *Service){s.bridgeCapture.priority.MaxMembers=1}\n")
			case "extra-caller":
				sources["owned_node_escape.go"] = []byte("package node\nfunc nodeObservationEscape(s *Service){_,_=s.captureOwnedFindNodeObservation(nil)}\n")
			default:
				raw := string(sources[tc.file])
				if strings.Count(raw, tc.before) != 1 {
					t.Fatal("SOURCE unique mutation anchor", tc.name)
				}
				sources[tc.file] = []byte(strings.Replace(raw, tc.before, tc.after, 1))
			}
			if failures := ownedNodeObservationSourceErrors(sources); len(failures) == 0 {
				t.Fatal("Node SOURCE control escaped closed inventory")
			}
		})
	}
}
