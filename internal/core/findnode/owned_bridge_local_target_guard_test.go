package findnode

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// Limit local target operations to the owning files.
func ownedLocalTargetSourceErrors(sources map[string][]byte) []string {
	allowedFiles := map[string]bool{
		"owned_bridge.go":                     true,
		"owned_bridge_answer.go":              true,
		"owned_bridge_forward_answer.go":      true,
		"owned_bridge_local_target.go":        true,
		"owned_bridge_local_target_stage.go":  true,
		"owned_bridge_local_target_timing.go": true,
		"owned_resources.go":                  true,
		"signing.go":                          true,
		"target.go":                           true,
		"target_owner.go":                     true,
	}
	var failures []string
	closed := map[string]bool{"OwnedRelayEndpointClock": true, "OwnedRelayEndpointClockUnknown": true, "OwnedRelayEndpointClockFixture": true, "OwnedRelayEndpointClockRuntime": true, "OwnedRelayWriteOutcome": true, "OwnedRelayWriteUnreported": true, "OwnedRelayWriteReportedOK": true, "OwnedRelayWriteReportedFailed": true, "OwnedRelayEndpointObservation": true, "RelayEndpointObservation": true, "OwnedTargetEndpointClock": true, "OwnedTargetEndpointClockUnknown": true, "OwnedTargetEndpointClockFixture": true, "OwnedTargetEndpointClockRuntime": true, "OwnedTargetEndpointObservation": true, "TargetEndpointObservation": true, "ownedRelayEndpointObservation": true, "relayEndpointObservation": true, "ownedAnswerWriteObservation": true, "ownedAnswerWriteUnreported": true, "ownedAnswerWriteReportedOK": true, "ownedAnswerWriteReportedFailed": true, "OwnedTargetTimingProfile": true, "OwnedTargetTimingRefusal": true, "ownedTargetServiceWindow": true, "startBoundary": true, "readyBoundary": true, "NewLocalTargetWithTiming": true, "newLocalTarget": true, "OwnedLocalTarget": true, "ownedLocalTargetState": true, "OwnedLocalSignWork": true, "OwnedLocalSignPermit": true, "ownedLocalSignState": true, "OwnedAnswerWork": true, "ownedAnswerState": true, "OwnedQueuedAnswer": true, "OwnedAnswerPermit": true, "mintOwnedAnswerWork": true, "ownedAnswerReady": true, "ownedAnswerPreparing": true, "ownedAnswerQueued": true, "ownedAnswerTaking": true, "ownedAnswerStarted": true, "ownedAnswerDone": true, "ownedAnswerCancelled": true, "OwnedLocalResult": true, "ownedLocalEntryInstall": true, "ownedLocalAdmissionStage": true, "localTarget": true, "ownedLocalSignReady": true, "ownedLocalSignTaking": true, "ownedLocalSignConsumed": true, "ownedLocalSignCompleting": true, "ownedLocalSignDone": true, "ownedLocalSignCancelled": true, "NewLocalTarget": true, "ReserveReceived": true, "stageOwnedLocalAdmissionLocked": true, "ownedLocalOriginal": true, "cancelOwnedLocalOriginal": true, "drainOwnedLocalAliasesLocked": true, "consumeSourceLocked": true, "prepareConsumptionLocked": true, "consumeActualSourceLocked": true}
	for path, raw := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), path, raw, 0)
		if err != nil {
			return append(failures, "owned local Source parse")
		}
		allowed := allowedFiles[path]
		ast.Inspect(file, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && closed[id.Name] && !allowed {
				failures = append(failures, "owned local authority escaped exact Source: "+path+":"+id.Name)
			}
			return true
		})
	}
	return failures
}
func TestOwnedLocalTargetClosedSource(t *testing.T) {
	if failures := ownedLocalTargetSourceErrors(preparedSessionSources(t)); len(failures) != 0 {
		t.Fatal(failures)
	}
}
func TestOwnedLocalTargetSourceControls(t *testing.T) {
	sources := preparedSessionSources(t)
	sources["owned_local_escape.go"] = []byte("package findnode\nvar escapedOwnedLocal *ownedLocalSignState\n")
	if len(ownedLocalTargetSourceErrors(sources)) == 0 {
		t.Fatal("owned local OTHERFILE authority escaped")
	}
}
