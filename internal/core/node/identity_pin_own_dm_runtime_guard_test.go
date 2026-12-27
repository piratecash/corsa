package node

import (
	"strings"
	"testing"
)

func TestOwnDMRuntimeRejectsAlternateConstructor(t *testing.T) {
	sources := ownDMProductionSources(t)
	if failures := ownDMGuardErrors(sources, ownDMClosedReferences); len(failures) != 0 {
		t.Fatal(strings.Join(failures, "\n"))
	}
	sources["sdk/escape.go"] = []byte("package sdk;func escape(){_=corsanode.NewInactiveOwnDMRuntimeCandidate}")
	if len(ownDMGuardErrors(sources, ownDMClosedReferences)) == 0 {
		t.Fatal("alternate runtime constructor escaped")
	}
}
