//go:build interop

package node

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
)

// layer_step_three_interop_test.go provides the build of the third rollout
// step of the layered direct message as an interop peer: it reads lp1.,
// answers key_material and publishes its own layer_keys, but seals every
// message it sends classic. A release of that step alone is possible, so the
// build of this step is checked against it in both directions
// (docs/protocol/layered-encryption.md, "Mixed versions"). It runs under the
// isolation of release_interop_test.go, exactly as a release does.

const (
	// layerStepThreeBuildEnv lists the corsa-node binaries of the step,
	// separated like PATH.
	layerStepThreeBuildEnv = "CORSA_INTEROP_BIN_LAYER_STEP3"
	// layerStepThreeVersion is what such a binary prints for --version: the
	// step was never released under a version of its own.
	layerStepThreeVersion = "2.7.73"
)

// layerStepThreeBuilds is every binary of CORSA_INTEROP_BIN_LAYER_STEP3; it
// skips without one, naming how to build it.
func layerStepThreeBuilds(t *testing.T) (networkFuse, []releaseUnderTest) {
	t.Helper()
	listed := filepath.SplitList(os.Getenv(layerStepThreeBuildEnv))
	var binaries []string
	for _, path := range listed {
		if strings.TrimSpace(path) != "" {
			binaries = append(binaries, path)
		}
	}
	if len(binaries) == 0 {
		t.Skip("set " + layerStepThreeBuildEnv + " to a corsa-node built from commit 9c5fe0d (git archive 9c5fe0d, go build ./cmd/corsa-node)")
	}
	fuse := requireNetworkFuse(t)
	requireHeavyRunLock(t)
	builds := make([]releaseUnderTest, 0, len(binaries))
	for _, binary := range binaries {
		if _, err := os.Stat(binary); err != nil {
			t.Fatalf("a binary of %s is not readable: %v", layerStepThreeBuildEnv, err)
		}
		build := describeRelease(t, fuse, binary, config.ProtocolVersion)
		if build.release != layerStepThreeVersion {
			t.Fatalf("step-3 binary reports %s, want %s", build.release, layerStepThreeVersion)
		}
		builds = append(builds, build)
	}
	return fuse, builds
}
