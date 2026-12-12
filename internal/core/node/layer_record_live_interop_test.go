//go:build interop

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// layer_record_live_interop_test.go asks the last release that predates the
// layer_keys field the live question of a layer resolution: get_identity
// with a target_proof over the attempt. The release must answer it like any
// lookup — its own record, its proof — and that record, which lists no
// layer key, is the negative signal the service counts. The release runs
// under the isolation of release_interop_test.go.

// TestLayerRecordLiveAnswerOfReleasedNode: a node of this build whose only
// peer is the release resolves the release's layer. The answer comes live,
// states no key of the kind, reaches the trust store, and no key is asked
// for.
func TestLayerRecordLiveAnswerOfReleasedNode(t *testing.T) {
	fuse, releases := layeredDMReleases(t)
	for _, release := range releases {
		t.Run(release.release, func(t *testing.T) {
			address := freeAddress(t)
			old := startReleasedNode(t, fuse, release, address)
			asker := startNodeBehindRelease(t, old, address, nil)
			target := old.peerIdentity()
			waitForConditionMsg(t, 40*time.Second, "the release never became reachable for get_identity", func() bool {
				return datagramReachableNow(t, asker, target, domain.DTypeGetIdentity)
			})
			request := layerKeyRequestFor(t, target, domain.None[domain.LayerKeyAnnouncement]())

			var result domain.LayerKeyResult
			var err error
			waitForConditionMsg(t, 30*time.Second, "the release never answered the live question", func() bool {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				result, err = asker.EnsureLayerKey(ctx, request)
				return result.LiveAnswer().Valid()
			})
			if !errors.Is(err, ErrLayerKeyNotAnnounced) {
				t.Fatalf("EnsureLayerKey = %v, want ErrLayerKeyNotAnnounced", err)
			}
			record, ok := result.Record.Get()
			if !ok || record.Peer != target {
				t.Fatal("the live answer is not the release's record")
			}
			if state := record.LayerKeys.ForKind(domain.LayerKindMLKEM768).State(); state != domain.LayerKindKeysNone {
				t.Fatalf("the release's record states %s for the layer, want none", state)
			}
			if result.Key.Present() {
				t.Fatal("a key was resolved for a release that announces none")
			}
			if stored, found := asker.VerifiedRecord(keyMaterialTestNetwork, target); !found || stored.Seq != record.Seq {
				t.Fatal("the live answer did not reach the trust store")
			}
		})
	}
}
