package service

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// A resolution that found no key channel is remembered for as long as the
// pause after it lasts: the author is told why the message waits, and a
// later resolution that reached the node replaces the answer.
func TestLookupRemembersAMissingKeyChannelForItsPause(t *testing.T) {
	t.Parallel()
	lookups := newLayerLookups()
	t.Cleanup(func() { lookups.stop(time.Second) })
	peer := domain.PeerIdentityFromWire("1122334455667788112233445566778811223344")
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	answer := func(lookupErr error) layerLookupRun {
		return func(context.Context) (contactLayerRefresh, error) {
			return contactLayerRefresh{lookup: lookupErr}, nil
		}
	}

	if _, finished := lookups.await(context.Background(), peer, clock, answer(node.ErrLayerKeyChannelUnavailable)); !finished {
		t.Fatal("the resolution did not finish")
	}
	if !lookups.keyChannelUnavailable(peer, now) {
		t.Fatal("a resolution without a key channel was not remembered")
	}
	if lookups.keyChannelUnavailable(peer, now.Add(layerLookupPause)) {
		t.Fatal("the answer outlived its pause")
	}

	lookups.liftPause(peer)
	if _, finished := lookups.await(context.Background(), peer, clock, answer(node.ErrLayerKeyRecordUnknown)); !finished {
		t.Fatal("the second resolution did not finish")
	}
	if lookups.keyChannelUnavailable(peer, now) {
		t.Fatal("a resolution that reached the node still reads as without a channel")
	}
}
