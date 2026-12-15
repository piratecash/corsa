package routing

import (
	"fmt"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

func TestEdgeRoutesTrimAndRefill(t *testing.T) {
	now := time.Now()
	tbl := NewTable(WithLocalOrigin(domaintest.ID("local")), WithClock(func() time.Time { return now }))
	via := domaintest.ID("via")
	contact := domaintest.ID("pinned")
	withdrawn := domaintest.ID("withdrawn")
	announce := func(id PeerIdentity) RouteUpdateStatus {
		return mustUpdate(t, tbl, transitEntry(id, via, 2, 1, now.Add(DefaultTTL)))
	}
	if _, err := tbl.AddDirectPeer(via); err != nil {
		t.Fatal(err)
	}
	announce(contact)
	announce(withdrawn)
	if !tbl.WithdrawRoute(withdrawn, via, 2) {
		t.Fatal("withdraw failed")
	}
	for i := 0; i < EdgeTransitLimit+16; i++ {
		announce(domaintest.ID(fmt.Sprintf("edge-%d", i)))
	}
	if tbl.SetEdgeRoutes(true, []PeerIdentity{contact}) || !tbl.EdgeRoutes() {
		t.Fatal("entering edge should not request resync")
	}
	if len(tbl.store.edge.slots) != EdgeTransitLimit || len(tbl.store.buckets) != EdgeTransitLimit+3 ||
		len(tbl.Lookup(contact)) == 0 || len(tbl.Lookup(via)) == 0 || orphanHealthCount(tbl) != 0 {
		t.Fatal("trim must preserve contact, direct route and withdrawal, without orphan health")
	}
	cold := domaintest.ID("new")
	if announce(cold) != RouteRejected {
		t.Fatal("unsolicited announcements should not rotate the cache")
	}
	tbl.PreferRoute(cold)
	if announce(cold) != RouteAccepted || len(tbl.Lookup(cold)) != 1 || orphanHealthCount(tbl) != 0 {
		t.Fatal("local lookup did not replace exactly one cold destination")
	}
	tbl.SetEdgeRoutes(true, nil)
	if len(tbl.store.edge.slots) != EdgeTransitLimit || len(tbl.Lookup(cold)) == 0 {
		t.Fatal("removing a pin must respect the cap and retain locally requested routes")
	}
	tbl.PreferRoute(withdrawn)
	if announce(withdrawn) != RouteRejected || len(tbl.Lookup(withdrawn)) != 0 {
		t.Fatal("stale claim bypassed withdrawal")
	}
	unseen := domaintest.ID("unseen")
	if _, state := tbl.LookupForPresence(unseen); state != RouteUnknown {
		t.Fatalf("edge miss = %v", state)
	}
	if !tbl.SetEdgeRoutes(false, nil) || tbl.SetEdgeRoutes(false, nil) {
		t.Fatal("refill must be requested once per transition")
	}
	if _, state := tbl.LookupForPresence(unseen); state != RouteUnknown {
		t.Fatalf("refill miss = %v", state)
	}
	other := domaintest.ID("other")
	if match, _ := tbl.ReconcileSyncVector(other, []DigestEntry{{Identity: unseen, MaxSeqNo: 1}}, now); match {
		t.Fatal("incomplete digest match masked missing route during refill")
	}
	if announce(unseen) != RouteAccepted {
		t.Fatal("full admission did not resume")
	}
	now = now.Add(DefaultTTL + time.Second)
	tbl.TickTTL()
	if _, state := tbl.LookupForPresence(unseen); state != RouteAbsent {
		t.Fatalf("full view after refill horizon = %v", state)
	}
	tbl.SetEdgeRoutes(true, nil)
	tbl.PreferRoute(unseen)
	now = now.Add(DefaultTTL + time.Second)
	tbl.TickTTL()
	if len(tbl.store.edge.slots) != 0 {
		t.Fatal("unused reservation retained after TTL")
	}
}
