package routing

import (
	"maps"
	"slices"
	"time"
)

// EdgeTransitLimit bounds destinations, independently of the per-destination
// next-hop cap. Direct sessions, the local address book and withdrawal
// sequence guards have separate owners and lifetimes.
const EdgeTransitLimit = 256

type edgeRoutes struct {
	contacts map[PeerIdentity]bool
	// Only local demand changes priority. Periodic full announcements must
	// neither turn every route hot nor continually displace the same entries.
	slots map[PeerIdentity]time.Time
}

// EdgeRoutes reports the admission policy, not whether a missing path is
// evidence of absence. Coverage can still be incomplete during a refill.
func (t *Table) EdgeRoutes() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.store.edge != nil
}

// SetEdgeRoutes changes only this table. Returns true when the caller must
// request full advertisements from existing neighbors to refill the table.
func (t *Table) SetEdgeRoutes(edge bool, contacts []PeerIdentity) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.store
	if !edge {
		if s.edge == nil {
			return false
		}
		s.edge = nil
		// An accepted full frame can be just the first chunk. Allow one
		// ordinary refresh horizon before interpreting misses as departures.
		s.refillUntil = t.clock().Add(s.defaultTTL)
		return true
	}
	pins := make(map[PeerIdentity]bool, len(contacts))
	for _, id := range contacts {
		pins[id] = true
	}
	if s.edge != nil && maps.Equal(s.edge.contacts, pins) {
		return false
	}
	previous := s.edge
	s.edge = &edgeRoutes{contacts: pins, slots: make(map[PeerIdentity]time.Time)}
	s.unknownUntil = nil
	// Trim a former bridge view once. Prefer locally used paths over
	// unsolicited entries and break ties deterministically across passes.
	for id, bucket := range s.buckets {
		if pins[id] {
			continue
		}
		for _, claim := range bucket {
			if claim.Source != RouteSourceDirect && !claim.IsWithdrawn() {
				var used time.Time
				if previous != nil {
					used = previous.slots[id]
				}
				s.edge.slots[id] = used
				break
			}
		}
	}
	if len(s.edge.slots) > EdgeTransitLimit {
		ids := slices.Collect(maps.Keys(s.edge.slots))
		slices.SortFunc(ids, s.edge.compare)
		for _, id := range ids[:len(ids)-EdgeTransitLimit] {
			t.dropEdgeTransitLocked(id)
		}
	}
	return false
}

func (e *edgeRoutes) compare(a, b PeerIdentity) int {
	if c := e.slots[a].Compare(e.slots[b]); c != 0 {
		return c
	}
	return a.Compare(b)
}

// PreferRoute reserves space before sending a rate-limited local query.
// A peer cannot claim that an unsolicited response was requested.
func (t *Table) PreferRoute(id PeerIdentity) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.store.edge
	if e == nil || id.IsZero() || e.contacts[id] {
		return
	}
	if _, ok := e.slots[id]; !ok && len(e.slots) >= EdgeTransitLimit {
		var oldest PeerIdentity
		for candidate := range e.slots {
			if oldest.IsZero() || e.compare(candidate, oldest) < 0 {
				oldest = candidate
			}
		}
		t.dropEdgeTransitLocked(oldest)
	}
	e.slots[id] = t.clock()
}

// Local cache eviction must never synthesize a withdrawal, discard a direct
// session or let a delayed announcement bypass a tombstone.
func (t *Table) dropEdgeTransitLocked(id PeerIdentity) {
	s := t.store
	delete(s.edge.slots, id)
	bucket := s.buckets[id]
	keep := bucket[:0]
	for _, c := range bucket {
		if c.Source == RouteSourceDirect || c.IsWithdrawn() {
			keep = append(keep, c)
		} else {
			s.noteClaimDroppedLocked(id, c.Uplink)
		}
	}
	if len(keep) == len(bucket) {
		return
	}
	clear(bucket[len(keep):])
	if len(keep) == 0 {
		delete(s.buckets, id)
		delete(s.identityHex, id)
	} else {
		s.buckets[id] = keep
	}
	t.dirty.Store(true)
	t.markSnapDirtyLocked(id, JournalCausePeerRemove)
}

func (s *routeStore) pruneEdgeSlotsLocked(now time.Time) {
	if s.edge == nil {
		return
	}
	for id, used := range s.edge.slots {
		if now.Before(used.Add(s.defaultTTL)) {
			continue
		}
		if !slices.ContainsFunc(s.buckets[id], func(c UplinkClaim) bool {
			return c.Source != RouteSourceDirect && !c.IsWithdrawn()
		}) {
			delete(s.edge.slots, id)
		}
	}
}
