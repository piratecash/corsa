package service

import (
	"context"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/rs/zerolog/log"
)

func (r *DMRouter) handledHeaders(headers []DMHeader) []bool {
	seen := make([]bool, len(headers))
	for i, h := range headers {
		key := headerMessageRef(h).Key()
		r.mu.RLock()
		seen[i] = r.seenMessageIDs[key].handled
		r.mu.RUnlock()
	}
	return seen
}

func (r *DMRouter) forgetPeerMessagesLocked(peer domain.PeerIdentity) {
	r.seenInvalidations.Add(1)
	addr := peer.String()
	for k, gate := range r.seenMessageIDs {
		if gate.ref.Sender == addr || gate.ref.Recipient == addr {
			delete(r.seenMessageIDs, k)
		}
	}
	if len(r.seenMessageIDs) == 0 {
		r.seenMessageIDs = make(map[string]messageGate)
	}
}

// Keep small chats free of extra metadata writes. Long-lived routers
// move settled read messages to their own chatlog rows. No age cutoff:
// offline DM delivery has no finite replay horizon.
const seenSweepBatch = 256

// lockLiveMessage returns with mu held only when the event should proceed.
// A sweep can finish while the database is being read, so recheck its
// revision. Never let a slow lookup recreate a removed contact.
func (r *DMRouter) lockLiveMessage(event protocol.LocalChangeEvent, peer domain.PeerIdentity) (apply, canAnnounce bool) {
	r.mu.Lock()
	ref := localMessageRef(event)
	if ref.ID == "" || ref.Sender == r.client.Address().String() {
		return true, true
	}
	key := ref.Key()
	for !r.seenMessageIDs[key].announced {
		rev, gen, epoch := r.seenRevision, r.peerGen[peer], r.backwardsEpoch[peer].history
		r.mu.Unlock()
		store, ok := r.chatHistory().(*chatlog.Store)
		settled := false
		var err error
		if ok {
			ctx, cancel := context.WithTimeout(r.opContext(), 2*time.Second)
			settled, err = store.AnnouncementSettled(ctx, ref)
			cancel()
			if err != nil {
				log.Warn().Err(err).Msg("dm_router: could not read notification state")
			}
		}
		r.mu.Lock()
		if r.peerGen[peer] != gen {
			r.mu.Unlock()
			return false, false
		}
		if r.seenRevision != rev || r.backwardsEpoch[peer].history != epoch {
			continue
		}
		if err != nil {
			// Still apply the UI update. An unavailable store cannot certify
			// that the sound is new.
			return true, false
		}
		if settled && !r.seenMessageIDs[key].announced {
			r.mu.Unlock()
			return false, false
		}
		break
	}
	return true, true
}

// Keep old notification decisions out of a replacement row even if a sweep
// starts after the SQL delete but before eviction from the UI. Deletions can
// overlap. Neither path holds a router lock while waiting for SQLite.
func (r *DMRouter) beginSeenDeletion() func() {
	r.seenDeletes.Add(1)
	return func() {
		r.seenInvalidations.Add(1)
		if r.seenDeletes.Add(-1) == 0 {
			// A receipt may have reached the threshold during deletion.
			r.mu.Lock()
			r.scheduleSeenSweepLocked()
			r.mu.Unlock()
		}
	}
}

func (r *DMRouter) scheduleSeenSweepLocked() {
	if r.seenCompacting || r.seenDeletes.Load() != 0 || r.seenSinceSweep < seenSweepBatch || len(r.seenMessageIDs) < seenSweepBatch || !r.beginOp() {
		return
	}
	r.seenCompacting = true
	r.seenSinceSweep = 0
	go func() {
		defer r.endOp()
		defer recoverLog("compact seen messages")
		r.compactSeen()
	}()
}

func (r *DMRouter) compactSeen() {
	start := r.seenInvalidations.Load()
	defer func() {
		r.mu.Lock()
		// If a delete interrupted our sweep, retry after the last removal
		// even when the conversation goes idle.
		if r.seenDeletes.Load() != 0 || r.seenInvalidations.Load() != start {
			r.seenSinceSweep = max(r.seenSinceSweep, seenSweepBatch)
		}
		r.seenCompacting = false
		r.scheduleSeenSweepLocked()
		r.mu.Unlock()
	}()
	store, ok := r.chatHistory().(*chatlog.Store)
	if !ok {
		return
	}
	me := r.client.Address().String()
	for {
		if r.opContext().Err() != nil {
			return
		}
		r.mu.RLock()
		generation := r.seenInvalidations.Load()
		if r.seenDeletes.Load() != 0 || len(r.seenMessageIDs) < seenSweepBatch {
			r.mu.RUnlock()
			return
		}
		var incoming, outgoing []domain.MessageRef
		cutoff := r.seenSerial
		for _, g := range r.seenMessageIDs {
			if !g.handled || !g.announced || g.ref.Topic != "dm" {
				continue
			}
			if g.ref.Sender == me {
				outgoing = append(outgoing, g.ref)
			} else if g.ref.Recipient == me {
				incoming = append(incoming, g.ref)
			}
			if len(incoming)+len(outgoing) >= 2*seenSweepBatch {
				break
			}
		}
		r.mu.RUnlock()
		// Outgoing messages cannot ring or add to the incoming badge. Only
		// startup's single header pass needs their dedup entries.
		if len(incoming) > 0 {
			ctx, cancel := context.WithTimeout(r.opContext(), 2*time.Second)
			saved, err := store.RememberAnnouncements(ctx, incoming, func() bool {
				return r.seenDeletes.Load() == 0 && r.seenInvalidations.Load() == generation
			})
			cancel()
			if err != nil {
				log.Warn().Err(err).Msg("dm_router: retaining in-memory notification state")
				return
			}
			outgoing = append(outgoing, saved...)
		}
		remaining := r.retireSeen(outgoing, cutoff)
		if len(outgoing) < seenSweepBatch || remaining < seenSweepBatch {
			return
		}
	}
}

func (r *DMRouter) retireSeen(saved []domain.MessageRef, cutoff uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ref := range saved {
		key := ref.Key()
		if gate := r.seenMessageIDs[key]; gate.serial <= cutoff && gate.handled && gate.announced {
			delete(r.seenMessageIDs, key)
		}
	}
	if len(saved) > 0 {
		r.seenRevision++
	}
	return len(r.seenMessageIDs)
}
