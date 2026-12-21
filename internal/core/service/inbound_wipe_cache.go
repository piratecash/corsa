package service

import (
	"crypto/sha256"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

// Reserve in-flight requests and avoid repeating cleanup for recent ACKs.
// Expiry and eviction only force another lookup of the durable fingerprint.
const (
	inboundWipeLimit = 4096
	inboundWipeTTL   = 24 * time.Hour
)

type inboundWipeCache struct {
	mu      sync.Mutex
	entries map[[sha256.Size]byte]inboundWipe
}

type inboundWipe struct {
	until   time.Time // nonzero once the database transaction committed
	busy    bool
	settled bool // withdrawal and checkpoint also completed
}

// Peer identities have fixed width. Do not retain arbitrary-length IDs
// supplied by the other endpoint.
func inboundWipeKey(peer domain.PeerIdentity, id domain.ConversationDeleteRequestID) [sha256.Size]byte {
	return sha256.Sum256(append(peer[:], string(id)...))
}

// Reserve before reading the thread. The removal gate excludes writers,
// but deliberately allows concurrent removals. Never hold this mutex while
// accessing the store, invoking callbacks or waiting for the gate.
func (c *inboundWipeCache) begin(key [sha256.Size]byte, now time.Time) (inboundWipe, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[[sha256.Size]byte]inboundWipe)
	}
	state, exists := c.entries[key]
	if state.busy {
		return inboundWipe{}, false
	}
	if !exists && len(c.entries) >= inboundWipeLimit {
		var oldest [sha256.Size]byte
		var expiry time.Time
		for k, v := range c.entries {
			if !v.busy && (expiry.IsZero() || v.until.Before(expiry)) {
				oldest, expiry = k, v.until
			}
		}
		if expiry.IsZero() {
			return inboundWipe{}, false
		}
		delete(c.entries, oldest)
	}
	if !now.Before(state.until) {
		state = inboundWipe{}
	}
	state.busy = true
	c.entries[key] = state
	return state, true
}

func (c *inboundWipeCache) finish(key [sha256.Size]byte, state inboundWipe) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if state.until.IsZero() {
		delete(c.entries, key) // failed before commit, allow a full retry
		return
	}
	state.busy = false
	c.entries[key] = state
}

func (c *inboundWipeCache) reap(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.entries {
		if !v.busy && !now.Before(v.until) {
			delete(c.entries, k)
		}
	}
}
