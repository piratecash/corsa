package service

import (
	"sync"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_pending_queue_bell.go is how the client tells the queue of messages
// held for their recipients' layer keys that a recipient's queue may move
// now: a message was held for it — by DMCrypto, whatever entry sent it: the
// composer, the RPC, the SDK, the file-transfer bridge, a recovery re-send —
// or the user marked the contact "classic until it has keys", which lets the
// held ones go. The queue belongs to the router, built after the client;
// the bell is created by the client before both and handed to each.
//
// Ownership: mu guards due. It is a leaf lock, held for a map operation
// only. The set is bounded by the client's contacts: only a contact has a
// queue.

// pendingQueueBell is the doorbell between the client and the queue.
type pendingQueueBell struct {
	// rung is a one-slot doorbell: a ring never blocks, and one pending
	// ring covers any number of them.
	rung chan struct{}

	mu  sync.Mutex
	due map[domain.PeerIdentity]struct{}
}

func newPendingQueueBell() *pendingQueueBell {
	return &pendingQueueBell{rung: make(chan struct{}, 1), due: make(map[domain.PeerIdentity]struct{})}
}

// ring says peer's queue may move now. Without a bell — a client built
// without the queue — nothing is told, and the queue's pass over the store
// finds the message.
func (b *pendingQueueBell) ring(peer domain.PeerIdentity) {
	if b == nil || peer.IsZero() {
		return
	}
	b.mu.Lock()
	b.due[peer] = struct{}{}
	b.mu.Unlock()
	select {
	case b.rung <- struct{}{}:
	default:
	}
}

// takeDue returns the recipients rung for since the last take.
func (b *pendingQueueBell) takeDue() []domain.PeerIdentity {
	b.mu.Lock()
	defer b.mu.Unlock()
	peers := make([]domain.PeerIdentity, 0, len(b.due))
	for peer := range b.due {
		peers = append(peers, peer)
	}
	clear(b.due)
	return peers
}
