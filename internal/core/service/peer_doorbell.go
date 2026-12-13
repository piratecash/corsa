package service

import (
	"sync"

	"github.com/piratecash/corsa/internal/core/domain"
)

// peer_doorbell.go is how a part of the client built before the router
// tells the router's loop that something happened to a contact, without a
// call back into the router. The client rings two of them:
//
//   - the queue of messages held for their recipients' layer keys: a
//     recipient's queue may move now — a message was held for it (by
//     DMCrypto, whatever entry sent it: the composer, the RPC, the SDK, the
//     file-transfer bridge, a recovery re-send), or the user marked the
//     contact "classic until it has keys", which lets the held ones go;
//   - the end of the user's mark "classic until it has keys": the first
//     record listing the contact's key ended it, and the author is told.
//
// The bell is created by the client before both sides and handed to each.
//
// Ownership: mu guards due. It is a leaf lock, held for a map operation
// only. The set is bounded by the client's contacts.

// peerDoorbell is one doorbell between the client and the router's loop.
type peerDoorbell struct {
	// rung is a one-slot doorbell: a ring never blocks, and one pending
	// ring covers any number of them.
	rung chan struct{}

	mu  sync.Mutex
	due map[domain.PeerIdentity]struct{}
}

func newPeerDoorbell() *peerDoorbell {
	return &peerDoorbell{rung: make(chan struct{}, 1), due: make(map[domain.PeerIdentity]struct{})}
}

// ring says peer's queue may move now. Without a bell — a client built
// without the queue — nothing is told, and the queue's pass over the store
// finds the message.
func (b *peerDoorbell) ring(peer domain.PeerIdentity) {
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
func (b *peerDoorbell) takeDue() []domain.PeerIdentity {
	b.mu.Lock()
	defer b.mu.Unlock()
	peers := make([]domain.PeerIdentity, 0, len(b.due))
	for peer := range b.due {
		peers = append(peers, peer)
	}
	clear(b.due)
	return peers
}
