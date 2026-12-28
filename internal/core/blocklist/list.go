// Package blocklist stores the local user's decision to ignore a Corsa identity.
// It is independent of contacts, display aliases and transport-level peer bans.
package blocklist

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/secretfile"
)

var ErrBlocked = errors.New("user is blocked")

type List struct {
	path  string
	owner domain.PeerIdentity
	write sync.Mutex
	mu    sync.RWMutex
	peers []domain.PeerIdentity // sorted, immutable after publication
}

// Open is called before the inbox starts. Only a missing file means an empty
// list. A damaged list must not silently enable incoming messages.
func Open(identityPath string, owner domain.PeerIdentity) (*List, error) {
	if identityPath == "" || owner.IsZero() {
		return nil, errors.New("blocklist requires a local identity")
	}
	l := &List{path: identityPath + "." + owner.String() + ".blocked.json", owner: owner, peers: []domain.PeerIdentity{}}
	data, err := os.ReadFile(l.path)
	if errors.Is(err, os.ErrNotExist) {
		return l, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read blocked users: %w", err)
	}
	if err := json.Unmarshal(data, &l.peers); err != nil {
		return nil, fmt.Errorf("decode blocked users: %w", err)
	}
	if l.peers == nil {
		return nil, errors.New("invalid blocked user list")
	}
	for _, peer := range l.peers {
		if peer.IsZero() || peer == owner {
			return nil, errors.New("invalid blocked user")
		}
	}
	slices.SortFunc(l.peers, domain.PeerIdentity.Compare)
	l.peers = slices.Compact(l.peers)
	return l, nil
}

// A node without a local inbox has no list.
func (l *List) snapshot() []domain.PeerIdentity {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.peers
}

func (l *List) Contains(peer domain.PeerIdentity) bool {
	_, found := slices.BinarySearchFunc(l.snapshot(), peer, domain.PeerIdentity.Compare)
	return found
}

func (l *List) Users() []domain.PeerIdentity { return slices.Clone(l.snapshot()) }

// Set serializes writers without holding up message delivery during disk I/O.
// Publish only after the private file has been atomically replaced.
func (l *List) Set(peer domain.PeerIdentity, blocked bool) error {
	if l == nil || peer.IsZero() || peer == l.owner {
		return errors.New("cannot change block for this user")
	}
	l.write.Lock()
	defer l.write.Unlock()
	current := l.snapshot()
	i, found := slices.BinarySearchFunc(current, peer, domain.PeerIdentity.Compare)
	if blocked == found {
		return nil
	}
	next := slices.Clone(current)
	if blocked {
		next = slices.Insert(next, i, peer)
	} else {
		next = slices.Delete(next, i, i+1)
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err = secretfile.WriteFile(l.path, data); err != nil {
		return fmt.Errorf("save blocked users: %w", err)
	}
	l.mu.Lock()
	l.peers = next
	l.mu.Unlock()
	return nil
}
