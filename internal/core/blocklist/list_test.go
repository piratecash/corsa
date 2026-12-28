package blocklist

import (
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/domain/domaintest"
)

func TestBlockedUsersStayPrivateToOneIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity")
	owner, alice, bob := domaintest.ID("me"), domaintest.ID("alice"), domaintest.ID("bob")
	open := func(owner domain.PeerIdentity) *List {
		t.Helper()
		l, err := Open(path, owner)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	l := open(owner)
	if l.Set(owner, true) == nil || l.Set(domain.PeerIdentity{}, true) == nil {
		t.Fatal("blocked self or empty identity")
	}
	for _, peer := range []domain.PeerIdentity{bob, alice, bob} {
		if err := l.Set(peer, true); err != nil {
			t.Fatal(err)
		}
	}
	users := l.Users()
	if len(users) != 2 || !slices.IsSortedFunc(users, domain.PeerIdentity.Compare) {
		t.Fatalf("users: %v", users)
	}
	clear(users)
	if !l.Contains(alice) || !l.Contains(bob) {
		t.Fatal("caller mutated the list")
	}
	if len(open(bob).Users()) != 0 {
		t.Fatal("a different identity inherited the blocks")
	}
	l = open(owner)
	for _, peer := range []domain.PeerIdentity{bob, alice} {
		if !l.Contains(peer) {
			t.Fatal("lost block after restart")
		}
		if err := l.Set(peer, false); err != nil {
			t.Fatal(err)
		}
		l = open(owner)
		if l.Contains(peer) {
			t.Fatal("block came back after restart")
		}
	}
}

func TestBlockedUsersFailedWriteAndCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity")
	owner, peer := domaintest.ID("owner"), domaintest.ID("peer")
	l, err := Open(path, owner)
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Set(peer, true); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(l.path, []byte("null"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(path, owner); err == nil {
		t.Fatal("corrupt list silently opened")
	}
	l.path = filepath.Join(t.TempDir(), "missing", "blocks")
	if l.Set(peer, false) == nil || !l.Contains(peer) {
		t.Fatal("failed unblock published")
	}
}

func TestBlockedUsersConcurrentChanges(t *testing.T) {
	l, err := Open(filepath.Join(t.TempDir(), "identity"), domaintest.ID("owner"))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		peer := domain.PeerIdentity{byte(i + 1)}
		wg.Go(func() {
			if err := l.Set(peer, true); err != nil {
				t.Error(err)
			}
			if !l.Contains(peer) {
				t.Error("block lost")
			}
		})
	}
	wg.Wait()
	if len(l.Users()) != 8 {
		t.Fatal("concurrent update lost")
	}
}
