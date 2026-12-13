package service

import (
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
)

// The router relays the end of a contact's mark to the bus, once per ring.
func TestRouterRelaysTheEndOfAClassicMark(t *testing.T) {
	t.Parallel()
	g := newGatedClient(t)
	bus := ebus.New()
	ended := make(chan domain.PeerIdentity, 4)
	bus.Subscribe(ebus.TopicContactClassicMarkEnded, func(peer domain.PeerIdentity) { ended <- peer })
	r := newRouterForTest(t, g.client, DMRouterOpts{EventBus: bus})
	r.Start()
	t.Cleanup(func() {
		r.StopLoops(2 * time.Second)
		r.ShutdownDrain(2 * time.Second)
	})

	g.client.classicMarkEnded.ring(g.peer())
	select {
	case peer := <-ended:
		if peer != g.peer() {
			t.Fatalf("ended for %s, want %s", peer, g.peer())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the end of the mark never reached the bus")
	}
}
