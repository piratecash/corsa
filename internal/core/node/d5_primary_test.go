package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Count only calls to the real mesh router for locally authored DMs.
type d5MeshProbe struct {
	Router
	calls atomic.Int32
}

func (p *d5MeshProbe) Route(e protocol.Envelope) RoutingDecision {
	if e.Topic == "dm" {
		p.calls.Add(1)
	}
	return p.Router.Route(e)
}

func d5Chain(t *testing.T) ([4]*Service, [4]*identity.Identity, [4]domain.PeerIdentity) {
	t.Helper()
	nodes, keys, ids := dhtTestChain(t, false, nil, 0, true)
	a, target := nodes[0], nodes[3]
	waitFor(t, 10*time.Second, "bidirectional mesh alongside XOR", func() bool {
		// Transit files and datagrams use published snapshots. A fresh
		// origin RIB alone does not establish a working mesh backup.
		for i, node := range nodes {
			snap := node.loadRoutingSnapshot()
			if (i != 0 && len(snap.Routes[ids[0]]) == 0) || (i != 3 && len(snap.Routes[ids[3]]) == 0) {
				return false
			}
		}
		return a.recipientHasPath(target.Address()) && target.recipientHasPath(a.Address()) &&
			a.isPeerReachable(ids[3]) && target.isPeerReachable(ids[0])
	})
	return nodes, keys, ids
}

// Occupy the two local D4 circuit slots. FIND_NODE still reaches T,
// but the origin cannot open a TLS session over the answer.
func blockD5Circuits(t *testing.T, a *Service, target domain.PeerIdentity) {
	t.Helper()
	hop := a.d2Select(domain.PeerIdentity{}, target, domain.PeerIdentity{}, true)
	for i := byte(1); i <= 2; i++ {
		p := &d4Path{down: hop.link.core}
		p.request.Challenge[0] = i
		if p.down == nil || !a.d4Reserve(p) {
			t.Fatal("could not occupy origin circuit")
		}
	}
}

func TestD5PrimaryDM(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		name := "DHT"
		if fallback {
			name = "mesh_after_ticket"
		}
		t.Run(name, func(t *testing.T) {
			nodes, keys, ids := d5Chain(t)
			a, target := nodes[0], nodes[3]
			if fallback {
				blockD5Circuits(t, a, ids[3])
			}
			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			msg := incomingMessage{ID: id, Topic: "dm", Sender: a.Address(), Recipient: target.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second), Body: sealDMBody(t, keys[0], keys[3].Address, identity.BoxPublicKeyBase64(keys[3].BoxPublicKey))}
			if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
				t.Fatalf("send: %v %s", ok, code)
			}
			waitFor(t, 10*time.Second, "message at T", func() bool {
				target.gossipMu.RLock()
				defer target.gossipMu.RUnlock()
				return len(target.topics["dm"]) == 1 && target.topics["dm"][0].ID == id
			})
			d := &target.localD2.delivery
			d.mu.Lock()
			tickets := len(d.issued)
			d.mu.Unlock()
			if calls := a.router.(*d5MeshProbe).calls.Load(); tickets != 1 || (!fallback && calls != 0) || (fallback && calls != 1) {
				t.Fatalf("tickets at T=%d mesh dispatches at A=%d", tickets, calls)
			}
			if !fallback {
				waitFor(t, 5*time.Second, "signed DHT receipt", func() bool {
					a.deliveryMu.RLock()
					defer a.deliveryMu.RUnlock()
					return a.awaitingDelivered[a.ownMessageIdentity(id, target.Address())] == nil
				})
			}
		})
	}
}

func TestD5PrimaryKey(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		name := "DHT"
		if fallback {
			name = "mesh_after_ticket"
		}
		t.Run(name, func(t *testing.T) {
			nodes, _, ids := d5Chain(t)
			a, target := nodes[0], nodes[3]
			if fallback {
				blockD5Circuits(t, a, ids[3])
			}
			waitFor(t, 6*time.Second, "mesh key material and target proof", func() bool {
				return datagramReachableNow(t, a, ids[3], domain.DTypeGetIdentity) && datagramReachableNow(t, a, ids[3], domain.DTypeKeyMaterial)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			req, err := domain.NewLayerKeyRequest(a.LayerNetwork(), ids[3], domain.LayerKindMLKEM768, domain.None[domain.LayerKeyAnnouncement]())
			if err != nil {
				t.Fatal(err)
			}
			result, err := a.EnsureLayerKey(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := result.Key.Get()
			want, err := target.OwnLayerKey()
			if err != nil || !ok || !announcementOf(want).Names(got) {
				t.Fatalf("incorrect target key: %v", err)
			}
			d := &target.localD2.delivery
			d.mu.Lock()
			defer d.mu.Unlock()
			if len(d.issued) != 1 {
				t.Fatal("did not request keys through DHT")
			}

		})
	}
}

func TestD5PrimaryRequiresXOR(t *testing.T) {
	for _, role := range []string{"off", "responder", "xor"} {
		t.Run(role, func(t *testing.T) {
			cfg, id := readyTestInputs(t)
			var s *Service
			var err error
			switch role {
			case "off":
				s = NewService(cfg, id, nil)
			case "responder":
				s, err = NewD1ResponderService(cfg, id, nil)
			case "xor":
				s, err = NewXORLookupService(cfg, id, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			_, stop := startTestService(t, ctx, cancel, s)
			t.Cleanup(stop)
			want := role == "xor"
			if s.dhtPrimary() != want {
				t.Fatalf("DHT priority for %s = %v", role, !want)
			}
			target := domain.PeerIdentityFromWire(mustGenerateIdentity(t).Address)
			env := protocol.Envelope{Topic: "dm", Sender: s.Address(), Recipient: target.String()}
			if s.d4Eligible(env) != want {
				t.Fatalf("unexpected DM route for %s", role)
			}
			env.Topic = protocol.TopicControlDM
			if s.d4Eligible(env) {
				t.Fatal("control frames cannot open a DHT circuit")
			}
			if want && s.presenceRouteStateFor(target) != presenceRouteUnknown {
				t.Fatal("a missing mesh route cannot prove a DHT peer offline")
			}
		})
	}
}
