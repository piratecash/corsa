package node

import (
	"context"
	"encoding/hex"
	"sync/atomic"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/directmsg"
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
	nodes, keys, ids := dhtTestChain(t, nil, 0, true)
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
func blockD5Circuits(t *testing.T, a *Service, target domain.PeerIdentity) func() {
	t.Helper()
	hop := a.d2Select(domain.PeerIdentity{}, target, domain.PeerIdentity{}, true)
	var blocked []*d4Path
	for i := byte(1); i <= 2; i++ {
		p := &d4Path{down: hop.link.core}
		p.request.Challenge[0] = i
		if p.down == nil || !a.d4Reserve(p) {
			t.Fatal("could not occupy origin circuit")
		}
		blocked = append(blocked, p)
	}
	return func() {
		for _, path := range blocked {
			path.timer.Stop()
			a.localD2.delivery.remove(hex.EncodeToString(path.request.Challenge[:]), path)
		}
	}
}

func TestD5PrimaryDM(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "DHT"
		if blocked {
			name = "DHT_busy_with_live_mesh"
		}
		t.Run(name, func(t *testing.T) {
			nodes, keys, ids := d5Chain(t)
			a, target := nodes[0], nodes[3]
			var unblock func()
			if blocked {
				unblock = blockD5Circuits(t, a, ids[3])
			}
			id, err := protocol.NewMessageID()
			if err != nil {
				t.Fatal(err)
			}
			msg := incomingMessage{ID: id, Topic: "dm", Sender: a.Address(), Recipient: target.Address(), Flag: protocol.MessageFlagImmutable, CreatedAt: time.Now().UTC().Truncate(time.Second), Body: sealDMBody(t, keys[0], keys[3].Address, identity.BoxPublicKeyBase64(keys[3].BoxPublicKey))}
			if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
				t.Fatalf("send: %v %s", ok, code)
			}
			if blocked {
				a.deliveryMu.RLock()
				row := a.awaitingDelivered[a.ownMessageIdentity(id, target.Address())]
				held := row != nil && row.Hold == holdUnreachable && row.Attempts == 0 && row.waitingD4
				a.deliveryMu.RUnlock()
				if !held || a.router.(*d5MeshProbe).calls.Load() != 0 || a.DHTStats().LookupSuccesses != 0 || len(a.fetchInboxFrame("dm", target.Address()).Messages) != 0 {
					t.Fatal("DHT congestion leaked a queued DM to mesh or consumed a ticket")
				}
				unblock()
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
			if calls := a.router.(*d5MeshProbe).calls.Load(); tickets != 1 || calls != 0 {
				t.Fatalf("tickets at T=%d mesh dispatches at A=%d", tickets, calls)
			}
			waitFor(t, 5*time.Second, "receipt for local DM", func() bool {
				a.deliveryMu.RLock()
				defer a.deliveryMu.RUnlock()
				return a.awaitingDelivered[a.ownMessageIdentity(id, target.Address())] == nil
			})
			stats := a.DHTStats()
			if stats.LookupSuccesses != 1 || stats.LookupFailures != 0 || stats.RouteEntries == 0 ||
				stats.DeliveredUnknown != 0 || stats.DeliveredDHT != 1 || stats.DeliveredMesh != 0 ||
				stats.DHTDeliveryShare != 1 || stats.MeshFallbacks != 0 {
				t.Fatalf("blocked=%t, stats=%+v", blocked, stats)
			}
		})
	}
}

func TestD5PrimaryKey(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		name := "DHT"
		if blocked {
			name = "blocked_then_retried"
		}
		t.Run(name, func(t *testing.T) {
			nodes, _, ids := d5Chain(t)
			a, target := nodes[0], nodes[3]
			var release func()
			if blocked {
				release = blockD5Circuits(t, a, ids[3])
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
			if blocked {
				if err != ErrLayerKeyNotReceived || result.Key.Present() || result.LiveAnswer().Valid() {
					t.Fatalf("busy D4 used mesh keys: %v", err)
				}
				if stats := a.DHTStats(); stats.LookupSuccesses != 0 || stats.LookupFailures != 0 {
					t.Fatalf("busy D4 spent a key lookup: %+v", stats)
				}
				release()
				result, err = a.EnsureLayerKey(ctx, req)
			}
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

func exhaustD5LookupBudget(s *Service) {
	d := s.localD2
	d.mu.Lock()
	defer d.mu.Unlock()
	for range d.starts {
		d.recordStart(time.Now(), nil)
	}
}

func TestD5PrimaryReplyWithExhaustedLookupBudget(t *testing.T) {
	nodes, keys, ids := d5Chain(t)
	a, target := nodes[0], nodes[3]
	addLocalContact(t, a, keys[3])
	addLocalContact(t, target, keys[0])
	exhaustD5LookupBudget(a)
	exhaustD5LookupBudget(target)
	if !a.d4ReadyForRetry(ids[3].String()) {
		t.Fatal("a reply with a working mesh route would stay parked")
	}
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	body, err := directmsg.EncryptForMessageWithSignedReceipts(keys[0],
		domain.DMRecipient{Address: ids[3], BoxKeyBase64: identity.BoxPublicKeyBase64(keys[3].BoxPublicKey)},
		domain.OutgoingDM{Body: "reply", CreatedAt: domain.TimeOf(at)}, "dm", string(id), true)
	if err != nil {
		t.Fatal(err)
	}
	msg := incomingMessage{
		ID: id, Topic: "dm", Sender: a.Address(), Recipient: target.Address(),
		Flag: protocol.MessageFlagImmutable, CreatedAt: at, Body: body,
	}
	if ok, _, code := a.storeIncomingMessage(t.Context(), msg, true); !ok || code != "" {
		t.Fatalf("send: %v %s", ok, code)
	}
	waitFor(t, 5*time.Second, "reply over mesh", func() bool {
		target.gossipMu.RLock()
		defer target.gossipMu.RUnlock()
		return len(target.topics["dm"]) == 1 && target.topics["dm"][0].ID == id
	})
	waitFor(t, 5*time.Second, "signed receipt over mesh", func() bool {
		a.deliveryMu.RLock()
		defer a.deliveryMu.RUnlock()
		return a.awaitingDelivered[a.ownMessageIdentity(id, target.Address())] == nil
	})
	if calls := a.router.(*d5MeshProbe).calls.Load(); calls != 1 || a.DHTStats().MeshFallbacks != 1 {
		t.Fatalf("mesh dispatch count=%d, stats=%+v", calls, a.DHTStats())
	}
}

func TestD5PrimaryPinnedKeyWithExhaustedLookupBudget(t *testing.T) {
	nodes, _, ids := d5Chain(t)
	a, target := nodes[0], nodes[3]
	record, body := target.SelfIdentityRecord()
	if _, err := a.importVerifiedIdentityRecord(a.LayerNetwork(), record, body); err != nil {
		t.Fatal(err)
	}
	key, err := target.OwnLayerKey()
	if err != nil {
		t.Fatal(err)
	}
	pin := announcementOf(key)
	waitFor(t, 6*time.Second, "mesh key material and target proof", func() bool {
		return datagramReachableNow(t, a, ids[3], domain.DTypeGetIdentity) && datagramReachableNow(t, a, ids[3], domain.DTypeKeyMaterial)
	})
	exhaustD5LookupBudget(a)
	result, err := a.EnsureLayerKey(t.Context(), layerKeyRequestFor(t, ids[3], domain.Some(pin)))
	got, ok := result.Key.Get()
	if err != nil || !ok || !pin.Names(got) || result.LiveAnswer().Valid() {
		t.Fatalf("pinned key present=%v live=%v err=%v", ok, result.LiveAnswer().Valid(), err)
	}
	pin.KID[0] ^= 1
	result, err = a.EnsureLayerKey(t.Context(), layerKeyRequestFor(t, ids[3], domain.Some(pin)))
	if err != ErrLayerKeyNotReceived || result.Key.Present() {
		t.Fatalf("conflicting pin accepted: %v", err)
	}
}

func TestD5PrimaryDHTRoles(t *testing.T) {
	for _, role := range []string{"light", "xor"} {
		t.Run(role, func(t *testing.T) {
			cfg, id := readyTestInputs(t)
			if role == "light" {
				cfg.Type = domain.NodeTypeClient
			}
			s, err := NewDHTService(cfg, id, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			_, stop := startTestService(t, ctx, cancel, s)
			t.Cleanup(stop)
			if !s.dhtPrimary() {
				t.Fatalf("DHT unavailable for %s", role)
			}
			target := domain.PeerIdentityFromWire(mustGenerateIdentity(t).Address)
			if stats := s.DHTStats(); stats.Role != role || stats.XORNeighbors != 0 || stats.LookupFailures != 0 || stats.DHTDeliveryShare != 0 {
				t.Fatalf("initial stats: %+v", stats)
			}
			if _, err := s.LookupLocalD2(t.Context(), target); err == nil {
				t.Fatal("lookup succeeded without neighbors")
			}
			if stats := s.DHTStats(); stats.LookupFailures != 1 || stats.LookupSuccesses != 0 || stats.BytesSent != 0 {
				t.Fatalf("failed lookup: %+v", stats)
			}
			env := protocol.Envelope{Topic: "dm", Sender: s.Address(), Recipient: target.String()}
			if !s.d4Eligible(env) {
				t.Fatalf("unexpected DM route for %s", role)
			}
			env.Topic = protocol.TopicControlDM
			if s.d4Eligible(env) {
				t.Fatal("control frames cannot open a DHT circuit")
			}
			if s.presenceRouteStateFor(target) != presenceRouteUnknown {
				t.Fatal("a missing mesh route cannot prove a DHT peer offline")
			}
		})
	}
}

func TestDHTStatsMixedRetries(t *testing.T) {
	s := newInitMapsTestService(t, mustGenerateIdentity(t))
	for _, path := range []dmPaths{dmViaMesh, dmViaDHT, dmViaDHT, dmViaDHT | dmViaMesh, 0, dmViaDatagram, dmViaDatagram | dmViaDHT, dmViaDatagram | dmViaUncertain} {
		s.dht.delivered(path)
	}
	stats := s.DHTStats()
	if stats.DeliveredDatagram != 1 || stats.DeliveredUnknown != 4 || stats.DeliveredMesh != 1 || stats.DeliveredDHT != 2 || stats.DHTDeliveryShare != 2.0/3 {
		t.Fatalf("mixed and unobserved retries must be excluded from the share: %+v", stats)
	}
}
