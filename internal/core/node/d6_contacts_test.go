package node

import (
	"context"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/datagram"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/dmcontrol"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

func TestD64IdentityResolutionWithoutMesh(t *testing.T) {
	a, _, _, _, kb := lightChainWith(t, false, nil)
	peer := domain.PeerIdentityFromWire(kb.Address)
	release := blockD5Circuits(t, a, peer)
	r := a.identityResolver
	state, err := r.StartResolution(peer, identityIntentReason{Type: identityIntentReasonUIChat})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "blocked DHT identity resolution", func() bool {
		result, found := r.StateByID(state.ResolutionID)
		return found && result.NoRoute && !result.Lifecycle.Terminal()
	})
	if a.DHTStats().LookupSuccesses != 0 || r.CurrentAttemptGen() != 0 {
		t.Fatal("blocked identity lookup spent an attempt")
	}
	release()
	waitFor(t, 8*time.Second, "authoritative DHT identity record", func() bool {
		result, found := r.StateByID(state.ResolutionID)
		return found && result.Lifecycle == domain.IdentityResolutionSucceeded &&
			result.Authority == domain.IdentityAuthorityAuthoritative &&
			result.Usable && result.DMAvailable == domain.DMAvailabilityYes && result.AnswerAttemptGen > 0
	})
	if box, known := a.knownBoxKey(kb.Address); !known || box != identity.BoxPublicKeyBase64(kb.BoxPublicKey) || a.DHTStats().LookupSuccesses != 1 {
		t.Fatal("DHT did not supply the new contact's verified box key")
	}
}

func TestD6Presence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutual bool
	}{
		{"mutual", true}, {"one_sided", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, b, ka, kb := lightChainWith(t, false, nil)
			rememberLivenessContact(t, a, kb)
			if tc.mutual {
				rememberLivenessContact(t, b, ka)
			}
			target := domain.PeerIdentityFromWire(kb.Address)
			p := a.presenceProber
			p.probeNow([]domain.PeerIdentity{target})
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			now := p.now()
			p.probeDue(ctx, now)
			if p.dhtProbeDue(now.Add(29*time.Second)) || !p.dhtProbeDue(now.Add(30*time.Second)) {
				t.Fatal("presence did not reserve exactly one lookup window")
			}
			waitFor(t, 8*time.Second, "DHT presence completed", func() bool {
				return a.DHTStats().LookupSuccesses == 1 && p.inFlightCount() == 0 && (!tc.mutual || a.PresenceSnapshot().Get(target).IsProven())
			})
			if got := a.PresenceSnapshot().Get(target); got.IsProven() != tc.mutual {
				t.Fatalf("contact proof %v, mutual=%v", got, tc.mutual)
			}
		})
	}
}

func TestD6PresenceDatagramWithoutLookupCapacity(t *testing.T) {
	nodes, keys, ids := d5Chain(t)
	a, b := nodes[0], nodes[3]
	rememberLivenessContact(t, a, keys[3])
	rememberLivenessContact(t, b, keys[0])
	waitFor(t, 6*time.Second, "bidirectional probe transport", func() bool {
		return a.meshPresenceReachable(ids[3]) && b.meshPresenceReachable(ids[0])
	})
	// A route alone must not count as a proof. A has no local FIND_NODE
	// starts left, and B has postponed background lookups for a file.
	exhaustD5LookupBudget(a)
	b.presenceProber.deferDHTForFile()
	for _, pair := range []struct {
		s      *Service
		target domain.PeerIdentity
	}{{a, ids[3]}, {b, ids[0]}} {
		if pair.s.PresenceSnapshot().Get(pair.target).IsProven() {
			t.Fatal("presence proven before asking the contact")
		}
		p := pair.s.presenceProber
		p.probeNow([]domain.PeerIdentity{pair.target})
		p.probeDue(t.Context(), p.now())
	}
	waitFor(t, 5*time.Second, "signed datagram replies", func() bool {
		return a.PresenceSnapshot().Get(ids[3]).IsProven() && b.PresenceSnapshot().Get(ids[0]).IsProven()
	})
	if a.DHTStats().LookupSuccesses != 0 || b.DHTStats().LookupSuccesses != 0 || b.DHTStats().LookupFailures != 0 {
		t.Fatal("a presence probe consumed a reserved lookup")
	}
}

func TestD6PresenceSessionAndReplay(t *testing.T) {
	target, key, recipient := livenessGateNode(t)
	_, asker, sender := livenessGateNode(t)
	rememberLivenessContact(t, target, asker)
	label := livenessGateLabel()
	sealed, err := protocol.SealLivenessProbe(asker.BoxPrivateKey, livenessGateNetwork(), sender, recipient,
		identity.BoxPublicKeyBase64(key.BoxPublicKey), label, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	h := livenessGateHandler(target)
	if h.acceptClaimFrom(sealed, label, recipient) {
		t.Fatal("D4 accepted a claim from a different TLS identity")
	}
	if !h.acceptClaimFrom(sealed, label, sender) {
		t.Fatal("D4 refused the authenticated contact")
	}
	if h.acceptLivenessClaim(sealed, label) {
		t.Fatal("mesh accepted a replay of a D4 claim")
	}
}

func TestD6ControlDM(t *testing.T) {
	a, r, b, ka, kb := lightChainWith(t, false, nil)
	got := make(chan protocol.LocalChangeEvent, 2)
	b.eventBus.Subscribe(ebus.TopicMessageControl, func(event protocol.LocalChangeEvent) { got <- event })
	id, err := protocol.NewMessageID()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	target := domain.PeerIdentityFromWire(kb.Address)
	body, err := directmsg.EncryptForMessage(ka, domain.DMRecipient{Address: target, BoxKeyBase64: identity.BoxPublicKeyBase64(kb.BoxPublicKey)}, domain.OutgoingDM{Command: domain.DMCommandMessageDelete, CommandData: "{}", CreatedAt: domain.TimeOf(at)}, protocol.TopicControlDM, string(id))
	if err != nil {
		t.Fatal(err)
	}
	frame := protocol.Frame{Type: "send_control_message", Topic: protocol.TopicControlDM, ID: string(id), Flag: string(protocol.MessageFlagSenderDelete), Body: body, Address: ka.Address, Recipient: kb.Address, CreatedAt: at.Format(time.RFC3339)}
	release := blockD5Circuits(t, a, target)
	if reply := a.storeMessageFrame(t.Context(), frame); reply.Type != "error" || reply.Code != protocol.ErrCodeStoreDeferred {
		t.Fatalf("busy D4 accepted the control message: %+v", reply)
	}
	if a.seen.Has(admissionRef(incomingMessage{ID: id, Topic: protocol.TopicControlDM, Sender: ka.Address, Recipient: kb.Address}).Key()) {
		t.Fatal("deferred control poisoned deduplication")
	}
	release()
	reply := a.storeMessageFrame(t.Context(), frame)
	if reply.Type != "message_stored" {
		t.Fatalf("send: %+v", reply)
	}
	select {
	case event := <-got:
		if event.MessageID != string(id) || event.Sender != ka.Address || event.Recipient != kb.Address || event.Topic != protocol.TopicControlDM {
			t.Fatalf("wrong control event %+v", event)
		}
	case <-time.After(7 * time.Second):
		t.Fatalf("no DHT control event: %+v", a.DHTStats())
	}
	if st := a.DHTStats(); st.LookupSuccesses != 1 || st.DeliveredDHT != 0 {
		t.Fatal(st)
	}
	for _, s := range []*Service{a, r, b} {
		s.gossipMu.RLock()
		rows := len(s.topics[protocol.TopicControlDM]) + len(s.topics["dm"])
		s.gossipMu.RUnlock()
		s.deliveryMu.RLock()
		pending := len(s.awaitingDelivered)
		s.deliveryMu.RUnlock()
		if rows != 0 || pending != 0 {
			t.Fatal("control entered chat or delivery retry")
		}
	}
}

type d6ReactionStore struct {
	recordingControlStore
	applied chan domain.ReactionFact
}

func (s *d6ReactionStore) ApplyReactionFacts(_ context.Context, _ domain.PeerIdentity, facts []domain.ReactionFact) error {
	s.applied <- facts[0]
	return nil
}

func TestD6Reaction(t *testing.T) {
	store := &d6ReactionStore{applied: make(chan domain.ReactionFact, 2)}
	a, _, _, ka, kb := lightChainWith(t, true, store)
	a.knowledgeMu.Lock()
	a.boxKeys[kb.Address] = identity.BoxPublicKeyBase64(kb.BoxPublicKey)
	a.knowledgeMu.Unlock()
	plain, err := dmcontrol.Encode(dmcontrol.ReactionsPayload(domain.ConversationDirect, []dmcontrol.Fact{{MessageID: "m1", Emoji: "👍", Op: domain.ReactionSet, Clock: 3}}))
	if err != nil {
		t.Fatal(err)
	}
	target := domain.PeerIdentityFromWire(kb.Address)
	sender := newDMControlSender(a)
	mesh := 0
	sender.dispatch = func(context.Context, protocol.DatagramFrame) dmControlDispatch {
		mesh++
		return dmControlDispatch{kind: datagram.SendQueued}
	}
	if verdict := sender.sendOne(t.Context(), target, dmControlFrame{plain: plain}); verdict != sendDelivered || mesh != 0 {
		t.Fatalf("reaction verdict %v, stats %+v", verdict, a.DHTStats())
	}
	select {
	case fact := <-store.applied:
		if fact.Key.Actor.String() != ka.Address || fact.Key.MessageID != "m1" || a.DHTStats().LookupSuccesses != 1 {
			t.Fatalf("unexpected reaction %+v", fact)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reaction missing")
	}

	blockD5Circuits(t, a, target)
	if verdict := sender.sendOne(t.Context(), target, dmControlFrame{plain: plain}); verdict != sendThisFrameOnly || mesh != 0 {
		t.Fatalf("blocked DHT: verdict %v, mesh sends %d", verdict, mesh)
	}
	if a.DHTStats().LookupSuccesses != 1 {
		t.Fatal("blocked reaction spent another lookup")
	}
}
