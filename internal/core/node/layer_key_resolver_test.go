package node

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// layer_key_resolver_test.go covers the node's half of resolving a
// contact's layer key for the service (docs/protocol/layered-encryption.md,
// "Resolving a contact's layer key"): the verified record read from the
// trust store (step A), the key fetched by the pinned or announced kid
// (step B), and each partial outcome of the chain as its own path.

// issueLayerTestRecord issues owner's record on network announcing keys,
// verified the way a receiver verifies it.
func issueLayerTestRecord(t *testing.T, owner *identity.Identity, network domain.NetworkID, seq domain.IdentityRecordSeq, keys ...domain.LayerKeyAnnouncement) (protocol.SignedIdentityRecord, protocol.IdentityRecordBody) {
	t.Helper()
	record, err := protocol.BuildSignedIdentityRecord(owner, protocol.IdentityRecordSpec{
		Network:   network,
		DM:        true,
		DTypes:    domain.ExplicitDTypes([]domain.DType{domain.DTypeKeyMaterial}),
		IssuedAt:  1780000000,
		Seq:       seq,
		LayerKeys: keys,
	})
	if err != nil {
		t.Fatalf("build record seq %d: %v", seq, err)
	}
	body, err := protocol.VerifyIdentityRecord(record, network, domain.PeerIdentityFromWire(owner.Address))
	if err != nil {
		t.Fatalf("verify record seq %d: %v", seq, err)
	}
	return record, body
}

// rememberLayerTestRecord puts contact's record announcing its own layer key
// into svc's trust store and returns that key.
func rememberLayerTestRecord(t *testing.T, svc *Service, contact *identity.Identity, seq domain.IdentityRecordSeq) domain.LayerPublicKey {
	t.Helper()
	key := layerKeyOf(t, contact)
	record, body := issueLayerTestRecord(t, contact, keyMaterialTestNetwork, seq, announcementOf(key))
	if _, err := svc.trust.rememberRecord(keyMaterialTestNetwork, record, body); err != nil {
		t.Fatalf("remember record: %v", err)
	}
	return key
}

func TestVerifiedRecordReadsTheTrustStore(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, false)
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	if _, found := svc.VerifiedRecord(keyMaterialTestNetwork, peer); found {
		t.Fatal("a record is reported before any was stored")
	}
	key := rememberLayerTestRecord(t, svc, contact, 7)

	view, found := svc.VerifiedRecord(keyMaterialTestNetwork, peer)
	if !found {
		t.Fatal("the stored record is not reported")
	}
	if view.Peer != peer || view.Seq != 7 || view.StoredAt.IsZero() {
		t.Fatalf("view = %+v", view)
	}
	announced, listed := view.LayerKeys.ForKind(domain.LayerKindMLKEM768).BestSupported()
	if !listed || announced.KID != key.KID {
		t.Fatal("the view lost the record's layer keys")
	}
	// The trust store does not know where a record came from; a live
	// answer is only ever stated by the lookup that received it.
	if view.LiveAnswer.Valid() {
		t.Fatal("a record read from the trust store reports a live answer")
	}
	if _, found := svc.VerifiedRecord("another-network", peer); found {
		t.Fatal("a record is reported for another network")
	}
}

// scriptedLayerKeyFetch is step B of a resolution, scripted.
type scriptedLayerKeyFetch struct {
	key    domain.LayerPublicKey
	err    error
	wanted []domain.LayerKeyAnnouncement
}

func (f *scriptedLayerKeyFetch) fetch(_ context.Context, _ domain.PeerIdentity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
	f.wanted = append(f.wanted, want)
	return f.key, f.err
}

func storedRecordLookup(view domain.VerifiedRecordView, found bool) func(domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, bool) {
	return func(network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, bool) {
		if !found || network != keyMaterialTestNetwork || peer != view.Peer {
			return domain.VerifiedRecordView{}, false
		}
		return view, true
	}
}

func recordViewAnnouncing(peer domain.PeerIdentity, seq domain.IdentityRecordSeq, keys ...domain.LayerKeyAnnouncement) domain.VerifiedRecordView {
	return domain.VerifiedRecordView{
		Peer:      peer,
		Seq:       seq,
		LayerKeys: domain.DeclaredRecordLayerKeys(keys, nil),
		StoredAt:  time.Unix(1_800_000_000, 0).UTC(),
	}
}

func layerKeyRequestFor(t *testing.T, peer domain.PeerIdentity, pinned domain.Optional[domain.LayerKeyAnnouncement]) domain.LayerKeyRequest {
	t.Helper()
	request, err := domain.NewLayerKeyRequest(keyMaterialTestNetwork, peer, domain.LayerKindMLKEM768, pinned)
	if err != nil {
		t.Fatal(err)
	}
	return request
}

// noLiveAnswer is a live step whose question the contact never answers.
func noLiveAnswer(context.Context, domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, error) {
	return domain.VerifiedRecordView{}, errTargetProofUnanswered
}

func resolutionWith(record func(domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, bool), fetch func(context.Context, domain.PeerIdentity, domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error)) layerKeyResolution {
	return liveResolutionWith(noLiveAnswer, record, fetch)
}

func liveResolutionWith(live func(context.Context, domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, error), record func(domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, bool), fetch func(context.Context, domain.PeerIdentity, domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error)) layerKeyResolution {
	return layerKeyResolution{network: keyMaterialTestNetwork, live: live, record: record, fetch: fetch}
}

// liveAnswerOf is a live step answered with view at the moment answeredAt.
func liveAnswerOf(view domain.VerifiedRecordView, answeredAt time.Time) func(context.Context, domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, error) {
	return func(_ context.Context, network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, error) {
		if network != keyMaterialTestNetwork || peer != view.Peer {
			return domain.VerifiedRecordView{}, errTargetProofUnanswered
		}
		answered := view
		answered.LiveAnswer = domain.TimeOf(answeredAt)
		return answered, nil
	}
}

// TestEnsureLayerKeyAsksTheOwnerLive: step A asks the contact's own node
// first. Its answer is the record of the result, stated as a live answer,
// and the key it announces is the one fetched; a contact that does not
// answer leaves the stored record, which is no live answer.
func TestEnsureLayerKeyAsksTheOwnerLive(t *testing.T) {
	t.Parallel()
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	key := layerKeyOf(t, contact)
	stored := recordViewAnnouncing(peer, 2)
	answered := recordViewAnnouncing(peer, 4, announcementOf(key))
	answeredAt := time.Unix(1_800_000_500, 0).UTC()

	t.Run("live answer listing the key", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := liveResolutionWith(liveAnswerOf(answered, answeredAt), storedRecordLookup(stored, true), fetch.fetch).
			ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		record, ok := result.Record.Get()
		if !ok || record.Seq != 4 {
			t.Fatal("the live answer is not the record of the result")
		}
		if live := result.LiveAnswer(); !live.Valid() || !live.Time().Equal(answeredAt) {
			t.Fatalf("live answer = %v, want %v", live, answeredAt)
		}
		if len(fetch.wanted) != 1 || fetch.wanted[0] != announcementOf(key) || !result.Key.Present() {
			t.Fatal("the key announced live was not fetched")
		}
	})

	t.Run("live answer without the kind", func(t *testing.T) {
		withoutKeys := domain.VerifiedRecordView{Peer: peer, Seq: 6, LayerKeys: domain.AbsentRecordLayerKeys()}
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := liveResolutionWith(liveAnswerOf(withoutKeys, answeredAt), storedRecordLookup(answered, true), fetch.fetch).
			ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if !errors.Is(err, ErrLayerKeyNotAnnounced) {
			t.Fatalf("ensure = %v, want ErrLayerKeyNotAnnounced", err)
		}
		// The owner's live "no" is what the service counts as a negative
		// signal: the record goes back with its moment, and the stored
		// record that still lists a key does not hide it.
		record, ok := result.Record.Get()
		if !ok || record.Seq != 6 || !result.LiveAnswer().Valid() || record.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() != domain.LayerKindKeysNone {
			t.Fatalf("result = %+v, want the live record without keys", record)
		}
		if len(fetch.wanted) != 0 {
			t.Fatal("a key was asked for that the live record does not announce")
		}
	})

	t.Run("unanswered live question", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := liveResolutionWith(noLiveAnswer, storedRecordLookup(answered, true), fetch.fetch).
			ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if record, ok := result.Record.Get(); !ok || record.Seq != 4 || result.LiveAnswer().Valid() {
			t.Fatal("without a live answer the stored record must be the result, stated as not live")
		}
	})
}

// TestAdoptLiveLayerRecord: a live answer goes into the trust store first
// — a record with the kind is a positive signal from there on, whoever
// reads it — and counts as live only while it is the best record the store
// holds.
func TestAdoptLiveLayerRecord(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, false)
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	key := layerKeyOf(t, contact)
	answeredAt := time.Unix(1_800_000_900, 0).UTC()

	record, body := issueLayerTestRecord(t, contact, keyMaterialTestNetwork, 5, announcementOf(key))
	view, err := svc.adoptLiveLayerRecord(keyMaterialTestNetwork, record, body, answeredAt)
	if err != nil {
		t.Fatalf("adopt the first answer: %v", err)
	}
	if view.Seq != 5 || !view.LiveAnswer.Valid() || !view.LiveAnswer.Time().Equal(answeredAt) {
		t.Fatalf("view = %+v, want seq 5 answered live at %v", view, answeredAt)
	}
	stored, found := svc.VerifiedRecord(keyMaterialTestNetwork, peer)
	if !found || stored.Seq != 5 || stored.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() != domain.LayerKindKeysListed {
		t.Fatal("the live answer listing the key did not reach the trust store")
	}

	if view, err := svc.adoptLiveLayerRecord(keyMaterialTestNetwork, record, body, answeredAt); err != nil || view.Seq != 5 || !view.LiveAnswer.Valid() {
		t.Fatalf("the same record answered again = %+v, %v; want a live answer", view, err)
	}

	older, olderBody := issueLayerTestRecord(t, contact, keyMaterialTestNetwork, 3)
	if _, err := svc.adoptLiveLayerRecord(keyMaterialTestNetwork, older, olderBody, answeredAt); !errors.Is(err, errLiveLayerRecordOutdated) {
		t.Fatalf("an answer older than the stored record = %v, want errLiveLayerRecordOutdated", err)
	}
	if stored, _ := svc.VerifiedRecord(keyMaterialTestNetwork, peer); stored.Seq != 5 {
		t.Fatal("an older live answer replaced the stored record")
	}

	newer, newerBody := issueLayerTestRecord(t, contact, keyMaterialTestNetwork, 7)
	view, err = svc.adoptLiveLayerRecord(keyMaterialTestNetwork, newer, newerBody, answeredAt)
	if err != nil {
		t.Fatalf("adopt a newer answer without keys: %v", err)
	}
	if view.Seq != 7 || !view.LiveAnswer.Valid() || view.LayerKeys.ForKind(domain.LayerKindMLKEM768).State() != domain.LayerKindKeysNone {
		t.Fatalf("view = %+v, want the newer record without keys, answered live", view)
	}
}

// TestEnsureLayerKeyChain runs every outcome of the two-step chain (§6.2
// of the design, rows 1–4) as its own path with its own result.
func TestEnsureLayerKeyChain(t *testing.T) {
	t.Parallel()
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	key := layerKeyOf(t, contact)
	view := recordViewAnnouncing(peer, 4, announcementOf(key))

	t.Run("record and key", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := resolutionWith(storedRecordLookup(view, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if err != nil {
			t.Fatalf("ensure: %v", err)
		}
		if got, ok := result.Record.Get(); !ok || got.Seq != 4 {
			t.Fatal("the record is not in the result")
		}
		if got, ok := result.Key.Get(); !ok || got.KID != key.KID || !bytes.Equal(got.EK, key.EK) {
			t.Fatal("the key is not in the result")
		}
		if len(fetch.wanted) != 1 || fetch.wanted[0] != announcementOf(key) {
			t.Fatalf("fetched %v, want the record's announcement once", fetch.wanted)
		}
	})

	t.Run("record found, key not received", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{err: ErrLayerKeyNotReceived}
		result, err := resolutionWith(storedRecordLookup(view, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if !errors.Is(err, ErrLayerKeyNotReceived) {
			t.Fatalf("ensure = %v, want ErrLayerKeyNotReceived", err)
		}
		if !result.Record.Present() || result.Key.Present() {
			t.Fatalf("result = record %v, key %v; want the record and no key", result.Record.Present(), result.Key.Present())
		}
	})

	t.Run("record from the trust store is no live answer", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := resolutionWith(storedRecordLookup(view, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if err != nil {
			t.Fatal(err)
		}
		// Without a live answer the record is no negative signal for the
		// service, whatever it lists; the key was fetched by its stored kid.
		if result.LiveAnswer().Valid() {
			t.Fatal("a stored record is reported as a live answer")
		}
		if fetch.wanted[0].KID != key.KID {
			t.Fatal("the key was not fetched by the stored record's kid")
		}
	})

	t.Run("no record, nothing pinned", func(t *testing.T) {
		fetch := &scriptedLayerKeyFetch{key: key}
		result, err := resolutionWith(storedRecordLookup(view, false), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
		if !errors.Is(err, ErrLayerKeyRecordUnknown) {
			t.Fatalf("ensure = %v, want ErrLayerKeyRecordUnknown", err)
		}
		if result.Record.Present() || result.Key.Present() || len(fetch.wanted) != 0 {
			t.Fatal("an unknown contact produced a result or a request")
		}
	})
}

// TestEnsureLayerKeyFetchesThePinnedKey: a pin decides what is fetched —
// with no record left in the trust store, and against a record that names
// another kid for the generation (a key conflict the service counts).
func TestEnsureLayerKeyFetchesThePinnedKey(t *testing.T) {
	t.Parallel()
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	key := layerKeyOf(t, contact)
	forged := announcementOf(layerKeyOf(t, mustGenerateIdentity(t)))
	pinned := domain.Some(announcementOf(key))

	fetch := &scriptedLayerKeyFetch{key: key}
	result, err := resolutionWith(storedRecordLookup(domain.VerifiedRecordView{}, false), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, pinned))
	if err != nil {
		t.Fatalf("ensure without a record: %v", err)
	}
	if result.Record.Present() || !result.Key.Present() {
		t.Fatal("want a key and no record")
	}

	conflicting := recordViewAnnouncing(peer, 9, forged)
	fetch = &scriptedLayerKeyFetch{key: key}
	result, err = resolutionWith(storedRecordLookup(conflicting, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, pinned))
	if err != nil {
		t.Fatalf("ensure against a conflicting record: %v", err)
	}
	if len(fetch.wanted) != 1 || fetch.wanted[0] != announcementOf(key) {
		t.Fatalf("fetched %v, want the pinned key", fetch.wanted)
	}
	if got, ok := result.Record.Get(); !ok || got.Seq != 9 {
		t.Fatal("the conflicting record is not handed to the service")
	}
}

func TestEnsureLayerKeyRefusals(t *testing.T) {
	t.Parallel()
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	key := layerKeyOf(t, contact)

	// A record that lists no key of the kind: nothing to fetch, and the
	// record goes back to the service, which classifies it.
	withoutKeys := domain.VerifiedRecordView{Peer: peer, Seq: 3, LayerKeys: domain.AbsentRecordLayerKeys()}
	fetch := &scriptedLayerKeyFetch{key: key}
	result, err := resolutionWith(storedRecordLookup(withoutKeys, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if !errors.Is(err, ErrLayerKeyNotAnnounced) || !result.Record.Present() || len(fetch.wanted) != 0 {
		t.Fatalf("ensure = %v, record %v, %d fetches", err, result.Record.Present(), len(fetch.wanted))
	}

	// A fetch that hands back another key than the one asked for is refused
	// here too: SHA-256(ek) = kid is checked by whoever uses the key.
	other := layerKeyOf(t, mustGenerateIdentity(t))
	fetch = &scriptedLayerKeyFetch{key: other}
	view := recordViewAnnouncing(peer, 4, announcementOf(key))
	result, err = resolutionWith(storedRecordLookup(view, true), fetch.fetch).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if !errors.Is(err, ErrLayerKeyNotReceived) || result.Key.Present() {
		t.Fatalf("a mismatching key = %v, key %v", err, result.Key.Present())
	}

	// Another network than the node's, and a malformed request, send
	// nothing and read nothing.
	reads := 0
	lookup := func(domain.NetworkID, domain.PeerIdentity) (domain.VerifiedRecordView, bool) {
		reads++
		return view, true
	}
	fetch = &scriptedLayerKeyFetch{key: key}
	elsewhere := layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]())
	elsewhere.Network = "another-network"
	malformed := layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]())
	malformed.Kind = domain.LayerKindClassic
	for name, request := range map[string]domain.LayerKeyRequest{"another network": elsewhere, "classic kind": malformed} {
		if _, err := resolutionWith(lookup, fetch.fetch).ensure(context.Background(), request); !errors.Is(err, ErrLayerKeyRequestInvalid) {
			t.Fatalf("%s = %v, want ErrLayerKeyRequestInvalid", name, err)
		}
	}
	if reads != 0 || len(fetch.wanted) != 0 {
		t.Fatalf("a refused request read %d records and fetched %d keys", reads, len(fetch.wanted))
	}
}

// exchangeFetch is step B through the real exchange of fx with a scripted
// sender: the budget, the labels and the explore retries are production's.
func exchangeFetch(t *testing.T, fx keyMaterialFixture, sender *scriptedKeyMaterialSender) func(context.Context, domain.PeerIdentity, domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
	sender.t, sender.exchange, sender.local = t, fx.exchange, fx.local
	return func(ctx context.Context, target domain.PeerIdentity, want domain.LayerKeyAnnouncement) (domain.LayerPublicKey, error) {
		return fx.exchange.fetch(ctx, layerKeyFetch{target: target, want: want, send: sender.send})
	}
}

// TestEnsureLayerKeyAfterADroppedAnswer is §14 "Dropped key_material" on
// the node: the answer to the first request is lost, the retry walks around
// the first hop that lost it, and its answer is the key. When every answer
// is lost the call ends with the record and without a key — the service
// keeps the message waiting, it does not fall back to classic.
func TestEnsureLayerKeyAfterADroppedAnswer(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	view := recordViewAnnouncing(peer, 4, announcementOf(key))
	hop := domain.PeerIdentity{0x42}

	sender := &scriptedKeyMaterialSender{queued: true, nextHop: hop, answers: [][]byte{nil, keyMaterialResponsePayload(t, key)}}
	result, err := resolutionWith(storedRecordLookup(view, true), exchangeFetch(t, fx, sender)).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if got, ok := result.Key.Get(); !ok || got.KID != key.KID {
		t.Fatal("the retried answer was not taken")
	}
	if len(sender.sent) != 2 {
		t.Fatalf("%d requests, want 2", len(sender.sent))
	}
	retry := sender.sent[1]
	if avoided, ok := retry.Avoid.Peer(); retry.Frame.RoutePolicy != domain.RoutePolicyExplore || !ok || avoided != hop {
		t.Fatalf("the retry did not walk around the first hop: policy %s, avoid %v %v", retry.Frame.RoutePolicy, avoided, ok)
	}

	lost := &scriptedKeyMaterialSender{queued: true, nextHop: hop}
	result, err = resolutionWith(storedRecordLookup(view, true), exchangeFetch(t, fx, lost)).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if !errors.Is(err, ErrLayerKeyNotReceived) || !result.Record.Present() || result.Key.Present() {
		t.Fatalf("every answer lost = %v, record %v, key %v", err, result.Record.Present(), result.Key.Present())
	}
	// Bounded: one call sends its budget and no more.
	if len(lost.sent) != layerKeyRequestsPerCall {
		t.Fatalf("%d requests for one call, want %d", len(lost.sent), layerKeyRequestsPerCall)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

// TestEnsureLayerKeyIsBoundedByTheCallsInFlight: with every call slot of
// the node taken a resolution sends nothing and says so; the record still
// reaches the service.
func TestEnsureLayerKeyIsBoundedByTheCallsInFlight(t *testing.T) {
	t.Parallel()
	fx, contact, key := fetchFixture(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	var calls []*layerKeyCall
	for range maxLayerKeyCalls {
		call, err := fx.exchange.openCall(peer, announcementOf(key))
		if err != nil {
			t.Fatal(err)
		}
		calls = append(calls, call)
	}
	sender := &scriptedKeyMaterialSender{queued: true}
	view := recordViewAnnouncing(peer, 4, announcementOf(key))
	result, err := resolutionWith(storedRecordLookup(view, true), exchangeFetch(t, fx, sender)).ensure(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if !errors.Is(err, ErrLayerKeyRequestsBusy) || len(sender.sent) != 0 || !result.Record.Present() {
		t.Fatalf("ensure over the cap = %v with %d sends, record %v", err, len(sender.sent), result.Record.Present())
	}
	for _, call := range calls {
		fx.exchange.closeCall(call)
	}
	requireNoLayerKeyCalls(t, fx.exchange)
}

// TestEnsureLayerKeyWithoutDatagramPlane is §14 "Datagrams off" on the
// node: the record is still read and handed back, and the key is not asked
// for — there is no plane to ask through.
func TestEnsureLayerKeyWithoutDatagramPlane(t *testing.T) {
	t.Parallel()
	svc := newDatagramLayerService(t, false)
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	rememberLayerTestRecord(t, svc, contact, 5)

	result, err := svc.EnsureLayerKey(context.Background(), layerKeyRequestFor(t, peer, domain.None[domain.LayerKeyAnnouncement]()))
	if !errors.Is(err, ErrLayerKeyChannelUnavailable) {
		t.Fatalf("EnsureLayerKey = %v, want ErrLayerKeyChannelUnavailable", err)
	}
	if got, ok := result.Record.Get(); !ok || got.Seq != 5 || result.Key.Present() {
		t.Fatal("want the record and no key")
	}
	if svc.datagramLayer() != nil {
		t.Fatal("the fixture has a datagram plane")
	}
}

// TestEnsureLayerKeyBetweenTwoNodes: A holds B's record in its trust store
// and resolves B's key over TCP — the record step and the key step of the
// production path, end to end.
func TestEnsureLayerKeyBetweenTwoNodes(t *testing.T) {
	t.Parallel()
	addrA, addrB := freeAddress(t), freeAddress(t)
	nodeB, stopB := startKeyMaterialNode(t, addrB, true, runtimeLayerKeyTimers{})
	defer stopB()
	nodeA, stopA := startKeyMaterialNode(t, addrA, true, fastLayerKeyTimers{}, normalizeAddress(addrB))
	defer stopA()

	target := domain.PeerIdentityFromWire(nodeB.Address())
	record, body := nodeB.SelfIdentityRecord()
	if _, err := nodeA.trust.rememberRecord(keyMaterialTestNetwork, record, body); err != nil {
		t.Fatalf("A remembers B's record: %v", err)
	}
	waitForConditionMsg(t, 15*time.Second, "B never became reachable for key_material", func() bool {
		return datagramReachableNow(t, nodeA, target, domain.DTypeKeyMaterial)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result, err := nodeA.EnsureLayerKey(ctx, layerKeyRequestFor(t, target, domain.None[domain.LayerKeyAnnouncement]()))
	if err != nil {
		t.Fatalf("EnsureLayerKey: %v", err)
	}
	want := layerKeyOf(t, nodeB.identity)
	if got, ok := result.Key.Get(); !ok || got.KID != want.KID || !bytes.Equal(got.EK, want.EK) {
		t.Fatal("A resolved a key other than B's own")
	}
	if got, ok := result.Record.Get(); !ok || got.Seq != body.Seq {
		t.Fatal("the record of the resolution is not B's")
	}
	// B answered the live question as well: the record it holds is B's
	// current one, now stated as answered live.
	if !result.LiveAnswer().Valid() {
		t.Fatal("B's live answer is not stated")
	}
}

// TestEnsureLayerKeyAsksTheOwnerLiveBetweenTwoNodes: A holds nothing of B.
// The live question reaches B over TCP, B answers with its own record and
// its proof over the attempt, A adopts the record into its trust store and
// fetches the key it announces — and states the record as answered live.
func TestEnsureLayerKeyAsksTheOwnerLiveBetweenTwoNodes(t *testing.T) {
	t.Parallel()
	addrA, addrB := freeAddress(t), freeAddress(t)
	nodeB, stopB := startKeyMaterialNode(t, addrB, true, runtimeLayerKeyTimers{})
	defer stopB()
	nodeA, stopA := startKeyMaterialNode(t, addrA, true, fastLayerKeyTimers{}, normalizeAddress(addrB))
	defer stopA()

	target := domain.PeerIdentityFromWire(nodeB.Address())
	_, issued := nodeB.SelfIdentityRecord()
	waitForConditionMsg(t, 15*time.Second, "B never became reachable for get_identity", func() bool {
		return datagramReachableNow(t, nodeA, target, domain.DTypeGetIdentity) && datagramReachableNow(t, nodeA, target, domain.DTypeKeyMaterial)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result, err := nodeA.EnsureLayerKey(ctx, layerKeyRequestFor(t, target, domain.None[domain.LayerKeyAnnouncement]()))
	if err != nil {
		t.Fatalf("EnsureLayerKey: %v", err)
	}
	record, ok := result.Record.Get()
	if !ok || record.Seq != issued.Seq || !result.LiveAnswer().Valid() {
		t.Fatalf("record %+v live %v; want B's own record answered live", record, result.LiveAnswer())
	}
	if stored, found := nodeA.VerifiedRecord(keyMaterialTestNetwork, target); !found || stored.Seq != issued.Seq {
		t.Fatal("A did not keep the record B answered with")
	}
	want := layerKeyOf(t, nodeB.identity)
	if got, ok := result.Key.Get(); !ok || got.KID != want.KID {
		t.Fatal("A resolved a key other than B's own")
	}
}

func TestMainnetOnlyFetchesPublishedGeneration(t *testing.T) {
	t.Parallel()
	contact := mustGenerateIdentity(t)
	peer := domain.PeerIdentityFromWire(contact.Address)
	current := layerKeyOf(t, contact)
	old := announcementOf(layerKeyOf(t, mustGenerateIdentity(t)))
	old.Gen = domain.FirstLayerGeneration
	request := layerKeyRequestFor(t, peer, domain.Some(old))
	fetch := &scriptedLayerKeyFetch{key: current}
	stale := recordViewAnnouncing(peer, 1, old)
	if _, err := resolutionWith(storedRecordLookup(stale, true), fetch.fetch).ensure(t.Context(), request); !errors.Is(err, ErrLayerKeyNotAnnounced) || len(fetch.wanted) != 0 {
		t.Fatalf("archived pin triggered a remote fetch: %v, %v", fetch.wanted, err)
	}
	next := recordViewAnnouncing(peer, 2, announcementOf(current))
	if _, err := resolutionWith(storedRecordLookup(next, true), fetch.fetch).ensure(t.Context(), request); err != nil || len(fetch.wanted) != 1 || fetch.wanted[0] != announcementOf(current) {
		t.Fatalf("published key not fetched on upgrade: %v, %v", fetch.wanted, err)
	}
	answers, err := servedLayerKeys(contact, domain.MainnetID)
	if err != nil || len(answers) != 1 || len(answers[layerKeySlot{kind: current.Kind, gen: current.Gen}]) == 0 {
		t.Fatalf("expected exactly the generation 2 key: %d material slots, %v", len(answers), err)
	}
}
