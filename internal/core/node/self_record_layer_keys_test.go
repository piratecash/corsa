package node

import (
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/contactlink"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// self_record_layer_keys_test.go: the own record states exactly the
// layer_keys the running build issues, in both directions of an upgrade.
// A build that publishes announces the layer key of the published generation in every
// record that accepts direct messages, and re-issues a stored record that
// does not; a build that withholds — the build a node was rolled back to —
// re-issues a stored record that carries the field without it. A stored
// record that already states what the build issues is served as it is.

// layerKeysSelfRecordSpec is the spec of a build with the given layer_keys
// policy.
func layerKeysSelfRecordSpec(policy selfRecordLayerKeysPolicy) selfRecordSpec {
	return selfRecordSpec{
		network:    testRecordStoreNetwork,
		dm:         true,
		dtypes:     domain.ExplicitDTypes([]domain.DType{"get_identity", "key_material"}),
		minSession: domain.AbsentMinSession(),
		layerKeys:  policy,
	}
}

// ownLayerKeyAnnouncement is the announcement of owner's layer key of
// the published generation on network: what a publishing build states.
func ownLayerKeyAnnouncement(t *testing.T, owner *identity.Identity, network domain.NetworkID) domain.LayerKeyAnnouncement {
	t.Helper()
	key, err := owner.LayerEncapsulationKey(network, domain.LayerKindMLKEM768, domain.PublishedGeneration(network))
	if err != nil {
		t.Fatal(err)
	}
	return domain.LayerKeyAnnouncement{Kind: key.Kind, Gen: key.Gen, KID: key.KID}
}

// requireAnnouncesOwnLayerKey fails unless body announces exactly owner's
// layer key of the published generation on network.
func requireAnnouncesOwnLayerKey(t *testing.T, body protocol.IdentityRecordBody, owner *identity.Identity, network domain.NetworkID) {
	t.Helper()
	want := domain.DeclaredRecordLayerKeys([]domain.LayerKeyAnnouncement{ownLayerKeyAnnouncement(t, owner, network)}, nil)
	if !body.LayerKeys.SameStatement(want) {
		t.Fatalf("the own record states layer_keys %s (%+v), want the own key of the published generation",
			body.LayerKeys.Presence(), body.LayerKeys.ForKind(domain.LayerKindMLKEM768).Keys())
	}
}

// storeOwnRecordWithLayerKeys stores, as the owner's next record, the
// current own record's body with a raw layer_keys field spliced in and
// re-signed — what a newer build would have issued.
func storeOwnRecordWithLayerKeys(t *testing.T, store *trustStore, owner *identity.Identity, layerKeys string) protocol.IdentityRecordBody {
	t.Helper()
	ownerID := domain.PeerIdentityFromWire(owner.Address)
	current, currentBody, ok := store.recordFor(testRecordStoreNetwork, ownerID)
	if !ok {
		t.Fatal("no own record to extend")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(current.Body, &fields); err != nil {
		t.Fatal(err)
	}
	seq, err := json.Marshal(uint64(currentBody.Seq) + 1)
	if err != nil {
		t.Fatal(err)
	}
	fields["seq"] = seq
	fields["layer_keys"] = json.RawMessage(layerKeys)
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	network := testRecordStoreNetwork.String()
	signed := append([]byte("corsa-identity-record-v2\x00"), binary.BigEndian.AppendUint16(nil, uint16(len(network)))...)
	signed = append(append(signed, network...), raw...)
	record := protocol.SignedIdentityRecord{Version: protocol.RecordVersion(domain.NetworkID(network)), Body: raw, Sig: ed25519.Sign(owner.PrivateKey, signed)}
	body, err := protocol.VerifyIdentityRecord(record, testRecordStoreNetwork, ownerID)
	if err != nil {
		t.Fatalf("the spliced record does not verify: %v", err)
	}
	if _, err := store.rememberOwnRecord(testRecordStoreNetwork, record, body); err != nil {
		t.Fatal(err)
	}
	return body
}

// TestWithholdingBuildReissuesARecordWithLayerKeysWithout is the rollback
// from a publishing build: whatever the stored record states about layer
// keys, a build that withholds them takes the field back.
func TestWithholdingBuildReissuesARecordWithLayerKeysWithout(t *testing.T) {
	t.Parallel()
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	kid := ownLayerKeyAnnouncement(t, owner, testRecordStoreNetwork).KID
	cases := map[string]struct {
		field string
		want  domain.RecordLayerKeysPresence
	}{
		"declared by a newer build": {`[{"kind":1,"gen":1,"kid":"` + kid.String() + `"}]`, domain.RecordLayerKeysDeclared},
		"declared empty":            {`[]`, domain.RecordLayerKeysDeclared},
		"only a skipped kind":       {`[{"kind":0,"gen":1}]`, domain.RecordLayerKeysDeclared},
		"damaged":                   {`{"kind":1}`, domain.RecordLayerKeysDamaged},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordTestStore(t)
			now := time.Unix(1780000000, 0)
			spec := layerKeysSelfRecordSpec(selfRecordLayerKeysWithheld)
			if _, _, err := ensureSelfIdentityRecord(store, owner, spec, now); err != nil {
				t.Fatal(err)
			}
			stored := storeOwnRecordWithLayerKeys(t, store, owner, tc.field)
			if stored.LayerKeys.Presence() != tc.want {
				t.Fatalf("fixture layer_keys = %s, want %s", stored.LayerKeys.Presence(), tc.want)
			}
			_, after, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			if after.LayerKeys.Presence() != domain.RecordLayerKeysAbsent {
				t.Fatalf("restart kept the stored record with layer_keys %s (seq %d)", after.LayerKeys.Presence(), after.Seq)
			}
			if after.Seq != stored.Seq.Next() {
				t.Fatalf("re-issued seq = %d, want %d", after.Seq, stored.Seq.Next())
			}
		})
	}
}

// TestPublishingBuildReissuesARecordWithoutLayerKeys is the upgrade to a
// publishing build — and the return to it after a rollback: a stored record
// without the field gets it under the next seq, and the next start serves
// that record as it is.
func TestPublishingBuildReissuesARecordWithoutLayerKeys(t *testing.T) {
	t.Parallel()
	store, _ := newRecordTestStore(t)
	owner := generatedIdentity(t)
	now := time.Unix(1780000000, 0)
	_, withheld, err := ensureSelfIdentityRecord(store, owner, layerKeysSelfRecordSpec(selfRecordLayerKeysWithheld), now)
	if err != nil {
		t.Fatal(err)
	}
	if withheld.LayerKeys.Presence() != domain.RecordLayerKeysAbsent {
		t.Fatalf("premise: a withholding build issued layer_keys %s", withheld.LayerKeys.Presence())
	}

	spec := layerKeysSelfRecordSpec(selfRecordLayerKeysPublished)
	_, published, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if published.Seq != withheld.Seq.Next() {
		t.Fatalf("re-issued seq = %d, want %d", published.Seq, withheld.Seq.Next())
	}
	requireAnnouncesOwnLayerKey(t, published, owner, testRecordStoreNetwork)

	_, again, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if again.Seq != published.Seq {
		t.Fatalf("a restart of the publishing build re-issued a matching record: seq %d → %d", published.Seq, again.Seq)
	}
}

// TestPublishingBuildReplacesALayerKeysStatementItDoesNotIssue: a stored
// statement other than the build's own — another kid, no key, a damaged
// field — is replaced by the build's announcement under the next seq.
func TestPublishingBuildReplacesALayerKeysStatementItDoesNotIssue(t *testing.T) {
	t.Parallel()
	owner := generatedIdentity(t)
	foreign := domain.LayerKeyIDOf([]byte("not the owner's key"))
	cases := map[string]string{
		"another kid":       `[{"kind":1,"gen":1,"kid":"` + foreign.String() + `"}]`,
		"declared empty":    `[]`,
		"a newer gen only":  `[{"kind":1,"gen":2,"kid":"` + foreign.String() + `"}]`,
		"damaged":           `{"kind":1}`,
		"only skipped kind": `[{"kind":0,"gen":1}]`,
	}
	for name, field := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordTestStore(t)
			now := time.Unix(1780000000, 0)
			spec := layerKeysSelfRecordSpec(selfRecordLayerKeysPublished)
			if _, _, err := ensureSelfIdentityRecord(store, owner, spec, now); err != nil {
				t.Fatal(err)
			}
			stored := storeOwnRecordWithLayerKeys(t, store, owner, field)
			_, after, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			if after.Seq != stored.Seq.Next() {
				t.Fatalf("re-issued seq = %d, want %d", after.Seq, stored.Seq.Next())
			}
			requireAnnouncesOwnLayerKey(t, after, owner, testRecordStoreNetwork)
		})
	}
}

// TestPublishingBuildWithoutDirectMessagesAnnouncesNoLayerKey: a record
// that accepts no direct messages names no key — the node serves none over
// key_material either — so turning direct messages off re-issues the
// record without the field, and turning them on brings it back.
func TestPublishingBuildWithoutDirectMessagesAnnouncesNoLayerKey(t *testing.T) {
	t.Parallel()
	store, _ := newRecordTestStore(t)
	owner := generatedIdentity(t)
	now := time.Unix(1780000000, 0)
	spec := layerKeysSelfRecordSpec(selfRecordLayerKeysPublished)
	_, withDM, err := ensureSelfIdentityRecord(store, owner, spec, now)
	if err != nil {
		t.Fatal(err)
	}
	requireAnnouncesOwnLayerKey(t, withDM, owner, testRecordStoreNetwork)

	spec.dm = false
	_, withoutDM, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if withoutDM.DM || withoutDM.LayerKeys.Presence() != domain.RecordLayerKeysAbsent || withoutDM.Seq != withDM.Seq.Next() {
		t.Fatalf("dm off: dm %v, layer_keys %s, seq %d; want no dm, no field, seq %d",
			withoutDM.DM, withoutDM.LayerKeys.Presence(), withoutDM.Seq, withDM.Seq.Next())
	}

	spec.dm = true
	_, back, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	requireAnnouncesOwnLayerKey(t, back, owner, testRecordStoreNetwork)
}

func TestWithholdingBuildKeepsARecordWithoutLayerKeys(t *testing.T) {
	t.Parallel()
	store, _ := newRecordTestStore(t)
	owner := generatedIdentity(t)
	now := time.Unix(1780000000, 0)
	spec := layerKeysSelfRecordSpec(selfRecordLayerKeysWithheld)
	_, first, err := ensureSelfIdentityRecord(store, owner, spec, now)
	if err != nil {
		t.Fatal(err)
	}
	_, again, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if again.Seq != first.Seq || again.LayerKeys.Presence() != domain.RecordLayerKeysAbsent {
		t.Fatalf("a matching record was re-issued: seq %d → %d, layer_keys %s", first.Seq, again.Seq, again.LayerKeys.Presence())
	}
}

// TestSelfRecordSpecMustNameALayerKeysPolicy: a spec whose policy is
// missing (the zero value) or unknown is refused before anything is issued
// or stored — "unset" must never read as either answer.
func TestSelfRecordSpecMustNameALayerKeysPolicy(t *testing.T) {
	t.Parallel()
	owner := generatedIdentity(t)
	for name, policy := range map[string]selfRecordLayerKeysPolicy{
		"unset":   0,
		"unknown": selfRecordLayerKeysPublished + 1,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordTestStore(t)
			spec := layerKeysSelfRecordSpec(policy)
			if _, _, err := ensureSelfIdentityRecord(store, owner, spec, time.Unix(1780000000, 0)); !errors.Is(err, errSelfRecordLayerKeysPolicyUnknown) {
				t.Fatalf("ensure = %v, want errSelfRecordLayerKeysPolicyUnknown", err)
			}
			if _, _, stored := store.recordFor(testRecordStoreNetwork, domain.PeerIdentityFromWire(owner.Address)); stored {
				t.Fatal("a refused spec stored a record")
			}
		})
	}
}

// newLayerKeysTestService builds, without running it, a node of this build
// whose own record is issued by the production constructor path.
func newLayerKeysTestService(t *testing.T, datagramPlane, directMessages bool) *Service {
	t.Helper()
	dir := t.TempDir()
	svc := NewService(config.Node{
		ListenAddress:         "127.0.0.1:64651",
		TrustStorePath:        filepath.Join(dir, "trust.json"),
		PeersStatePath:        filepath.Join(dir, "peers.json"),
		ChatLogDir:            dir,
		Type:                  config.NodeTypeFull,
		AllowPrivatePeers:     true,
		EnableDatagramV1:      datagramPlane,
		DisableDirectMessages: !directMessages,
	}, generatedIdentity(t), nil)
	t.Cleanup(svc.WaitBackground)
	return svc
}

// TestThisBuildPublishesItsLayerKey: publication is a property of the build,
// not of the datagram plane — a node with CORSA_ENABLE_DATAGRAM_V1 off
// announces its key too, so turning the plane off never reads to a contact
// as a downgrade. Only a node that accepts no direct messages announces
// none. The announced kid is the kid of the key the node serves.
func TestThisBuildPublishesItsLayerKey(t *testing.T) {
	t.Parallel()
	if selfRecordLayerKeys() != selfRecordLayerKeysPublished {
		t.Fatalf("this build's layer_keys policy = %d, want published", selfRecordLayerKeys())
	}
	network := domain.NetworkID(networkName)
	for name, tc := range map[string]struct {
		datagramPlane, directMessages bool
		announces                     bool
	}{
		"datagram plane on":  {datagramPlane: true, directMessages: true, announces: true},
		"datagram plane off": {datagramPlane: false, directMessages: true, announces: true},
		"no direct messages": {datagramPlane: true, directMessages: false, announces: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			svc := newLayerKeysTestService(t, tc.datagramPlane, tc.directMessages)
			record, body := svc.SelfIdentityRecord()
			if !tc.announces {
				if body.LayerKeys.Presence() != domain.RecordLayerKeysAbsent {
					t.Fatalf("layer_keys %s in the record of a node without direct messages", body.LayerKeys.Presence())
				}
				return
			}
			requireAnnouncesOwnLayerKey(t, body, svc.identity, network)
			served := layerKeyForTest(t, svc.identity)
			if announced := ownLayerKeyAnnouncement(t, svc.identity, network); !announced.Names(served) {
				t.Fatal("the announced kid does not name the key the node serves")
			}
			t.Logf("own record of this node: body %d of %d bytes", len(record.Body), domain.MaxIdentityRecordBodyBytes)
		})
	}
}

// TestContactLinksCarryNoLayerKey: a corsa: link, and the QR made of it,
// stays the triple it was — the own link and a link exported for a peer
// whose record announces a layer key carry exactly the link parameters and
// no kid.
func TestContactLinksCarryNoLayerKey(t *testing.T) {
	t.Parallel()
	network := domain.NetworkID(networkName)
	holder := newLayerKeysTestService(t, true, true)
	peer := newLayerKeysTestService(t, true, true)
	peerRecord, peerBody := peer.SelfIdentityRecord()
	requireAnnouncesOwnLayerKey(t, peerBody, peer.identity, network)
	if _, err := holder.importVerifiedIdentityRecord(network, peerRecord, peerBody); err != nil {
		t.Fatal(err)
	}

	own, err := contactlink.Build(peer.identity, domain.MainnetID)
	if err != nil {
		t.Fatal(err)
	}
	exported := holder.PeerContactLink(domain.PeerIdentityFromWire(peer.Address()))
	if exported == "" {
		t.Fatal("premise: the holder exports no link for the peer whose record it holds")
	}
	kid := ownLayerKeyAnnouncement(t, peer.identity, network).KID.String()
	for name, link := range map[string]string{"own link": own, "exported link": exported} {
		parsed, err := url.Parse(link)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		params := slices.Sorted(maps.Keys(parsed.Query()))
		if !slices.Equal(params, []string{"bk", "bs", "net", "pk", "v"}) || strings.Contains(link, kid) {
			t.Fatalf("%s %s carries more than the key triple: parameters %v", name, link, params)
		}
	}
}

func TestMainnetSelfRecordUpgradeKeepsLayerKeyAndAdvancesOnce(t *testing.T) {
	t.Parallel()
	store, _ := newRecordTestStore(t)
	owner := generatedIdentity(t)
	now := time.Unix(1780000000, 0)
	spec := layerKeysSelfRecordSpec(selfRecordLayerKeysPublished)
	spec.network = domain.LegacyMainnetID
	_, old, err := ensureSelfIdentityRecord(store, owner, spec, now)
	if err != nil {
		t.Fatal(err)
	}
	spec.mainnet = true
	_, current, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if old.Mainnet || !current.Mainnet || current.Seq != old.Seq.Next() || !current.LayerKeys.SameStatement(old.LayerKeys) {
		t.Fatal("upgrading must add one signature without rotating the recipient's key")
	}
	_, again, err := ensureSelfIdentityRecord(store, owner, spec, now.Add(2*time.Hour))
	if err != nil || !again.Mainnet || again.Seq != current.Seq {
		t.Fatalf("restart changed the signed statement: seq=%d err=%v", again.Seq, err)
	}
}
