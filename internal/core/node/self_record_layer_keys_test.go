package node

import (
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// self_record_layer_keys_test.go: the own record states exactly the
// layer_keys the running build issues. This build issues none, so a stored
// own record that carries the field — left by a newer build the node was
// rolled back from, or damaged — is re-issued without it, and a stored
// record without the field is served as it is.

// layerKeysSelfRecordSpec is the spec of a build that declares no layer
// keys, which is every build until publication is enabled.
func layerKeysSelfRecordSpec() selfRecordSpec {
	return selfRecordSpec{
		network:    testRecordStoreNetwork,
		dm:         true,
		dtypes:     domain.ExplicitDTypes([]domain.DType{"get_identity", "key_material"}),
		minSession: domain.AbsentMinSession(),
		layerKeys:  selfRecordLayerKeys(),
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
	signed := append([]byte("corsa-identity-record-v1\x00"), binary.BigEndian.AppendUint16(nil, uint16(len(network)))...)
	signed = append(append(signed, network...), raw...)
	record := protocol.SignedIdentityRecord{Version: domain.IdentityRecordVersion, Body: raw, Sig: ed25519.Sign(owner.PrivateKey, signed)}
	body, err := protocol.VerifyIdentityRecord(record, testRecordStoreNetwork, ownerID)
	if err != nil {
		t.Fatalf("the spliced record does not verify: %v", err)
	}
	if _, err := store.rememberOwnRecord(testRecordStoreNetwork, record, body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestSelfRecordWithLayerKeysIsReissuedWithout(t *testing.T) {
	t.Parallel()
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	key, err := owner.LayerEncapsulationKey(testRecordStoreNetwork, domain.LayerKindMLKEM768, 1)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct {
		field string
		want  domain.RecordLayerKeysPresence
	}{
		"declared by a newer build": {`[{"kind":1,"gen":1,"kid":"` + key.KID.String() + `"}]`, domain.RecordLayerKeysDeclared},
		"declared empty":            {`[]`, domain.RecordLayerKeysDeclared},
		"only a skipped kind":       {`[{"kind":0,"gen":1}]`, domain.RecordLayerKeysDeclared},
		"damaged":                   {`{"kind":1}`, domain.RecordLayerKeysDamaged},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordTestStore(t)
			now := time.Unix(1780000000, 0)
			spec := layerKeysSelfRecordSpec()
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

func TestSelfRecordWithoutLayerKeysIsKept(t *testing.T) {
	t.Parallel()
	store, _ := newRecordTestStore(t)
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1780000000, 0)
	spec := layerKeysSelfRecordSpec()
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

// TestSelfRecordSpecMustStateLayerKeys: a spec whose layer_keys statement
// is missing (the zero value) or is one this build cannot issue is refused
// before anything is issued or stored.
func TestSelfRecordSpecMustStateLayerKeys(t *testing.T) {
	t.Parallel()
	owner, err := identity.Generate()
	if err != nil {
		t.Fatal(err)
	}
	for name, layerKeys := range map[string]domain.RecordLayerKeys{
		"unset":    {},
		"declared": domain.DeclaredRecordLayerKeys(nil, nil),
		"damaged":  domain.DamagedRecordLayerKeys(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordTestStore(t)
			spec := layerKeysSelfRecordSpec()
			spec.layerKeys = layerKeys
			if _, _, err := ensureSelfIdentityRecord(store, owner, spec, time.Unix(1780000000, 0)); !errors.Is(err, errSelfRecordLayerKeysNotIssued) {
				t.Fatalf("ensure = %v, want errSelfRecordLayerKeysNotIssued", err)
			}
			if _, _, stored := store.recordFor(testRecordStoreNetwork, domain.PeerIdentityFromWire(owner.Address)); stored {
				t.Fatal("a refused spec stored a record")
			}
		})
	}
}
