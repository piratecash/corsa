package domain

import (
	"errors"
	"slices"
	"testing"
)

func testLayerKeyAnnouncement(t *testing.T, gen LayerGeneration, ek string) LayerKeyAnnouncement {
	t.Helper()
	announcement, err := NewLayerKeyAnnouncement(LayerKindMLKEM768, gen, LayerKeyIDOf([]byte(ek)))
	if err != nil {
		t.Fatalf("NewLayerKeyAnnouncement: %v", err)
	}
	return announcement
}

// TestDTypeKeyMaterialName pins the wire name: it is declared in every
// record's dtypes and every hello, so renaming it is a protocol change.
func TestDTypeKeyMaterialName(t *testing.T) {
	if DTypeKeyMaterial != "key_material" {
		t.Fatalf("DTypeKeyMaterial = %q", DTypeKeyMaterial)
	}
	if _, err := ParseDType(DTypeKeyMaterial.String()); err != nil {
		t.Fatalf("ParseDType: %v", err)
	}
}

func TestLayerKindPublishesKeys(t *testing.T) {
	cases := map[LayerKind]bool{
		LayerKindClassic:  false,
		LayerKindMLKEM768: true,
		LayerKind(2):      false,
	}
	for kind, want := range cases {
		if got := kind.PublishesKeys(); got != want {
			t.Fatalf("%s.PublishesKeys() = %v, want %v", kind, got, want)
		}
	}
}

func TestNewLayerKeyAnnouncementValidates(t *testing.T) {
	kid := LayerKeyIDOf([]byte("ek"))
	cases := map[string]struct {
		kind LayerKind
		gen  LayerGeneration
		kid  LayerKeyID
		want error
	}{
		"classic kind":   {LayerKindClassic, 1, kid, ErrInvalidLayerKind},
		"unknown kind":   {LayerKind(7), 1, kid, ErrInvalidLayerKind},
		"zero gen":       {LayerKindMLKEM768, 0, kid, ErrInvalidLayerGeneration},
		"gen over range": {LayerKindMLKEM768, LastLayerGeneration + 1, kid, ErrInvalidLayerGeneration},
		"zero kid":       {LayerKindMLKEM768, 1, LayerKeyID{}, ErrInvalidLayerKeyID},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewLayerKeyAnnouncement(tc.kind, tc.gen, tc.kid); !errors.Is(err, tc.want) {
				t.Fatalf("NewLayerKeyAnnouncement = %v, want %v", err, tc.want)
			}
		})
	}
	// A generation above this build's limit is still a well-formed
	// announcement: a newer owner may list it, and only the build decides
	// whether it can use it.
	if _, err := NewLayerKeyAnnouncement(LayerKindMLKEM768, MaxSupportedLayerGen+1, kid); err != nil {
		t.Fatalf("an unsupported but valid generation was refused: %v", err)
	}
}

func TestLayerKeyAnnouncementNamesOnlyItsKey(t *testing.T) {
	announcement := testLayerKeyAnnouncement(t, 1, "ek")
	key, err := NewLayerPublicKey(LayerKindMLKEM768, 1, []byte("ek"))
	if err != nil {
		t.Fatal(err)
	}
	if !announcement.Names(key) {
		t.Fatal("the announced key was refused")
	}
	other, err := NewLayerPublicKey(LayerKindMLKEM768, 1, []byte("other"))
	if err != nil {
		t.Fatal(err)
	}
	if announcement.Names(other) {
		t.Fatal("a key with another kid was accepted")
	}
	otherGen, err := NewLayerPublicKey(LayerKindMLKEM768, 2, []byte("ek"))
	if err != nil {
		t.Fatal(err)
	}
	if announcement.Names(otherGen) {
		t.Fatal("a key of another generation was accepted")
	}
	forged := key
	forged.EK = []byte("swapped after the id was computed")
	if announcement.Names(forged) {
		t.Fatal("a key whose ek no longer hashes to its kid was accepted")
	}
}

// TestRecordLayerKeysStatesAreExplicit: absent, declared-without-kind and
// damaged are three different answers, and the zero value is never read as
// "no keys" — it is unknown.
func TestRecordLayerKeysStatesAreExplicit(t *testing.T) {
	cases := map[string]struct {
		keys     RecordLayerKeys
		presence RecordLayerKeysPresence
		state    LayerKindKeysState
	}{
		"absent field":       {AbsentRecordLayerKeys(), RecordLayerKeysAbsent, LayerKindKeysNone},
		"empty list":         {DeclaredRecordLayerKeys(nil, nil), RecordLayerKeysDeclared, LayerKindKeysNone},
		"damaged field":      {DamagedRecordLayerKeys(), RecordLayerKeysDamaged, LayerKindKeysUnknown},
		"zero value":         {RecordLayerKeys{}, RecordLayerKeysUnset, LayerKindKeysUnknown},
		"damaged kind":       {DeclaredRecordLayerKeys(nil, []LayerKind{LayerKindMLKEM768}), RecordLayerKeysDeclared, LayerKindKeysUnknown},
		"listed":             {DeclaredRecordLayerKeys([]LayerKeyAnnouncement{testLayerKeyAnnouncement(t, 1, "ek")}, nil), RecordLayerKeysDeclared, LayerKindKeysListed},
		"listed and damaged": {DeclaredRecordLayerKeys([]LayerKeyAnnouncement{testLayerKeyAnnouncement(t, 1, "ek")}, []LayerKind{LayerKindMLKEM768}), RecordLayerKeysDeclared, LayerKindKeysUnknown},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := tc.keys.Presence(); got != tc.presence {
				t.Fatalf("Presence() = %v, want %v", got, tc.presence)
			}
			kind := tc.keys.ForKind(LayerKindMLKEM768)
			if got := kind.State(); got != tc.state {
				t.Fatalf("ForKind(mlkem768).State() = %v, want %v", got, tc.state)
			}
			if tc.state != LayerKindKeysListed {
				if _, ok := kind.BestSupported(); ok {
					t.Fatal("a kind without a usable statement offered a key")
				}
				if len(kind.Keys()) != 0 {
					t.Fatalf("a kind in state %v lists %d keys", kind.State(), len(kind.Keys()))
				}
			}
		})
	}
}

// TestRecordLayerKeysDuplicateGenerationDamagesTheKind: two statements about
// one (kind, gen) — even identical ones — leave the kind unknown, because a
// key of one generation is stated exactly once.
func TestRecordLayerKeysDuplicateGenerationDamagesTheKind(t *testing.T) {
	first := testLayerKeyAnnouncement(t, 1, "ek")
	for name, second := range map[string]LayerKeyAnnouncement{
		"same kid":  first,
		"other kid": testLayerKeyAnnouncement(t, 1, "other"),
	} {
		t.Run(name, func(t *testing.T) {
			keys := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{first, second}, nil)
			if got := keys.ForKind(LayerKindMLKEM768).State(); got != LayerKindKeysUnknown {
				t.Fatalf("state = %v, want unknown", got)
			}
		})
	}
}

// TestRecordLayerKeysInvalidAnnouncementDamagesItsKind: a constructor fed
// an announcement that is not valid treats it as damage, never as a key.
func TestRecordLayerKeysInvalidAnnouncementDamagesItsKind(t *testing.T) {
	invalid := LayerKeyAnnouncement{Kind: LayerKindMLKEM768, Gen: 0, KID: LayerKeyIDOf([]byte("ek"))}
	keys := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{invalid}, nil)
	if got := keys.ForKind(LayerKindMLKEM768).State(); got != LayerKindKeysUnknown {
		t.Fatalf("state = %v, want unknown", got)
	}
}

func TestRecordLayerKeysBestSupportedSkipsNewerGenerations(t *testing.T) {
	current := testLayerKeyAnnouncement(t, MaxSupportedLayerGen, "current")
	newer := testLayerKeyAnnouncement(t, MaxSupportedLayerGen+1, "newer")
	keys := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{newer, current}, nil)
	kind := keys.ForKind(LayerKindMLKEM768)
	if kind.State() != LayerKindKeysListed {
		t.Fatalf("state = %v, want listed", kind.State())
	}
	best, ok := kind.BestSupported()
	if !ok || best != current {
		t.Fatalf("BestSupported() = %+v, %v; want the newest generation this build reads", best, ok)
	}
	if got := kind.Keys(); !slices.Equal(got, []LayerKeyAnnouncement{current, newer}) {
		t.Fatalf("Keys() = %+v, want generation order", got)
	}

	onlyNewer := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{newer}, nil).ForKind(LayerKindMLKEM768)
	if onlyNewer.State() != LayerKindKeysListed {
		t.Fatalf("a record listing only a newer generation is state %v, want listed", onlyNewer.State())
	}
	if _, ok := onlyNewer.BestSupported(); ok {
		t.Fatal("a generation above MaxSupportedLayerGen was offered as usable")
	}
}

func TestRecordLayerKeysKeysAreACopy(t *testing.T) {
	keys := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{testLayerKeyAnnouncement(t, 1, "ek")}, nil)
	listed := keys.ForKind(LayerKindMLKEM768).Keys()
	listed[0].Gen = 9
	if keys.ForKind(LayerKindMLKEM768).Keys()[0].Gen != 1 {
		t.Fatal("Keys() handed out the record's own storage")
	}
}

// TestDecideLayerKeyPin: the kid of one (kind, gen) is written once and
// never replaced — another kid for a pinned generation is a conflict, not an
// update.
func TestDecideLayerKeyPin(t *testing.T) {
	pinned := LayerKeyIDOf([]byte("pinned"))
	other := LayerKeyIDOf([]byte("other"))
	cases := map[string]struct {
		pinned      LayerKeyID
		pinnedKnown bool
		incoming    LayerKeyID
		want        LayerKeyPinOutcome
	}{
		"nothing pinned": {LayerKeyID{}, false, other, LayerKeyPinFirst},
		"same kid":       {pinned, true, pinned, LayerKeyPinUnchanged},
		"another kid":    {pinned, true, other, LayerKeyPinConflict},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := DecideLayerKeyPin(tc.pinned, tc.pinnedKnown, tc.incoming)
			if got != tc.want {
				t.Fatalf("DecideLayerKeyPin = %v, want %v", got, tc.want)
			}
			if got.Keeps() != (tc.want != LayerKeyPinFirst) {
				t.Fatalf("%v.Keeps() = %v", got, got.Keeps())
			}
		})
	}
}

// TestRecordLayerKeysSameStatement: two readings state the same thing only
// when both say it explicitly; the zero value states nothing and matches
// nothing, itself included.
func TestRecordLayerKeysSameStatement(t *testing.T) {
	kidA, kidB := LayerKeyIDOf([]byte("a")), LayerKeyIDOf([]byte("b"))
	one := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{{Kind: LayerKindMLKEM768, Gen: 1, KID: kidA}}, nil)
	same := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{{Kind: LayerKindMLKEM768, Gen: 1, KID: kidA}}, nil)
	otherKID := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{{Kind: LayerKindMLKEM768, Gen: 1, KID: kidB}}, nil)
	twoGens := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{{Kind: LayerKindMLKEM768, Gen: 2, KID: kidB}, {Kind: LayerKindMLKEM768, Gen: 1, KID: kidA}}, nil)
	twoGensReordered := DeclaredRecordLayerKeys([]LayerKeyAnnouncement{{Kind: LayerKindMLKEM768, Gen: 1, KID: kidA}, {Kind: LayerKindMLKEM768, Gen: 2, KID: kidB}}, nil)
	damagedKind := DeclaredRecordLayerKeys(nil, []LayerKind{LayerKindMLKEM768})
	empty := DeclaredRecordLayerKeys(nil, nil)
	cases := []struct {
		name string
		a, b RecordLayerKeys
		want bool
	}{
		{"absent", AbsentRecordLayerKeys(), AbsentRecordLayerKeys(), true},
		{"damaged", DamagedRecordLayerKeys(), DamagedRecordLayerKeys(), true},
		{"same keys", one, same, true},
		{"order is not content", twoGens, twoGensReordered, true},
		{"empty list", empty, DeclaredRecordLayerKeys(nil, nil), true},
		{"zero value", RecordLayerKeys{}, RecordLayerKeys{}, false},
		{"zero and absent", RecordLayerKeys{}, AbsentRecordLayerKeys(), false},
		{"absent and empty list", AbsentRecordLayerKeys(), empty, false},
		{"absent and damaged", AbsentRecordLayerKeys(), DamagedRecordLayerKeys(), false},
		{"another kid", one, otherKID, false},
		{"one generation more", one, twoGens, false},
		{"damaged kind", empty, damagedKind, false},
	}
	for _, tc := range cases {
		if got := tc.a.SameStatement(tc.b); got != tc.want {
			t.Errorf("%s: SameStatement = %v, want %v", tc.name, got, tc.want)
		}
		if got := tc.b.SameStatement(tc.a); got != tc.want {
			t.Errorf("%s (reversed): SameStatement = %v, want %v", tc.name, got, tc.want)
		}
	}
}
