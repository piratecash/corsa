package domain

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestOptionalStatesPresenceExplicitly(t *testing.T) {
	absent := None[IdentityRecordSeq]()
	if _, present := absent.Get(); present || absent.Present() {
		t.Fatal("None reports a value")
	}
	// Zero is a value like any other once it is stated.
	zero := Some(IdentityRecordSeq(0))
	if value, present := zero.Get(); !present || value != 0 || !zero.Present() {
		t.Fatalf("Some(0) = %v, %v", value, present)
	}
	var unset Optional[IdentityRecordSeq]
	if unset.Present() {
		t.Fatal("the zero Optional reports a value")
	}
}

func TestLayerRequirementStanding(t *testing.T) {
	never := LayerNeverRequired()
	if _, required := never.Required(); required {
		t.Fatal("never required reports a requirement")
	}
	if _, released := never.Released(); released {
		t.Fatal("never required reports a release")
	}

	active := LayerRequiredSince(7)
	if seq, required := active.Required(); !required || seq != 7 {
		t.Fatalf("required = %d, %v", seq, required)
	}
	if _, released := active.Released(); released {
		t.Fatal("an active requirement reports a release")
	}

	released := LayerRequirementReleasedAt(9)
	if _, required := released.Required(); required {
		t.Fatal("a released requirement still requires the kind")
	}
	if seq, ok := released.Released(); !ok || seq != 9 {
		t.Fatalf("released = %d, %v", seq, ok)
	}

	var unset LayerRequirementStanding
	if unset.Valid() || !never.Valid() || !active.Valid() || !released.Valid() {
		t.Fatal("validity of the standings is wrong")
	}
	if _, required := unset.Required(); required {
		t.Fatal("the zero standing requires the kind")
	}
}

func TestLayerKeyPinsAreValidatedAndAnswerTheBestSupported(t *testing.T) {
	kid1 := LayerKeyIDOf([]byte("generation one"))
	kid2 := LayerKeyIDOf([]byte("generation two"))

	pins, err := NewLayerKeyPins(map[LayerGeneration]LayerKeyID{1: kid1, 2: kid2})
	if err != nil {
		t.Fatalf("NewLayerKeyPins: %v", err)
	}
	if got, ok := pins.Pinned(1); !ok || got != kid1 {
		t.Fatalf("Pinned(1) = %v, %v", got, ok)
	}
	if _, ok := pins.Pinned(3); ok {
		t.Fatal("an unpinned generation reports a pin")
	}
	// Generation 2 is above what this build reads: pinned, never used.
	gen, kid, ok := pins.BestSupported()
	if !ok || gen != 2 || kid != kid2 {
		t.Fatalf("BestSupported = %d, %v, %v", gen, kid, ok)
	}
	if _, _, ok := (LayerKeyPins{}).BestSupported(); ok {
		t.Fatal("empty pins report a best generation")
	}

	for name, bad := range map[string]map[LayerGeneration]LayerKeyID{
		"zero generation": {0: kid1},
		"zero key id":     {1: {}},
	} {
		if _, err := NewLayerKeyPins(bad); err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}

	// The pins are a copy: the caller's map cannot rewrite them afterwards.
	source := map[LayerGeneration]LayerKeyID{1: kid1}
	copied, err := NewLayerKeyPins(source)
	if err != nil {
		t.Fatal(err)
	}
	source[1] = kid2
	if got, _ := copied.Pinned(1); got != kid1 {
		t.Fatal("pins follow the caller's map")
	}
}

func TestContactLayerRequirementKeyIsValidated(t *testing.T) {
	self := PeerIdentityFromWire("aabbccdd11223344aabbccdd11223344aabbccdd")
	peer := PeerIdentityFromWire("1122334455667788112233445566778811223344")
	key, err := NewContactLayerRequirementKey("corsa", self, peer, LayerKindMLKEM768)
	if err != nil || key.Network != "corsa" || key.Self != self || key.Peer != peer || key.Kind != LayerKindMLKEM768 {
		t.Fatalf("key = %+v, %v", key, err)
	}
	for name, build := range map[string]func() error{
		"empty network": func() error { _, err := NewContactLayerRequirementKey("", self, peer, LayerKindMLKEM768); return err },
		"zero self": func() error {
			_, err := NewContactLayerRequirementKey("corsa", PeerIdentity{}, peer, LayerKindMLKEM768)
			return err
		},
		"zero peer": func() error {
			_, err := NewContactLayerRequirementKey("corsa", self, PeerIdentity{}, LayerKindMLKEM768)
			return err
		},
		"self as peer": func() error {
			_, err := NewContactLayerRequirementKey("corsa", self, self, LayerKindMLKEM768)
			return err
		},
		"classic kind": func() error {
			_, err := NewContactLayerRequirementKey("corsa", self, peer, LayerKindClassic)
			return err
		},
		"unregistered": func() error { _, err := NewContactLayerRequirementKey("corsa", self, peer, LayerKind(9)); return err },
	} {
		if err := build(); !errors.Is(err, ErrInvalidContactLayerRequirement) {
			t.Fatalf("%s: %v, want ErrInvalidContactLayerRequirement", name, err)
		}
	}
}

func TestContactLayerRequirementStatesEveryOptionalExplicitly(t *testing.T) {
	self := PeerIdentityFromWire("aabbccdd11223344aabbccdd11223344aabbccdd")
	peer := PeerIdentityFromWire("1122334455667788112233445566778811223344")
	key, err := NewContactLayerRequirementKey("corsa", self, peer, LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}

	fresh := NewContactLayerRequirement(key)
	if _, required := fresh.Standing.Required(); required {
		t.Fatal("a new requirement requires the kind")
	}
	if _, present := fresh.CachedKey.Get(); present {
		t.Fatal("a new requirement carries a key")
	}
	if _, downgraded := fresh.Downgraded.Get(); downgraded {
		t.Fatal("a new requirement is downgraded")
	}
	if _, negative := fresh.LastNegative.Get(); negative {
		t.Fatal("a new requirement carries a negative signal")
	}
	if fresh.CheckedAt.Valid() || fresh.HasKeyConflict() || fresh.ClassicUntilKeys || fresh.FileKeyRequired {
		t.Fatalf("a new requirement is not empty: %+v", fresh)
	}
	if _, _, ok := fresh.BestPinned(); ok {
		t.Fatal("a new requirement has a best generation")
	}

	ek := bytes.Repeat([]byte{7}, 1184)
	cached, err := NewLayerPublicKey(LayerKindMLKEM768, 1, ek)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := NewLayerKeyPins(map[LayerGeneration]LayerKeyID{1: cached.KID})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	full := fresh
	full.Standing = LayerRequiredSince(4)
	full.Pins = pins
	full.CachedKey = Some(cached)
	full.Downgraded = Some(IdentityRecordSeq(6))
	full.LastNegative = Some(NegativeLayerSignal{Seq: 6, At: at})
	full.KeyConflicts = 2
	full.CheckedAt = TimeOf(at)

	if gen, kid, ok := full.BestPinned(); !ok || gen != 1 || kid != cached.KID {
		t.Fatalf("BestPinned = %d, %v, %v", gen, kid, ok)
	}
	if !full.HasKeyConflict() {
		t.Fatal("a counted conflict is not reported")
	}
	if signal, ok := full.LastNegative.Get(); !ok || signal.Seq != 6 || !signal.At.Equal(at) {
		t.Fatalf("negative signal = %+v, %v", signal, ok)
	}
}

func TestContactLayerRequirementValidate(t *testing.T) {
	self := PeerIdentityFromWire("aabbccdd11223344aabbccdd11223344aabbccdd")
	peer := PeerIdentityFromWire("1122334455667788112233445566778811223344")
	key, err := NewContactLayerRequirementKey("corsa", self, peer, LayerKindMLKEM768)
	if err != nil {
		t.Fatal(err)
	}
	if err := NewContactLayerRequirement(key).Validate(); err != nil {
		t.Fatalf("a new requirement is invalid: %v", err)
	}

	unset := NewContactLayerRequirement(key)
	unset.Standing = LayerRequirementStanding{}
	badKey := NewContactLayerRequirement(key)
	badKey.Key.Kind = LayerKindClassic
	cached, err := NewLayerPublicKey(LayerKindMLKEM768, 1, bytes.Repeat([]byte{7}, 1184))
	if err != nil {
		t.Fatal(err)
	}
	tampered := NewContactLayerRequirement(key)
	cached.EK = bytes.Repeat([]byte{8}, 1184)
	tampered.CachedKey = Some(cached)
	for name, requirement := range map[string]ContactLayerRequirement{
		"unset standing":     unset,
		"classic key":        badKey,
		"tampered cache key": tampered,
	} {
		if err := requirement.Validate(); !errors.Is(err, ErrInvalidContactLayerRequirement) {
			t.Fatalf("%s: %v, want ErrInvalidContactLayerRequirement", name, err)
		}
	}
}
