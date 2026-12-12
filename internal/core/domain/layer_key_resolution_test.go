package domain

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestLayerKeyPinsWithWritesOnlyTheFirstPin(t *testing.T) {
	kid1 := LayerKeyIDOf([]byte("generation one"))
	other := LayerKeyIDOf([]byte("another key for generation one"))

	empty := LayerKeyPins{}
	pinned, outcome, err := empty.With(1, kid1)
	if err != nil || outcome != LayerKeyPinFirst {
		t.Fatalf("first pin = %s, %v", outcome, err)
	}
	if got, ok := pinned.Pinned(1); !ok || got != kid1 {
		t.Fatalf("Pinned(1) = %v, %v", got, ok)
	}
	// Pins are values: the source is not changed by a pin made from it.
	if _, ok := empty.Pinned(1); ok {
		t.Fatal("With changed the pins it was called on")
	}

	same, outcome, err := pinned.With(1, kid1)
	if err != nil || outcome != LayerKeyPinUnchanged {
		t.Fatalf("repeated pin = %s, %v", outcome, err)
	}
	if got, _ := same.Pinned(1); got != kid1 {
		t.Fatal("a repeated pin changed the pinned id")
	}

	kept, outcome, err := pinned.With(1, other)
	if err != nil || outcome != LayerKeyPinConflict {
		t.Fatalf("conflicting pin = %s, %v", outcome, err)
	}
	if got, _ := kept.Pinned(1); got != kid1 {
		t.Fatal("a conflicting id replaced the pin")
	}

	for name, attempt := range map[string]func() error{
		"zero generation": func() error { _, _, err := empty.With(0, kid1); return err },
		"zero key id":     func() error { _, _, err := empty.With(1, LayerKeyID{}); return err },
	} {
		if err := attempt(); !errors.Is(err, ErrInvalidContactLayerRequirement) {
			t.Fatalf("%s: %v, want ErrInvalidContactLayerRequirement", name, err)
		}
	}
}

func TestLayerKeyPinsByGenerationIsACopy(t *testing.T) {
	kid1 := LayerKeyIDOf([]byte("generation one"))
	pins, err := NewLayerKeyPins(map[LayerGeneration]LayerKeyID{1: kid1})
	if err != nil {
		t.Fatal(err)
	}
	listed := pins.ByGeneration()
	if len(listed) != 1 || listed[1] != kid1 {
		t.Fatalf("ByGeneration = %v", listed)
	}
	listed[1] = LayerKeyIDOf([]byte("rewritten"))
	if got, _ := pins.Pinned(1); got != kid1 {
		t.Fatal("ByGeneration exposed the pins to the caller")
	}
}

func TestLayerKeyRequestIsValidated(t *testing.T) {
	peer := PeerIdentityFromWire("1122334455667788112233445566778811223344")
	kid := LayerKeyIDOf([]byte("pinned"))
	pinned := LayerKeyAnnouncement{Kind: LayerKindMLKEM768, Gen: 1, KID: kid}

	request, err := NewLayerKeyRequest("corsa", peer, LayerKindMLKEM768, Some(pinned))
	if err != nil {
		t.Fatalf("NewLayerKeyRequest: %v", err)
	}
	if got, ok := request.Pinned.Get(); !ok || got != pinned {
		t.Fatalf("pinned = %+v, %v", got, ok)
	}
	if _, err := NewLayerKeyRequest("corsa", peer, LayerKindMLKEM768, None[LayerKeyAnnouncement]()); err != nil {
		t.Fatalf("a request without a pin is refused: %v", err)
	}

	for name, attempt := range map[string]func() error{
		"empty network": func() error {
			_, err := NewLayerKeyRequest("", peer, LayerKindMLKEM768, None[LayerKeyAnnouncement]())
			return err
		},
		"zero peer": func() error {
			_, err := NewLayerKeyRequest("corsa", PeerIdentity{}, LayerKindMLKEM768, None[LayerKeyAnnouncement]())
			return err
		},
		"classic kind": func() error {
			_, err := NewLayerKeyRequest("corsa", peer, LayerKindClassic, None[LayerKeyAnnouncement]())
			return err
		},
		"pin of another kind": func() error {
			_, err := NewLayerKeyRequest("corsa", peer, LayerKindMLKEM768, Some(LayerKeyAnnouncement{Kind: LayerKindClassic, Gen: 1, KID: kid}))
			return err
		},
		"pin without an id": func() error {
			_, err := NewLayerKeyRequest("corsa", peer, LayerKindMLKEM768, Some(LayerKeyAnnouncement{Kind: LayerKindMLKEM768, Gen: 1}))
			return err
		},
	} {
		if err := attempt(); !errors.Is(err, ErrInvalidLayerKeyRequest) {
			t.Fatalf("%s: %v, want ErrInvalidLayerKeyRequest", name, err)
		}
	}
}

func TestLayerKeyResultStatesEveryPartExplicitly(t *testing.T) {
	var nothing LayerKeyResult
	if nothing.Record.Present() || nothing.Key.Present() || nothing.LiveAnswer().Valid() {
		t.Fatal("the zero result states a record, a key or a live answer")
	}

	at := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	stored := VerifiedRecordView{
		Peer:      PeerIdentityFromWire("1122334455667788112233445566778811223344"),
		Seq:       3,
		LayerKeys: AbsentRecordLayerKeys(),
		StoredAt:  at,
	}
	fromStore := LayerKeyResult{Record: Some(stored)}
	if fromStore.LiveAnswer().Valid() {
		t.Fatal("a record read from the trust store reports a live answer")
	}

	live := stored
	live.LiveAnswer = TimeOf(at)
	key, err := NewLayerPublicKey(LayerKindMLKEM768, 1, bytes.Repeat([]byte{3}, 1184))
	if err != nil {
		t.Fatal(err)
	}
	answered := LayerKeyResult{Record: Some(live), Key: Some(key)}
	if got := answered.LiveAnswer(); !got.Valid() || !got.Time().Equal(at) {
		t.Fatalf("live answer = %v", got)
	}
	if got, ok := answered.Key.Get(); !ok || got.KID != key.KID {
		t.Fatal("the key is not stated")
	}
}
