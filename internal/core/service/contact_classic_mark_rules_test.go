package service

import (
	"errors"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_classic_mark_rules_test.go pins the rules of the user's mark
// "classic until it has keys" (docs/protocol/layered-encryption.md,
// "Contact layer requirement"): the mark is set only while the layer is not
// required, it is the user's to take back, and the record that ends it is
// one that makes the layer required.

func TestClassicMarkIsSetOnlyWhileTheLayerIsNotRequired(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	unknown := domain.NewContactLayerRequirement(ruleTestKey(t))
	required, err := mergePositiveLayerRecord(unknown, 5, []domain.LayerKeyAnnouncement{announcementOfKey(key)}, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	released, changed := releaseLayerRequirement(required.next, 5)
	if !changed {
		t.Fatal("fixture: the requirement was not released")
	}

	for name, current := range map[string]domain.ContactLayerRequirement{"never required": unknown, "released": released} {
		marked, err := withClassicMark(current)
		if err != nil {
			t.Fatalf("%s: mark refused: %v", name, err)
		}
		if !marked.ClassicUntilKeys {
			t.Fatalf("%s: the mark was not set", name)
		}
		kid, pinned := marked.Pins.Pinned(1)
		if wantKID, wantPinned := current.Pins.Pinned(1); marked.Standing != current.Standing || kid != wantKID || pinned != wantPinned {
			t.Fatalf("%s: the mark changed more than itself", name)
		}
	}

	refused, err := withClassicMark(required.next)
	if !errors.Is(err, domain.ErrContactLayerRequired) {
		t.Fatalf("mark of a required contact = %v, want ErrContactLayerRequired", err)
	}
	if refused.ClassicUntilKeys {
		t.Fatal("a refused mark was set")
	}
}

func TestClassicMarkIsTakenBackByTheUser(t *testing.T) {
	marked, err := withClassicMark(domain.NewContactLayerRequirement(ruleTestKey(t)))
	if err != nil {
		t.Fatal(err)
	}
	if withoutClassicMark(marked).ClassicUntilKeys {
		t.Fatal("the mark survived its removal")
	}
}

// A released requirement comes back only with a record above the release:
// a record at or below it does not require the layer, so it does not end
// the mark the user set after releasing it either.
func TestClassicMarkEndsOnlyWithARecordThatRequiresTheLayer(t *testing.T) {
	key := ruleTestLayerKey(t, 1)
	announced := []domain.LayerKeyAnnouncement{announcementOfKey(key)}
	required, err := mergePositiveLayerRecord(domain.NewContactLayerRequirement(ruleTestKey(t)), 5, announced, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	released, _ := releaseLayerRequirement(required.next, 5)
	marked, err := withClassicMark(released)
	if err != nil {
		t.Fatal(err)
	}

	old, err := mergePositiveLayerRecord(marked, 5, announced, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if !old.next.ClassicUntilKeys {
		t.Fatal("a record the release already covered ended the mark")
	}
	newer, err := mergePositiveLayerRecord(marked, 6, announced, ruleTestNow)
	if err != nil {
		t.Fatal(err)
	}
	if _, isRequired := newer.next.Standing.Required(); !isRequired || newer.next.ClassicUntilKeys {
		t.Fatal("a record above the release did not require the layer and end the mark")
	}
}
