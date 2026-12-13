package desktop

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
)

// TestLayeredDeliveryNoticeIsDueOnceAfterAMigration: the notice is due after
// the run that migrated an existing database through the layered-delivery
// format, stays shown once shown, and is never due on a fresh install.
func TestLayeredDeliveryNoticeIsDueOnceAfterAMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prefs.json")
	fresh, err := LoadPreferences(path)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.noteLayeredDeliveryUpgrade(false) || fresh.layeredDeliveryNoticeDue() {
		t.Fatal("a fresh install has a database-upgrade notice due")
	}

	if !fresh.noteLayeredDeliveryUpgrade(true) || !fresh.layeredDeliveryNoticeDue() {
		t.Fatal("the run that migrated the database has no notice due")
	}
	if err := fresh.Save(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := LoadPreferences(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.layeredDeliveryNoticeDue() {
		t.Fatal("a due notice was lost across a restart before it was shown")
	}

	reloaded.markLayeredDeliveryNoticeShown()
	if reloaded.layeredDeliveryNoticeDue() {
		t.Fatal("a shown notice is still due")
	}
	if reloaded.noteLayeredDeliveryUpgrade(true) {
		t.Fatal("a shown notice became due again")
	}
	if err := reloaded.Save(); err != nil {
		t.Fatal(err)
	}
	again, err := LoadPreferences(path)
	if err != nil {
		t.Fatal(err)
	}
	if again.layeredDeliveryNoticeDue() {
		t.Fatal("a shown notice is due again after a restart")
	}
}

// TestLayeredDeliveryNoticeRefusesAnUnknownState: a value that is neither
// state does not load as one, in either direction.
func TestLayeredDeliveryNoticeRefusesAnUnknownState(t *testing.T) {
	var notice layeredDeliveryNotice
	if err := json.Unmarshal([]byte(`"maybe"`), &notice); !errors.Is(err, errInvalidLayeredDeliveryNotice) {
		t.Fatalf("decode of an unknown state: %v", err)
	}
	if _, err := json.Marshal(layeredDeliveryNotice("maybe")); !errors.Is(err, errInvalidLayeredDeliveryNotice) {
		t.Fatalf("encode of an unknown state: %v", err)
	}
	for _, state := range []layeredDeliveryNotice{layeredDeliveryNoticeDue, layeredDeliveryNoticeShown} {
		encoded, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		var decoded layeredDeliveryNotice
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded != state {
			t.Fatalf("round trip of %q: %q, %v", state, decoded, err)
		}
	}
}
