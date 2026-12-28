//go:build darwin && !ios && cgo

package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/appdata"
)

// Exercises the Corsa storage and logging paths, not the OS protection policy.
func TestProbeReopenAndRestore(t *testing.T) {
	root, logs, restored := t.TempDir(), t.TempDir(), t.TempDir()
	decoy := t.TempDir()
	for _, name := range []string{appdata.DataDirEnv, "CORSA_CHATLOG_DIR", "CORSA_STATE_DB_PATH"} {
		t.Setenv(name, decoy)
	}
	if err := probe(root, logs, true); err != nil {
		t.Fatal(err)
	}
	if err := probe(root, logs, true); !errors.Is(err, os.ErrExist) {
		t.Fatalf("repeated init: %v", err)
	}
	if err := probe(root, logs, false); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(restored, os.DirFS(root)); err != nil {
		t.Fatal(err)
	}
	if err := probe(restored, logs, false); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(decoy); err != nil || len(files) != 0 {
		t.Fatalf("unexpected writes to override: %v %v", files, err)
	}
	if files, err := os.ReadDir(logs); err != nil || len(files) != 1 {
		t.Fatalf("unexpected diagnostics: %v %v", files, err)
	}
	data, err := os.ReadFile(filepath.Join(logs, "corsa.log"))
	if err != nil || string(data) != "storage check passed\n" {
		t.Fatalf("unexpected external event: %q %v", data, err)
	}
}

func TestVerifyRequiresMatchingFixture(t *testing.T) {
	root, logs := t.TempDir(), t.TempDir()
	if err := probe(root, "", true); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "CorsaProbe")
	if err := os.WriteFile(filepath.Join(dir, "marker"), []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := probe(root, logs, false); err == nil {
		t.Fatal("accepted a different owner")
	}
	db := filepath.Join(dir, "state.db")
	if err := os.Remove(db); err != nil {
		t.Fatal(err)
	}
	if err := probe(root, logs, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing DB: %v", err)
	}
	if _, err := os.Stat(db); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verify recreated a missing DB: %v", err)
	}
	if files, err := os.ReadDir(logs); err != nil || len(files) != 0 {
		t.Fatalf("published diagnostics for failed verify: %v %v", files, err)
	}
}
