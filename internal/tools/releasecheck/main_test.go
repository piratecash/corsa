package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/config"
)

func TestReleaseTagAndNotes(t *testing.T) {
	dir := t.TempDir()
	tag := "v" + config.CorsaVersion
	path := filepath.Join(dir, "RELEASE-"+tag+".md")
	if err := checkRelease(dir, tag); !os.IsNotExist(err) {
		t.Fatalf("missing notes: %v", err)
	}
	if err := os.WriteFile(path, []byte(" \n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkRelease(dir, tag); err == nil {
		t.Fatal("accepted empty notes")
	}
	if err := os.WriteFile(path, []byte("# Release notes"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkRelease(dir, tag); err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{"", config.CorsaVersion, tag + "0", tag + "-rc1", "v0" + config.CorsaVersion} {
		if err := checkRelease(dir, other); err == nil || os.IsNotExist(err) {
			t.Errorf("expected a version mismatch for %q, got %v", other, err)
		}
	}
}
