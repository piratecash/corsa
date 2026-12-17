//go:build windows

package secretfile

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/testutil/fsprobe"
)

func TestWindowsDurableReplaceReopenAndRemove(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	for _, value := range []string{"initial", "replacement"} {
		if outcome, err := dir.DurableWrite("guard", []byte(value)); err != nil || outcome != DurableCommitted {
			t.Fatalf("write %v %v", outcome, err)
		}
		assertOwnerOnly(t, "durable guard", filepath.Join(path, "guard"))
		reopened := openDir(t, path)
		file, err := reopened.OpenFileForRead("guard")
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(file)
		if err := errors.Join(err, file.Close()); err != nil || string(raw) != value {
			t.Fatalf("read %q %v", raw, err)
		}
	}
	for range 2 {
		if outcome, err := dir.DurableRemove("guard"); err != nil || outcome != DurableCommitted {
			t.Fatalf("remove %v %v", outcome, err)
		}
		if _, err := dir.Lstat("guard"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("guard still present: %v", err)
		}
	}
}

func TestWindowsDurablePreflightRequiresWritableDirectory(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	if err := dir.Write("main", []byte("old")); err != nil {
		t.Fatal(err)
	}
	denyOwnerWrites(t, path)
	if err := dir.DurablePreflight(); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("preflight %v", err)
	}
	if outcome, err := dir.DurableWrite("main", []byte("new")); outcome != DurableNotCommitted || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("write %v %v", outcome, err)
	}
	if outcome, err := dir.DurableRemove("main"); outcome != DurableNotCommitted || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("remove %v %v", outcome, err)
	}
	if raw, err := dir.ReadFile("main"); err != nil || string(raw) != "old" {
		t.Fatalf("preflight failure changed main %q %v", raw, err)
	}
}

func TestWindowsRegularReaderRejectsDirectoryAndStreams(t *testing.T) {
	path := t.TempDir()
	dir := openDir(t, path)
	if err := dir.Write("guard", []byte("protected")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"nested", "guard::$DATA", "NUL"} {
		if file, err := dir.OpenFileForRead(name); err == nil {
			_ = file.Close()
			t.Errorf("accepted %q", name)
		}
	}
}

func TestWindowsRegularReaderRejectsInRootSymlink(t *testing.T) {
	fsprobe.RequireSymlinks(t)
	path := t.TempDir()
	dir := openDir(t, path)
	if err := dir.Write("guard", []byte("protected")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("guard", filepath.Join(path, "link")); err != nil {
		t.Fatal(err)
	}
	if file, err := dir.OpenFileForRead("link"); err == nil {
		_ = file.Close()
		t.Fatal("followed symlink")
	}
}

func TestWindowsDurablePublishedFileSyncFailure(t *testing.T) {
	dir := openDir(t, t.TempDir())
	injected := errors.New("published file flush failed")
	dir.durableFault = func(step durableStep) error {
		if step == durablePublishedFileSync {
			return injected
		}
		return nil
	}
	if outcome, err := dir.DurableWrite("guard", []byte("new")); outcome != DurableIndeterminate || !errors.Is(err, injected) {
		t.Fatalf("write %v %v", outcome, err)
	}
	if raw, err := dir.ReadFile("guard"); err != nil || string(raw) != "new" {
		t.Fatalf("published file %q %v", raw, err)
	}
}
