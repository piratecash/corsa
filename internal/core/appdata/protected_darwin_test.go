//go:build !ios

package appdata

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

func profilePaths(t *testing.T) (string, string, string) {
	t.Helper()
	root := t.TempDir()
	group := filepath.Join(root, "Group Containers", "TESTTEAM01.chat.corsa")
	if err := os.MkdirAll(group, 0o700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(root, "Application Support", "CorsaCore"), group, filepath.Join(group, "CorsaCore")
}

func putFixture(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateProfileAtomic(t *testing.T) {
	for _, resume := range []bool{false, true} {
		legacy, group, target := profilePaths(t)
		names := []string{"identity-64646.json", "state.db", "state.db-wal", "state.db-shm",
			"downloads/вложение", "identity-backups/saved", "corsa.log", "stderr.log", "crash-test.log"}
		for _, name := range names {
			putFixture(t, filepath.Join(legacy, name))
		}
		before, err := os.Stat(legacy)
		if err != nil {
			t.Fatal(err)
		}
		if resume {
			symlinkOrSkip(t, target, target)
		}
		for range 2 {
			got, err := migrateProfile(legacy, group)
			if err != nil || got != target {
				t.Fatalf("migration: %s %v", got, err)
			}
			after, err := os.Lstat(target)
			if err != nil || !os.SameFile(before, after) {
				t.Fatalf("did not preserve directory inode: %v", err)
			}
			link, err := os.Readlink(legacy)
			if err != nil || link != target {
				t.Fatalf("old path: %q %v", link, err)
			}
			for _, name := range names {
				data, err := os.ReadFile(filepath.Join(legacy, name))
				if err != nil || string(data) != "fixture" {
					t.Fatalf("lost %s: %v", name, err)
				}
			}
		}
		if err := requireReachableLinkTarget(legacy); !errors.Is(err, ErrProtection) {
			t.Fatalf("unprotected downgrade accepted link: %v", err)
		}
	}
}

func TestMigrateProfileSQLite(t *testing.T) {
	legacy, group, target := profilePaths(t)
	cfg := storage.Config{ExplicitPath: filepath.Join(legacy, "state.db"), Owner: domain.PeerIdentity{1}, Catalog: migrations.Catalog()}
	db, err := storage.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := migrateProfile(legacy, group); err != nil {
		t.Fatal(err)
	}
	cfg.ExplicitPath = filepath.Join(target, "state.db")
	reopened, err := storage.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if reopened.OpenedAtVersion() != db.SchemaVersion() || reopened.OpenedAtVersion() == 0 {
		t.Fatal("missing migrated schema")
	}
}

func TestCannotMigrateOpenDatabase(t *testing.T) {
	// POSIX record locks are process-wide. The competing migration must
	// run in another process to see SQLite's live locks.
	if root := os.Getenv("CORSA_TEST_BUSY_PROFILE"); root != "" {
		if err := checkLegacyProfile(root); err == nil || err.Error() != "close all running copies of Corsa before migrating the profile" {
			t.Fatalf("expected refusal for live database, got %v", err)
		}
		return
	}
	legacy, _, _ := profilePaths(t)
	db, err := storage.Open(context.Background(), storage.Config{ExplicitPath: filepath.Join(legacy, "state.db"), Owner: domain.PeerIdentity{1}, Catalog: migrations.Catalog()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCannotMigrateOpenDatabase$")
	cmd.Env = append(os.Environ(), "CORSA_TEST_BUSY_PROFILE="+legacy)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v %s", err, out)
	}
}

func TestMigrateNewAndMissing(t *testing.T) {
	legacy, group, target := profilePaths(t)
	if _, err := migrateProfile(legacy, group); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(legacy); err != nil {
		t.Fatal(err)
	}
	putFixture(t, filepath.Join(target, "identity.json"))
	if _, err := migrateProfile(legacy, group); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(target, target+"-offline"); err != nil {
		t.Fatal(err)
	}
	if _, err := migrateProfile(legacy, group); err == nil {
		t.Fatal("replaced lost profile")
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestMigrateRefusesConflictAndAliases(t *testing.T) {
	for _, kind := range []string{"duplicate", "custom", "embedded", "hardlink", "target"} {
		t.Run(kind, func(t *testing.T) {
			legacy, group, target := profilePaths(t)
			identity := filepath.Join(legacy, "identity.json")
			putFixture(t, identity)
			switch kind {
			case "duplicate":
				putFixture(t, filepath.Join(target, "other"))
			case "custom":
				if err := os.Rename(legacy, legacy+"-vault"); err != nil {
					t.Fatal(err)
				}
				symlinkOrSkip(t, legacy+"-vault", legacy)
			case "embedded":
				symlinkOrSkip(t, t.TempDir(), filepath.Join(legacy, "downloads"))
			case "hardlink":
				if err := os.Link(identity, legacy+"-alias"); err != nil {
					t.Fatal(err)
				}
			case "target":
				symlinkOrSkip(t, t.TempDir(), target)
			}
			if _, err := migrateProfile(legacy, group); err == nil {
				t.Fatal("unsafe migration accepted")
			}
			if data, err := os.ReadFile(identity); err != nil || string(data) != "fixture" {
				t.Fatal("lost original profile")
			}
		})
	}
}

func TestProtectedLockAndOverrides(t *testing.T) {
	dir := t.TempDir()
	SetDir(dir)
	defer SetDir("")
	identity := filepath.Join(dir, "identity.json")
	first, err := lockProtected(identity)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Close() }()
	if second, err := lockProtected(identity); err == nil {
		_ = second.Close()
		t.Fatal("two owners")
	}
	if _, err := lockProtected(filepath.Join(dir, "..", "outside")); err == nil {
		t.Fatal("outside lock")
	}
	t.Setenv("CORSA_CHATLOG_DIR", dir)
	if err := anchorProtected(); err == nil {
		t.Fatal("accepted log override")
	}
}
