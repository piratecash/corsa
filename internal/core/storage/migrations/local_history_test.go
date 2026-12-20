package migrations_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

func TestLocalHistoryUpgrade(t *testing.T) {
	ctx := t.Context()
	cfg := storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner(t), Catalog: migrations.Catalog()[:10]}
	old, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Executor().ExecContext(ctx, `INSERT INTO messages(rowid,id,sender,recipient,body,created_at)
 VALUES(9,'saved','peer',?,'wire','2026-09-01T00:00:00Z')`, cfg.Owner.String()); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Catalog = migrations.Catalog()[:11]
	db, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if db.OpenedAtVersion() != 10 || db.SchemaVersion() != 11 {
		t.Fatalf("unexpected upgrade %s -> %s", db.OpenedAtVersion(), db.SchemaVersion())
	}
	// SQL alone never rewrites an envelope. The authenticated replacement
	// later performed by the owner must remove it from the candidate index.
	check := func(want int) {
		t.Helper()
		var count int
		err := db.Executor().QueryRowContext(ctx, `SELECT count(*) FROM messages INDEXED BY idx_messages_history_import
 WHERE rowid=9 AND topic='dm' AND substr(body,1,6)<>'hist1.'`).Scan(&count)
		if err != nil || count != want {
			t.Fatalf("history candidates = %d, want %d, err=%v", count, want, err)
		}
	}
	check(1)
	if _, err := db.Executor().ExecContext(ctx, `UPDATE messages SET body='hist1.local' WHERE rowid=9 AND body='wire'`); err != nil {
		t.Fatal(err)
	}
	check(0)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Catalog = cfg.Catalog[:10]
	if previous, err := storage.Open(ctx, cfg); !errors.Is(err, storage.ErrSchemaTooNew) {
		if previous != nil {
			_ = previous.Close()
		}
		t.Fatalf("open with 0010: %v, want ErrSchemaTooNew", err)
	}
}
