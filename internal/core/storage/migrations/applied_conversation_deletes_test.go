package migrations_test

import (
	"path/filepath"
	"testing"

	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

func TestAppliedConversationDeletesUpgrade(t *testing.T) {
	ctx := t.Context()
	cfg := storage.Config{ExplicitPath: filepath.Join(t.TempDir(), "state.db"), Owner: owner(t), Catalog: migrations.Catalog()[:11]}
	old, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Executor().ExecContext(ctx, `INSERT INTO message_delete_intents(peer,kind,request_id,created_at,next_attempt_at)
 VALUES('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','conversation','pending','2026-09-01T00:00:00Z','2026-09-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Catalog = migrations.Catalog()[:12]
	db, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if db.OpenedAtVersion() != 11 || db.SchemaVersion() != 12 {
		t.Fatalf("unexpected upgrade %s -> %s", db.OpenedAtVersion(), db.SchemaVersion())
	}
	var pending, applied int
	if err := db.Executor().QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM message_delete_intents WHERE request_id='pending' AND owed=1),
 (SELECT count(*) FROM applied_conversation_deletes)`).Scan(&pending, &applied); err != nil || pending != 1 || applied != 0 {
		t.Fatalf("pending=%d applied=%d err=%v", pending, applied, err)
	}
	for _, invalid := range []any{[]byte{1}, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"} {
		if _, err := db.Executor().ExecContext(ctx, `INSERT INTO applied_conversation_deletes(token) VALUES(?)`, invalid); err == nil {
			t.Fatalf("invalid fingerprint accepted: %v", invalid)
		}
	}
}
