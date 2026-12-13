package migrations_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/piratecash/corsa/internal/core/storage"
	"github.com/piratecash/corsa/internal/core/storage/migrations"
)

// The layered-delivery migration is version 10. Every test below names the
// catalog prefix it upgrades from, so the transition it qualifies stays the
// same when later versions are appended.
const layeredDeliveryVersion = 10

func layeredDeliveryCatalogs(t *testing.T) (before, through []storage.Migration) {
	t.Helper()
	catalog := migrations.Catalog()
	if len(catalog) < layeredDeliveryVersion || catalog[layeredDeliveryVersion-1].Version != layeredDeliveryVersion {
		t.Fatalf("catalog has no version %d", layeredDeliveryVersion)
	}
	return catalog[:layeredDeliveryVersion-1], catalog[:layeredDeliveryVersion]
}

// messagesProjection renders every column of every message with its arrival
// rowid, so a rebuild that loses, reorders or rewrites anything shows.
const messagesProjection = `SELECT rowid||'|'||quote(id)||'|'||quote(topic)||'|'||quote(sender)||'|'||quote(recipient)||'|'||quote(body)||'|'||quote(flag)||'|'||quote(delivery_status)||'|'||ttl_seconds||'|'||quote(metadata)||'|'||quote(created_at)||'|'||quote(updated_at) FROM messages ORDER BY rowid`

// messagesIndexes renders the name and definition of every index on messages.
const messagesIndexes = `SELECT name||' '||COALESCE(sql,'') FROM sqlite_schema WHERE type='index' AND tbl_name='messages' ORDER BY name`

func normalizedLines(lines []string) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = strings.Join(strings.Fields(line), " ")
	}
	return out
}

// TestLayeredDeliveryUpgradeKeepsEveryLegacyRow upgrades a copy of every
// historical database built from testdata: first to version 9, as a node of
// the previous release left it, then through version 10. Rows, arrival rowids
// and the indexes of messages must come out unchanged.
func TestLayeredDeliveryUpgradeKeepsEveryLegacyRow(t *testing.T) {
	before, through := layeredDeliveryCatalogs(t)
	for _, generation := range legacyGenerations() {
		t.Run(generation.name, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "chatlog-legacy.db")
			buildLegacyDatabase(t, path, generation)

			cfg := storage.Config{ExplicitPath: path, Owner: owner(t), Catalog: before}
			previous, err := storage.Open(ctx, cfg)
			if err != nil {
				t.Fatalf("open at version 9: %v", err)
			}
			// A gap in the arrival sequence must survive as a gap.
			if _, err := previous.Executor().ExecContext(ctx, `INSERT INTO messages(rowid,id,topic,sender,recipient,body,flag,delivery_status,ttl_seconds,metadata,created_at,updated_at) VALUES(4242,'late-arrival','dm','`+strings.Repeat("b", 40)+`','`+owner(t).String()+`','sealed-late','any-delete','delivered',0,'{"on_wire":true}','2026-09-01T00:00:00Z','')`); err != nil {
				t.Fatalf("insert late arrival: %v", err)
			}
			rows := messageIdentityProjection(t, previous.Executor(), messagesProjection)
			indexes := normalizedLines(messageIdentityProjection(t, previous.Executor(), messagesIndexes))
			// Five declared indexes and the one SQLite keeps for the primary key.
			if len(rows) < 2 || len(indexes) != 6 {
				t.Fatalf("version 9 fixture has %d rows and %d indexes on messages", len(rows), len(indexes))
			}
			if err := previous.Close(); err != nil {
				t.Fatal(err)
			}

			cfg.Catalog = through
			upgraded, err := storage.Open(ctx, cfg)
			if err != nil {
				t.Fatalf("upgrade to version 10: %v", err)
			}
			t.Cleanup(func() { _ = upgraded.Close() })
			if got := upgraded.SchemaVersion(); got != layeredDeliveryVersion {
				t.Fatalf("SchemaVersion = %s, want %d", got, layeredDeliveryVersion)
			}
			// The window warns once after this upgrade: an earlier build
			// no longer opens the file.
			if got := upgraded.OpenedAtVersion(); got != layeredDeliveryVersion-1 {
				t.Fatalf("OpenedAtVersion = %s, want %d", got, layeredDeliveryVersion-1)
			}
			if !migrations.CrossedLayeredDelivery(upgraded.OpenedAtVersion(), upgraded.SchemaVersion()) {
				t.Fatal("the upgrade through version 10 is not reported as crossing it")
			}
			if got := messageIdentityProjection(t, upgraded.Executor(), messagesProjection); !reflect.DeepEqual(got, rows) {
				t.Fatalf("messages changed across version 10:\nbefore: %v\nafter:  %v", rows, got)
			}
			if got := normalizedLines(messageIdentityProjection(t, upgraded.Executor(), messagesIndexes)); !reflect.DeepEqual(got, indexes) {
				t.Fatalf("indexes of messages changed across version 10:\nbefore: %v\nafter:  %v", indexes, got)
			}
			var integrity string
			if err := upgraded.Executor().QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
				t.Fatalf("integrity_check = %q, %v", integrity, err)
			}
			// The next arrival continues after the highest preserved rowid.
			if _, err := upgraded.Executor().ExecContext(ctx, `INSERT INTO messages(id,sender,recipient,body,created_at) VALUES('after','a','b','x','2026-09-02T00:00:00Z')`); err != nil {
				t.Fatal(err)
			}
			var next int64
			if err := upgraded.Executor().QueryRowContext(ctx, `SELECT rowid FROM messages WHERE id='after'`).Scan(&next); err != nil || next != 4243 {
				t.Fatalf("next arrival rowid = %d, %v; want 4243", next, err)
			}
		})
	}
}

// TestLayeredDeliveryIsRefusedByThePreviousBinary is the point of no return
// for the installation: a binary whose catalog ends at version 9 does not
// open a database at version 10.
func TestLayeredDeliveryIsRefusedByThePreviousBinary(t *testing.T) {
	before, through := layeredDeliveryCatalogs(t)
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	cfg := storage.Config{ExplicitPath: path, Owner: owner(t), Catalog: through}
	current, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}

	// A new file and a file already at version 10 crossed nothing: the
	// warning is for an upgrade only.
	if current.OpenedAtVersion() != 0 || migrations.CrossedLayeredDelivery(current.OpenedAtVersion(), current.SchemaVersion()) {
		t.Fatalf("a new file opened at %s and reads as crossing version 10", current.OpenedAtVersion())
	}
	reopened, err := storage.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.OpenedAtVersion() != layeredDeliveryVersion || migrations.CrossedLayeredDelivery(reopened.OpenedAtVersion(), reopened.SchemaVersion()) {
		t.Fatalf("a reopened file opened at %s and reads as crossing version 10", reopened.OpenedAtVersion())
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	cfg.Catalog = before
	if db, err := storage.Open(ctx, cfg); !errors.Is(err, storage.ErrSchemaTooNew) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("open by a version 9 catalog = %v, want ErrSchemaTooNew", err)
	}
}

func openLayeredDelivery(t *testing.T) storage.Executor {
	t.Helper()
	_, through := layeredDeliveryCatalogs(t)
	database, err := storage.Open(context.Background(), storage.Config{
		ExplicitPath: filepath.Join(t.TempDir(), "state.db"),
		Owner:        owner(t),
		Catalog:      through,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database.Executor()
}

func TestLayeredDeliveryStatusCheck(t *testing.T) {
	db := openLayeredDelivery(t)
	ctx := context.Background()
	for _, status := range []string{"sent", "delivered", "seen", "awaiting_key", "undeliverable"} {
		if _, err := db.ExecContext(ctx, `INSERT INTO messages(id,sender,recipient,body,created_at,delivery_status) VALUES(?,'a','b','x','2026-09-01T00:00:00Z',?)`, "m-"+status, status); err != nil {
			t.Fatalf("status %q refused: %v", status, err)
		}
	}
	for _, status := range []string{"queued", "", "Sent", "undeliverable "} {
		if _, err := db.ExecContext(ctx, `INSERT INTO messages(id,sender,recipient,body,created_at,delivery_status) VALUES(?,'a','b','x','2026-09-01T00:00:00Z',?)`, "bad-"+status, status); err == nil {
			t.Fatalf("status %q accepted", status)
		}
	}
}

const (
	testSelf = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testPeer = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// TestLayerKeyPinsAreWrittenOnce: the key of one generation never changes,
// and the schema itself holds to it — no second row, no update, no delete.
func TestLayerKeyPinsAreWrittenOnce(t *testing.T) {
	db := openLayeredDelivery(t)
	ctx := context.Background()
	kid := strings.Repeat("11", 32)
	insert := `INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa',?,?,1,1,X'` + kid + `')`
	if _, err := db.ExecContext(ctx, insert, testSelf, testPeer); err != nil {
		t.Fatalf("first pin: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa',?,?,1,1,X'`+strings.Repeat("22", 32)+`')`, testSelf, testPeer); err == nil {
		t.Fatal("a second pin for the same generation was accepted")
	}
	if _, err := db.ExecContext(ctx, `INSERT OR REPLACE INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa',?,?,1,1,X'`+strings.Repeat("22", 32)+`')`, testSelf, testPeer); err == nil {
		t.Fatal("a pin was replaced")
	}
	if _, err := db.ExecContext(ctx, `UPDATE contact_layer_key_pins SET kid=X'`+strings.Repeat("33", 32)+`'`); err == nil {
		t.Fatal("a pin was updated")
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM contact_layer_key_pins`); err == nil {
		t.Fatal("a pin was deleted")
	}
	var stored string
	if err := db.QueryRowContext(ctx, `SELECT hex(kid) FROM contact_layer_key_pins WHERE gen=1`).Scan(&stored); err != nil || !strings.EqualFold(stored, kid) {
		t.Fatalf("stored pin = %s, %v", stored, err)
	}
	// Another generation, kind, contact or network is another pin.
	for _, other := range []string{
		`INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa','` + testSelf + `','` + testPeer + `',1,2,X'` + kid + `')`,
		`INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa','` + testSelf + `','` + strings.Repeat("c", 40) + `',1,1,X'` + kid + `')`,
		`INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) VALUES('corsa-test','` + testSelf + `','` + testPeer + `',1,1,X'` + kid + `')`,
	} {
		if _, err := db.ExecContext(ctx, other); err != nil {
			t.Fatalf("independent pin refused: %v", err)
		}
	}
	for name, bad := range map[string]string{
		"generation zero":  `VALUES('corsa','` + testSelf + `','` + testPeer + `',1,0,X'` + kid + `')`,
		"generation above": `VALUES('corsa','` + testSelf + `','` + testPeer + `',1,4294967297,X'` + kid + `')`,
		"short kid":        `VALUES('corsa','` + testSelf + `','` + testPeer + `',1,3,X'` + strings.Repeat("11", 31) + `')`,
		"text kid":         `VALUES('corsa','` + testSelf + `','` + testPeer + `',1,3,'` + kid + `')`,
		"classic kind":     `VALUES('corsa','` + testSelf + `','` + testPeer + `',0,3,X'` + kid + `')`,
		"empty network":    `VALUES('','` + testSelf + `','` + testPeer + `',1,3,X'` + kid + `')`,
		"short peer":       `VALUES('corsa','` + testSelf + `','bb',1,3,X'` + kid + `')`,
	} {
		if _, err := db.ExecContext(ctx, `INSERT INTO contact_layer_key_pins(network,self,peer,kind,gen,kid) `+bad); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

// TestContactLayerRequirementShape checks the constraints that keep an
// optional part of the requirement either fully present or fully absent.
func TestContactLayerRequirementShape(t *testing.T) {
	db := openLayeredDelivery(t)
	ctx := context.Background()
	seq := func(n string) string { return "'" + strings.Repeat("0", 20-len(n)) + n + "'" }
	columns := `INSERT INTO contact_layer_requirements(network,self,peer,kind,required_seq,released_seq,ek,ek_gen,downgraded_seq,negative_seq,negative_at,key_conflicts,checked_at,classic_until_keys,file_key_required) `
	row := func(peer, values string) string {
		return columns + `VALUES('corsa','` + testSelf + `','` + peer + `',1,` + values + `)`
	}
	ek := `X'` + strings.Repeat("07", 1184) + `'`

	accepted := map[string]string{
		"nothing known":    row(strings.Repeat("1", 40), `NULL,NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"required with ek": row(strings.Repeat("2", 40), seq("4")+`,NULL,`+ek+`,1,NULL,NULL,NULL,0,'2026-12-01T10:00:00Z',0,1`),
		"released":         row(strings.Repeat("3", 40), `NULL,`+seq("9")+`,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"downgraded":       row(strings.Repeat("4", 40), seq("4")+`,NULL,NULL,NULL,`+seq("6")+`,`+seq("6")+`,'2026-12-01T10:00:00Z',2,NULL,0,0`),
		"largest seq":      row(strings.Repeat("5", 40), `'18446744073709551615',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,1,0`),
	}
	for name, statement := range accepted {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s refused: %v", name, err)
		}
	}
	if _, err := db.ExecContext(ctx, accepted["nothing known"]); err == nil {
		t.Fatal("a second row for the same contact and kind was accepted")
	}

	refused := map[string]string{
		"required and released": row(strings.Repeat("6", 40), seq("4")+`,`+seq("5")+`,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"seq not fixed width":   row(strings.Repeat("6", 40), `'4',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"seq not decimal":       row(strings.Repeat("6", 40), `'0000000000000000000x',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"seq as integer":        row(strings.Repeat("6", 40), `4,NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"ek without gen":        row(strings.Repeat("6", 40), `NULL,NULL,`+ek+`,NULL,NULL,NULL,NULL,0,NULL,0,0`),
		"gen without ek":        row(strings.Repeat("6", 40), `NULL,NULL,NULL,1,NULL,NULL,NULL,0,NULL,0,0`),
		"empty ek":              row(strings.Repeat("6", 40), `NULL,NULL,X'',1,NULL,NULL,NULL,0,NULL,0,0`),
		"ek generation zero":    row(strings.Repeat("6", 40), `NULL,NULL,`+ek+`,0,NULL,NULL,NULL,0,NULL,0,0`),
		"negative without time": row(strings.Repeat("6", 40), `NULL,NULL,NULL,NULL,NULL,`+seq("6")+`,NULL,0,NULL,0,0`),
		"time without negative": row(strings.Repeat("6", 40), `NULL,NULL,NULL,NULL,NULL,NULL,'2026-12-01T10:00:00Z',0,NULL,0,0`),
		"negative conflicts":    row(strings.Repeat("6", 40), `NULL,NULL,NULL,NULL,NULL,NULL,NULL,-1,NULL,0,0`),
		"classic mark not bool": row(strings.Repeat("6", 40), `NULL,NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,2,0`),
		"file mark not bool":    row(strings.Repeat("6", 40), `NULL,NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,0,2`),
	}
	for name, statement := range refused {
		if _, err := db.ExecContext(ctx, statement); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO contact_layer_requirements(network,self,peer,kind) VALUES('corsa','`+testSelf+`','`+strings.Repeat("7", 40)+`',0)`); err == nil {
		t.Fatal("a requirement on the classic kind was accepted")
	}
	// The defaults are "nothing known": no requirement, no marks.
	if _, err := db.ExecContext(ctx, `INSERT INTO contact_layer_requirements(network,self,peer,kind) VALUES('corsa','`+testSelf+`','`+strings.Repeat("8", 40)+`',1)`); err != nil {
		t.Fatalf("defaults refused: %v", err)
	}
	var conflicts, classic, files int
	if err := db.QueryRowContext(ctx, `SELECT key_conflicts,classic_until_keys,file_key_required FROM contact_layer_requirements WHERE peer=?`, strings.Repeat("8", 40)).Scan(&conflicts, &classic, &files); err != nil || conflicts != 0 || classic != 0 || files != 0 {
		t.Fatalf("defaults = %d %d %d, %v", conflicts, classic, files, err)
	}
}
