// Package migrations holds the single global, forward-only migration catalog
// of the shared state database.
//
// The list is explicit and ordered. Registration through init() is deliberately
// not used: the exact set and order of schema steps must be readable at the
// composition root and assertable in tests, not assembled by import side
// effects.
//
// Rules for adding a migration:
//
//   - append a new NNNN_<domain>.sql file and a catalog entry with the next
//     version; versions are dense and start at 1;
//   - never edit or renumber a published migration — the ledger records its
//     checksum, and a changed one aborts startup as drift. Line endings are
//     part of that: .gitattributes pins these files to LF, and the checksum
//     folds CRLF to LF so a Windows checkout cannot record a different one;
//   - never write BEGIN/COMMIT: the runner owns the transaction, and never
//     name schema_migrations or storage_metadata: they belong to it too;
//   - a migration that creates tables or indexes needs no verifier of its own.
//     Every statement here is idempotent so that a pre-versioned database is
//     adopted instead of rebuilt, which means the DDL is a no-op there and
//     something has to prove the existing shape — the runner does it, deriving
//     the expectation from this file. The SQL IS the specification, so the two
//     cannot drift. A migration that creates nothing (an ALTER, a backfill)
//     must supply Migration.Invariant instead — a post-condition checked
//     inside the step's own transaction, whose failure rolls the step back.
package migrations

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/storage"
)

//go:embed 0001_storage_metadata.sql
var storageMetadataSQL string

//go:embed 0002_chatlog_messages.sql
var chatlogMessagesSQL string

//go:embed 0003_chatlog_delivery_journals.sql
var chatlogDeliveryJournalsSQL string

//go:embed 0004_chatlog_decrypt_recovery.sql
var chatlogDecryptRecoverySQL string

//go:embed 0005_message_deletion.sql
var messageDeletionSQL string

//go:embed 0006_message_reactions.sql
var messageReactionsSQL string

//go:embed 0007_conversation_delete.sql
var conversationDeleteSQL string

//go:embed 0008_delete_intent_time_order.sql
var deleteIntentTimeOrderSQL string

//go:embed 0009_message_identity.sql
var messageIdentitySQL string

//go:embed 0010_layered_delivery.sql
var layeredDeliverySQL string

//go:embed 0011_local_history.sql
var localHistorySQL string

//go:embed 0012_applied_conversation_deletes.sql
var appliedConversationDeletesSQL string

// deleteIntentTimeOrderHolds qualifies only active requests for the indexed
// UTC/nanosecond key. Supported old/new writers use UTC RFC3339Nano; a database
// edited to contain another spelling must not be silently indexed as that time.
// This one-time read is inside 0008's transaction. It changes no row bytes.
func deleteIntentTimeOrderHolds(ctx context.Context, tx storage.SchemaReader) error {
	rows, err := tx.QueryContext(ctx, `SELECT next_attempt_at FROM message_delete_intents WHERE owed = 1`)
	if err != nil {
		return fmt.Errorf("read active delete intent times: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return fmt.Errorf("read active delete intent time: %w", err)
		}
		at, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil || len(raw) < 20 || len(raw) > 30 || !strings.HasSuffix(raw, "Z") {
			return fmt.Errorf("active delete intent time is not UTC RFC3339 with at most nine fractional digits")
		}
		// Fixed-width and trailing-zero UTC spellings are equally exact. The
		// index pads these digits; only the comparison spelling is normalized.
		normalized := raw
		if len(raw) > 20 && raw[19] == '.' {
			normalized = strings.TrimSuffix(strings.TrimRight(raw[:len(raw)-1], "0"), ".") + "Z"
		}
		if normalized != at.UTC().Format(time.RFC3339Nano) {
			return fmt.Errorf("active delete intent time is not canonical UTC RFC3339")
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate active delete intent times: %w", err)
	}
	return rows.Close()
}

// conversationDeleteHolds is the post-condition of 0007.
//
// The step is a dozen statements and only two of them declare a schema object,
// so almost none of it would be noticed by the runner's own shape check: a
// WHERE clause that drifted would record the version on the strength of an
// UPDATE that matched nothing. Every claim the file makes is therefore asserted
// here, inside the step's own transaction, and a failure rolls the whole thing
// back rather than reporting a half-migrated database as migrated.
//
// What each check is really guarding is worth naming, because they are not the
// same kind of thing: the first two are the FEATURE (deletions can be asked for
// and answered at all), and the rest are the PROMISE (nothing on this disk
// still says a deletion happened).
func conversationDeleteHolds(ctx context.Context, tx storage.SchemaReader) error {
	for _, column := range []string{"kind", "request_id"} {
		var present int
		if err := storage.ScanOne(ctx, tx, &present, `
			SELECT COUNT(*) FROM pragma_table_info('message_delete_intents') WHERE name = ?`, column); err != nil {
			return fmt.Errorf("look for the %s column of message_delete_intents: %w", column, err)
		}
		if present != 1 {
			return fmt.Errorf("message_delete_intents has no %s column", column)
		}
	}

	for _, check := range []struct {
		what  string
		query string
	}{
		{"direct messages still carrying an author-only deletion policy",
			`SELECT COUNT(*) FROM messages WHERE topic = 'dm' AND flag IN ('', 'sender-delete')`},
		{"refusal rows in message_delete_intents",
			`SELECT COUNT(*) FROM message_delete_intents WHERE owed = 0`},
		{"deletion timestamps on the requests that remain",
			`SELECT COUNT(*) FROM message_delete_intents WHERE refuse_until <> ''`},
		{"rows in reaction_refusals",
			`SELECT COUNT(*) FROM reaction_refusals`},
		{"reactions still waiting for a message this node does not have",
			`SELECT COUNT(*) FROM message_reactions WHERE pending = 1`},
	} {
		var remaining int
		if err := storage.ScanOne(ctx, tx, &remaining, check.query); err != nil {
			return fmt.Errorf("count the %s: %w", check.what, err)
		}
		if remaining > 0 {
			return fmt.Errorf("%d %s", remaining, check.what)
		}
	}
	return nil
}

// messageIdentityHolds checks the active journal's exact target and keeps
// unbound historical facts outside all positive delivery witnesses. Shape and
// composite keys are independently derived from the migration's SQL.
func messageIdentityHolds(ctx context.Context, tx storage.SchemaReader) error {
	for _, table := range []string{"seen_ack", "delivery_failed"} {
		var n int
		query := `SELECT COUNT(*) FROM ` + table + ` j WHERE NOT EXISTS(SELECT 1 FROM messages m WHERE m.topic=j.topic AND m.id=j.id AND m.sender=j.sender AND m.recipient=j.recipient)`
		if err := storage.ScanOne(ctx, tx, &n, query); err != nil {
			return fmt.Errorf("qualify %s identity: %w", table, err)
		}
		if n != 0 {
			return fmt.Errorf("%s has unbound active message identities", table)
		}
	}
	var temporary int
	if err := storage.ScanOne(ctx, tx, &temporary, `SELECT COUNT(*) FROM sqlite_schema WHERE name GLOB 'h1_*_v8'`); err != nil {
		return err
	}
	if temporary != 0 {
		return fmt.Errorf("message identity migration retained old working tables")
	}
	return nil
}

// layeredDeliveryHolds is the post-condition of 0010. The rebuilt messages
// table, the requirement tables and their triggers are compared by the
// runner's shape check; what it cannot see is the data the rebuild carried.
// The step copies rows and invents none: no row may await a layer key or be
// undeliverable before a build that writes those statuses has run, and the
// working copy of the old table must be gone.
func layeredDeliveryHolds(ctx context.Context, tx storage.SchemaReader) error {
	var working int
	if err := storage.ScanOne(ctx, tx, &working, `SELECT COUNT(*) FROM sqlite_schema WHERE name GLOB 'h1_*_v9'`); err != nil {
		return fmt.Errorf("look for the working copy of messages: %w", err)
	}
	if working != 0 {
		return fmt.Errorf("layered delivery migration retained the working copy of messages")
	}
	var invented int
	if err := storage.ScanOne(ctx, tx, &invented, `SELECT COUNT(*) FROM messages WHERE delivery_status NOT IN ('sent','delivered','seen')`); err != nil {
		return fmt.Errorf("count messages with a layered delivery status: %w", err)
	}
	if invented != 0 {
		return fmt.Errorf("%d messages carry a layered delivery status before any build wrote one", invented)
	}
	return nil
}

// Catalog returns the ordered migration list for storage.Open.
func Catalog() []storage.Migration {
	return []storage.Migration{
		{
			Version: 1,
			Name:    "storage_metadata",
			SQL:     storageMetadataSQL,
		},
		{
			Version: 2,
			Name:    "chatlog_messages",
			SQL:     chatlogMessagesSQL,
		},
		{
			Version: 3,
			Name:    "chatlog_delivery_journals",
			SQL:     chatlogDeliveryJournalsSQL,
		},
		{
			Version: 4,
			Name:    "chatlog_decrypt_recovery",
			SQL:     chatlogDecryptRecoverySQL,
		},
		{
			Version: 5,
			Name:    "message_deletion",
			SQL:     messageDeletionSQL,
		},
		{
			Version: 6,
			Name:    "message_reactions",
			SQL:     messageReactionsSQL,
		},
		{
			Version:   7,
			Name:      "conversation_delete",
			SQL:       conversationDeleteSQL,
			Invariant: conversationDeleteHolds,
		},
		{
			Version:   8,
			Name:      "delete_intent_time_order",
			SQL:       deleteIntentTimeOrderSQL,
			Invariant: deleteIntentTimeOrderHolds,
		},
		{
			Version:   9,
			Name:      "message_identity",
			SQL:       messageIdentitySQL,
			Invariant: messageIdentityHolds,
		},
		{
			Version:   10,
			Name:      "layered_delivery",
			SQL:       layeredDeliverySQL,
			Invariant: layeredDeliveryHolds,
		},
		{
			Version: 11,
			Name:    "local_history",
			SQL:     localHistorySQL,
		},
		{
			Version: 12,
			Name:    "applied_conversation_deletes",
			SQL:     appliedConversationDeletesSQL,
		},
	}
}

// layeredDeliveryVersion is the migration after which a build of an
// earlier release no longer opens the file (0010_layered_delivery).
const layeredDeliveryVersion storage.Version = 10

// CrossedLayeredDelivery reports whether an Open that found the file at
// openedAt and left it at now migrated an existing file through the
// layered-delivery format: the point after which an earlier build no longer
// opens it. A file this Open created crossed nothing.
func CrossedLayeredDelivery(openedAt, now storage.Version) bool {
	return openedAt > 0 && openedAt < layeredDeliveryVersion && now >= layeredDeliveryVersion
}
