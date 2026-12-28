package chatlog

import (
	"context"
	"database/sql"
	"errors"

	"github.com/piratecash/corsa/internal/core/domain"
)

// RememberAnnouncements moves a session's notification decisions onto
// the exact rows they belong to. A receipt by itself is insufficient: a
// reload can mark a row read before its first live event. Never rewrite
// unknown metadata or retire the gate of an unread or missing message.
func (s *Store) RememberAnnouncements(ctx context.Context, refs []domain.MessageRef, stillCurrent func() bool) ([]domain.MessageRef, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.PrepareContext(ctx, `UPDATE messages
 SET metadata=json_set(CASE WHEN metadata='' THEN '{}' ELSE metadata END,'$.notification_settled',1)
 WHERE topic=? AND id=? AND sender=? AND recipient=? AND delivery_status='seen'
 AND CASE WHEN metadata='' THEN 1 WHEN json_valid(metadata) THEN json_type(metadata)='object' ELSE 0 END`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stmt.Close() }()
	var saved []domain.MessageRef
	for _, ref := range refs {
		result, err := stmt.ExecContext(ctx, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
		if err != nil {
			return nil, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			saved = append(saved, ref)
		}
	}
	// The caller checks its deletion generation without taking a lock.
	// Once UPDATE holds the SQLite writer slot no replacement can land
	// before commit. Roll back stale work, including same-reference reuse.
	if !stillCurrent() {
		return nil, nil
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return saved, nil
}

// AnnouncementSettled reports only explicit decisions retained with a read
// message. A deleted and reinserted message starts without this marker.
func (s *Store) AnnouncementSettled(ctx context.Context, ref domain.MessageRef) (bool, error) {
	var settled bool
	err := s.db.QueryRowContext(ctx, `SELECT CASE WHEN json_valid(metadata)
 THEN coalesce(json_extract(metadata,'$.notification_settled')=1,0) ELSE 0 END
 FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=? AND delivery_status='seen'`,
		ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&settled)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return settled, err
}
