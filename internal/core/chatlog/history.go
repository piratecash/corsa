package chatlog

import (
	"context"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
)

// HistoryPage closes the cursor before any crypto or writes. The rowid
// cursor advances even past messages for which a contact key is missing.
// The literal predicate matches the partial index in migration 0011.
func (s *Store) HistoryPage(ctx context.Context, after int64) ([]Entry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,sender,recipient,body,created_at,flag,delivery_status,ttl_seconds,metadata,rowid
 FROM messages WHERE rowid>? AND topic='dm' AND substr(body,1,6)<>'hist1.'
 AND (sender=? OR recipient=?) ORDER BY rowid LIMIT 64`, after, s.identityAddr.String(), s.identityAddr.String())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var batch []Entry
	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.ID, &e.Sender, &e.Recipient, &e.Body, &e.CreatedAt, &e.Flag, &e.DeliveryStatus, &e.TTLSeconds, &e.Metadata, &e.RowID); err != nil {
			return nil, err
		}
		batch = append(batch, e)
	}
	return batch, rows.Err()
}

// ReplaceHistoryBody updates only an unchanged row. A concurrent delete,
// replacement or status change leaves it untouched and returns false.
func (s *Store) ReplaceHistoryBody(ctx context.Context, e Entry, body string) (bool, error) {
	if body == "" || (e.Sender != s.identityAddr.String() && e.Recipient != s.identityAddr.String()) ||
		(e.DeliveryStatus != domain.DeliveryStatusAwaitingKey && !directmsg.IsLocalHistory(body)) {
		return false, ErrInvalidEntry
	}
	set := "body=?"
	args := []any{body}
	// Retired formats cannot be retried. Settle atomically with the
	// replacement while retaining evidence for a late signed receipt.
	if e.DeliveryStatus == domain.DeliveryStatusSent {
		if e.Sender != s.identityAddr.String() {
			return false, ErrInvalidEntry
		}
		reason := domain.UndeliverableNoSignedReceipt
		if err := domain.RequireDeliveryTransition(domain.DeliveryStateOf(e.DeliveryStatus), domain.UndeliverableDeliveryState(reason), domain.DeliveryOpSettleUndeliverable); err != nil {
			return false, err
		}
		set += `,delivery_status=?,updated_at=?,metadata=json_set(` + metadataObjectSQL + `, '$.undeliverable_reason', ?)`
		args = append(args, domain.DeliveryStatusUndeliverable, statusChangeTime(), reason.String())
	}
	args = append(args, e.RowID, e.ID, e.Sender, e.Recipient, e.Body, e.DeliveryStatus, e.Metadata, e.CreatedAt, e.Flag, e.TTLSeconds)
	result, err := s.db.ExecContext(ctx, `UPDATE messages SET `+set+`
		WHERE rowid=? AND topic='dm' AND id=? AND sender=? AND recipient=?
		AND body=? AND delivery_status=? AND metadata IS ? AND created_at=? AND flag=? AND ttl_seconds=?`, args...)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
