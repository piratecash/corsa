package chatlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
)

// ErrAmbiguousMessage means an old ID-only request names multiple messages.
// Callers must request an exact reference rather than picking a row, updating
// every match, or interpreting this refusal as absence/delivery confirmation.
var ErrAmbiguousMessage = domain.ErrAmbiguousMessage

type messageRows interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// uniqueMessageRef is only a compatibility resolver. Its caller can operate
// on the returned exact reference, never on the unqualified id again.
func uniqueMessageRef(ctx context.Context, db messageRows, id string) (domain.MessageRef, bool, error) {
	return uniqueMessageRefQuery(ctx, db, `SELECT topic,id,sender,recipient FROM messages WHERE id = ? LIMIT 2`, id)
}

func uniqueMessageRefQuery(ctx context.Context, db messageRows, query string, args ...any) (domain.MessageRef, bool, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return domain.MessageRef{}, false, err
	}
	defer func() { _ = rows.Close() }()
	var ref domain.MessageRef
	count := 0
	for rows.Next() {
		if err := rows.Scan(&ref.Topic, &ref.ID, &ref.Sender, &ref.Recipient); err != nil {
			return domain.MessageRef{}, false, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return domain.MessageRef{}, false, err
	}
	if count > 1 {
		return domain.MessageRef{}, false, ErrAmbiguousMessage
	}
	return ref, count == 1, nil
}

// MessageRefByID resolves a legacy global selector without losing its topic.
// No row is selected when more than one full reference has that wire ID.
func (s *Store) MessageRefByID(ctx context.Context, id domain.MessageID) (domain.MessageRef, bool, error) {
	return uniqueMessageRef(ctx, s.db, string(id))
}

// EntryByRef is the exact lookup used by callers which know both endpoints.
func (s *Store) EntryByRef(ctx context.Context, ref domain.MessageRef) (Entry, bool, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id,sender,recipient,body,created_at,flag,delivery_status,ttl_seconds,metadata,rowid FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	var entry Entry
	err := row.Scan(&entry.ID, &entry.Sender, &entry.Recipient, &entry.Body, &entry.CreatedAt, &entry.Flag, &entry.DeliveryStatus, &entry.TTLSeconds, &entry.Metadata, &entry.RowID)
	if errors.Is(err, sql.ErrNoRows) {
		return Entry{}, false, nil
	}
	return entry, err == nil, err
}

// LayeredReceiptBody resolves the accepted copy by its full reference. In
// particular, a new duplicate packet cannot choose what we sign.
func (s *Store) LayeredReceiptBody(ctx context.Context, ref domain.MessageRef) (string, error) {
	var body string
	err := s.db.QueryRowContext(ctx, `SELECT body FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`, ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&body)
	return body, err
}

// ReceiptSignaturePolicy reads the durable receipt policy of one exact
// message without opening its body. A dm-v2 row is strict by its prefix,
// including rows saved before the metadata flag existed; a prefix only
// requires a signature and does not authenticate the stored envelope. A
// missing row is unsigned, as it always was.
func (s *Store) ReceiptSignaturePolicy(ctx context.Context, ref domain.MessageRef) (domain.ReceiptSignaturePolicy, error) {
	var metadata sql.NullString
	var prefix string
	err := s.db.QueryRowContext(ctx, `SELECT metadata, substr(body, 1, ?) FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`,
		len(directmsg.V2EnvelopePrefix), ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&metadata, &prefix)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ReceiptSignatureUnsigned, nil
	}
	if err != nil {
		return 0, err
	}
	if ref.Topic == "dm" && prefix == directmsg.V2EnvelopePrefix {
		return domain.ReceiptSignatureStrict, nil
	}
	return ReceiptSignaturePolicyFromMetadata(metadata.String)
}

// Receipt policy keys of a row's metadata. The two boolean keys predate the
// policy enum and are read exactly as before; receipt_signature_policy names
// a policy the booleans cannot express and wins when present. A layered row
// carries negotiated_signed_receipts too, so a build that predates the enum
// still demands a signed receipt for it after a rollback.
const (
	metadataSignedReceiptRequired    = "signed_receipt_required"
	metadataNegotiatedSignedReceipts = "negotiated_signed_receipts"
	metadataReceiptSignaturePolicy   = "receipt_signature_policy"
)

type receiptPolicyMetadata struct {
	SignedReceiptRequired    bool                           `json:"signed_receipt_required"`
	NegotiatedSignedReceipts bool                           `json:"negotiated_signed_receipts"`
	Policy                   *domain.ReceiptSignaturePolicy `json:"receipt_signature_policy"`
}

// ReceiptSignaturePolicyFromMetadata reads the policy a row's metadata
// stores. Empty metadata is a legacy row: unsigned.
func ReceiptSignaturePolicyFromMetadata(metadata string) (domain.ReceiptSignaturePolicy, error) {
	var fields receiptPolicyMetadata
	if strings.TrimSpace(metadata) != "" {
		if err := json.Unmarshal([]byte(metadata), &fields); err != nil {
			return 0, err
		}
	}
	switch {
	case fields.Policy != nil:
		return *fields.Policy, nil
	case fields.NegotiatedSignedReceipts:
		return domain.ReceiptSignatureNegotiated, nil
	case fields.SignedReceiptRequired:
		return domain.ReceiptSignatureStrict, nil
	default:
		return domain.ReceiptSignatureUnsigned, nil
	}
}

// AppendReceiptSignatureMetadata adds the members that store policy to a
// new row's metadata JSON object, creating the object when the row has none
// yet. Unsigned stores nothing, which is how every legacy row reads.
func AppendReceiptSignatureMetadata(metadata string, policy domain.ReceiptSignaturePolicy) (string, error) {
	fields, err := receiptSignatureMetadataFields(policy)
	if err != nil || len(fields) == 0 {
		return metadata, err
	}
	joined := strings.Join(fields, ",")
	if metadata == "" {
		return "{" + joined + "}", nil
	}
	return strings.TrimSuffix(metadata, "}") + "," + joined + "}", nil
}

func receiptSignatureMetadataFields(policy domain.ReceiptSignaturePolicy) ([]string, error) {
	switch policy {
	case domain.ReceiptSignatureUnsigned:
		return nil, nil
	case domain.ReceiptSignatureNegotiated:
		return []string{metadataBoolField(metadataNegotiatedSignedReceipts)}, nil
	case domain.ReceiptSignatureStrict:
		return []string{metadataBoolField(metadataSignedReceiptRequired)}, nil
	case domain.ReceiptSignatureLayeredStrict:
		text, err := policy.MarshalText()
		if err != nil {
			return nil, err
		}
		return []string{metadataBoolField(metadataNegotiatedSignedReceipts), `"` + metadataReceiptSignaturePolicy + `":"` + string(text) + `"`}, nil
	default:
		return nil, fmt.Errorf("%w: %d", domain.ErrInvalidReceiptSignaturePolicy, uint8(policy))
	}
}

func metadataBoolField(key string) string { return `"` + key + `":true` }

func (s *Store) MessageSeqByRef(ctx context.Context, ref domain.MessageRef) (int64, bool, error) {
	var seq int64
	err := s.db.QueryRowContext(ctx, `SELECT rowid FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=?`, ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	return seq, err == nil, err
}

func (s *Store) MarkDeliveryFailedRef(ctx context.Context, ref domain.MessageRef) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO delivery_failed(topic,id,sender,recipient) SELECT topic,id,sender,recipient FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=? ON CONFLICT(topic,id,sender,recipient) DO NOTHING`, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	return err
}

func (s *Store) MarkSeenConfirmedRef(ctx context.Context, ref domain.MessageRef) error {
	result, err := s.db.ExecContext(ctx, `INSERT INTO seen_ack(topic,id,sender,recipient) SELECT topic,id,sender,recipient FROM messages WHERE topic=? AND id=? AND sender=? AND recipient=? ON CONFLICT(topic,id,sender,recipient) DO NOTHING`, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	if err != nil {
		return err
	}
	written, err := result.RowsAffected()
	if err != nil || written > 0 {
		return err
	}
	// A zero-row insert can be an idempotent confirmation or a missing
	// message. Only the first is a durable success for the retry owner.
	var exists int
	return s.db.QueryRowContext(ctx, `SELECT 1 FROM seen_ack JOIN messages USING(topic,id,sender,recipient) WHERE topic=? AND id=? AND sender=? AND recipient=?`,
		ref.Topic, ref.ID, ref.Sender, ref.Recipient).Scan(&exists)
}

// SentMessageRefs seeds the bounded solicited-receipt set without merging
// messages this identity sent to different recipients under the same wire id.
//
// A receipt is solicited only by a message that went out and can still be
// moved by one. A pending (awaiting_key) message never reached the wire, and
// a terminal (undeliverable) one is beyond every receipt — except the one
// settled no_signed_receipt, which a late signed receipt from its recipient
// restores to delivered, after a restart as well as before.
func (s *Store) SentMessageRefs(ctx context.Context, self domain.PeerIdentity, limit int) ([]domain.MessageRef, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT topic,id,sender,recipient FROM messages
		WHERE topic='dm' AND sender=?
		  AND (delivery_status IN (?,?,?)
		       OR (delivery_status = ? AND `+metadataTextSQL(metadataUndeliverableReason)+` = ?))
		ORDER BY created_at DESC LIMIT ?`,
		self.String(), StatusSent, StatusDelivered, StatusSeen,
		domain.DeliveryStatusUndeliverable, domain.UndeliverableNoSignedReceipt.String(), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var refs []domain.MessageRef
	for rows.Next() {
		var ref domain.MessageRef
		if err := rows.Scan(&ref.Topic, &ref.ID, &ref.Sender, &ref.Recipient); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, rows.Err()
}

func (s *Store) EntryInConversation(ctx context.Context, peer domain.PeerIdentity, id domain.MessageID) (Entry, bool, error) {
	ref, found, err := s.RefInConversation(ctx, peer, id)
	if err != nil || !found {
		return Entry{}, false, err
	}
	return s.EntryByRef(ctx, ref)
}

func (s *Store) DeleteByRef(ctx context.Context, ref domain.MessageRef) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	removed, err := deleteMessageRefTx(ctx, tx, ref, s.identityAddr)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return removed, nil
}

func (s *Store) DeleteInConversation(ctx context.Context, peer domain.PeerIdentity, id domain.MessageID) (bool, error) {
	if peer.IsZero() || id == "" {
		return false, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	query, args := s.peerQuery("dm", peer, `SELECT topic,id,sender,recipient FROM messages WHERE id=? AND `, ` LIMIT 2`)
	args = append([]interface{}{id}, args...)
	ref, found, err := uniqueMessageRefQuery(ctx, tx, query, args...)
	if err != nil || !found {
		return false, err
	}
	removed, err := deleteMessageRefTx(ctx, tx, ref, s.identityAddr)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return removed, nil
}

// StoredMessageRefStatuses reads a bounded batch without merging another
// author's or recipient's status into an ID-only result map.
func (s *Store) StoredMessageRefStatuses(ctx context.Context, refs []domain.MessageRef) (map[domain.MessageRef]domain.DeliveryStatus, error) {
	result := make(map[domain.MessageRef]domain.DeliveryStatus, len(refs))
	const batch = storedStatusChunk / 4
	for start := 0; start < len(refs); start += batch {
		end := min(start+batch, len(refs))
		terms := make([]string, 0, end-start)
		args := make([]any, 0, 4*(end-start))
		for _, ref := range refs[start:end] {
			terms = append(terms, "(?,?,?,?)")
			args = append(args, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
		}
		rows, err := s.db.QueryContext(ctx, `SELECT topic,id,sender,recipient,delivery_status FROM messages WHERE (topic,id,sender,recipient) IN (`+strings.Join(terms, ",")+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ref domain.MessageRef
			var status domain.DeliveryStatus
			if err := rows.Scan(&ref.Topic, &ref.ID, &ref.Sender, &ref.Recipient, &status); err != nil {
				_ = rows.Close()
				return nil, err
			}
			result[ref] = status
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *Store) RefInConversation(ctx context.Context, peer domain.PeerIdentity, id domain.MessageID) (domain.MessageRef, bool, error) {
	if peer.IsZero() || id == "" {
		return domain.MessageRef{}, false, nil
	}
	query, args := s.peerQuery("dm", peer, `SELECT topic,id,sender,recipient FROM messages WHERE id=? AND `, ` LIMIT 2`)
	args = append([]interface{}{id}, args...)
	return uniqueMessageRefQuery(ctx, s.db, query, args...)
}
