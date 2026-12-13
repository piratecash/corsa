package chatlog

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/piratecash/corsa/internal/core/domain"
)

// own_send_note.go keeps what the send of an own message recorded about its
// protection (domain.OwnSendNote) in the row's metadata: the reason it went
// without the post-quantum layer, and a key-conflict mark. It is written
// after the node stored the row and changes nothing else in it.

// Metadata keys of an own message's send note, and of the author's choice
// to send a waiting message without the layer.
const (
	metadataClassicReason    = "classic_reason"
	metadataLayerKeyConflict = "layer_key_conflict"
	metadataSendWithoutLayer = "send_without_layer"
)

// NoteOwnSend merges note into the metadata of the row ref names, keeping
// every other key. Returns true when a row was written; an empty note writes
// nothing, and a row that is gone is not an error.
func (s *Store) NoteOwnSend(ctx context.Context, ref domain.MessageRef, note domain.OwnSendNote) (bool, error) {
	if note.Empty() {
		return false, nil
	}
	expression := metadataObjectSQL
	var args []any
	if reason, present := note.WithoutLayer.Get(); present {
		text, err := reason.MarshalText()
		if err != nil {
			return false, err
		}
		expression = `json_set(` + expression + `, '$.` + metadataClassicReason + `', ?)`
		args = append(args, string(text))
	}
	if note.KeyConflict {
		expression = `json_set(` + expression + `, '$.` + metadataLayerKeyConflict + `', json('true'))`
	}
	args = append(args, ref.Topic, ref.ID, ref.Sender, ref.Recipient)
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET metadata = `+expression+`
		 WHERE topic = ? AND id = ? AND sender = ? AND recipient = ?`, args...)
	if err != nil {
		return false, fmt.Errorf("chatlog: note the send of %s: %w", ref.ID, err)
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return changed > 0, nil
}

// ownSendNoteMetadata is the note as stored.
type ownSendNoteMetadata struct {
	Reason      *domain.ClassicSendReason `json:"classic_reason"`
	KeyConflict *bool                     `json:"layer_key_conflict"`
}

// OwnSendNoteFromMetadata reads the send note a row's metadata stores.
// Empty metadata stores none; a reason that is not one of the reasons is an
// error, never a default.
func OwnSendNoteFromMetadata(metadata string) (domain.OwnSendNote, error) {
	if strings.TrimSpace(metadata) == "" {
		return domain.OwnSendNote{}, nil
	}
	var stored ownSendNoteMetadata
	if err := json.Unmarshal([]byte(metadata), &stored); err != nil {
		return domain.OwnSendNote{}, err
	}
	note := domain.OwnSendNote{KeyConflict: stored.KeyConflict != nil && *stored.KeyConflict}
	if stored.Reason != nil {
		note.WithoutLayer = domain.Some(*stored.Reason)
	}
	return note, nil
}

// MarkSendWithoutLayer records the author's choice to send the named
// messages to recipient without the post-quantum layer. Only rows that
// still wait for the recipient's key take it; the queue's drain, the one
// path that sends a waiting message, reads it when the message reaches the
// head. Returns how many rows took the choice.
func (s *Store) MarkSendWithoutLayer(ctx context.Context, recipient domain.PeerIdentity, ids []domain.MessageID) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	args := []any{s.identityAddr.String(), recipient.String(), domain.DeliveryStatusAwaitingKey}
	placeholders := make([]string, 0, len(ids))
	for _, id := range ids {
		placeholders = append(placeholders, "?")
		args = append(args, string(id))
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE messages SET metadata = json_set(`+metadataObjectSQL+`, '$.`+metadataSendWithoutLayer+`', json('true'))
		 WHERE topic = 'dm' AND sender = ? AND recipient = ? AND delivery_status = ?
		   AND id IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return 0, fmt.Errorf("chatlog: mark %d messages to send without the layer: %w", len(ids), err)
	}
	return res.RowsAffected()
}

// sendWithoutLayerMetadata is the author's choice as stored.
type sendWithoutLayerMetadata struct {
	Chosen *bool `json:"send_without_layer"`
}

// SendWithoutLayerFromMetadata reads whether the author chose to send a
// waiting row without the layer (MarkSendWithoutLayer).
func SendWithoutLayerFromMetadata(metadata string) (bool, error) {
	if strings.TrimSpace(metadata) == "" {
		return false, nil
	}
	var stored sendWithoutLayerMetadata
	if err := json.Unmarshal([]byte(metadata), &stored); err != nil {
		return false, err
	}
	return stored.Chosen != nil && *stored.Chosen, nil
}
