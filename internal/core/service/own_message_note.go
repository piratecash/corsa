package service

import (
	"context"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
)

// own_message_note.go carries what an own row stores about its protection
// (domain.OwnMessageNote) between the store and the window: read with the
// conversation, written after a send.

// ownMessageNoteOf reads the note of an own row. A note the row stores in
// a form this build cannot read is left out and logged: the message itself
// is still shown, only without the explanation.
func ownMessageNoteOf(entry chatlog.Entry) domain.OwnMessageNote {
	var note domain.OwnMessageNote
	send, err := chatlog.OwnSendNoteFromMetadata(entry.Metadata)
	if err != nil {
		log.Warn().Err(err).Str("message_id", logID(entry.ID)).Msg("dm_own_send_note_unreadable")
	} else {
		note.Send = send
	}
	if entry.DeliveryStatus != domain.DeliveryStatusUndeliverable {
		return note
	}
	reason, present, err := chatlog.UndeliverableReasonFromMetadata(entry.Metadata)
	switch {
	case err != nil:
		log.Warn().Err(err).Str("message_id", logID(entry.ID)).Msg("dm_undeliverable_reason_unreadable")
	case present:
		note.Undeliverable = domain.Some(reason)
	}
	return note
}

// noteOwnSend stores what the send of ref recorded about its protection.
// The message is already sent when this runs, so a failure to store the
// note is logged and not returned: the send stands, and the author is only
// shown less about it.
func (d *DMCrypto) noteOwnSend(ctx context.Context, ref domain.MessageRef, note domain.OwnSendNote) {
	if note.Empty() {
		return
	}
	store := d.chatlog.Store()
	if store == nil {
		return
	}
	if _, err := store.NoteOwnSend(ctx, ref, note); err != nil {
		log.Warn().Err(err).Str("message_id", logID(ref.ID)).Str("recipient", logID(ref.Recipient)).Msg("dm_own_send_note_not_stored")
	}
}
