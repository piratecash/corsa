package desktop

import (
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// pq_message.go decides what the chat says and offers about one message's
// post-quantum protection beyond its header: why the author's message waits
// or was settled, why it went without the layer, and what the author may do
// about it. It decides from the message and the contact's protection as last
// read (ContactProtectionView); it draws nothing. See docs/ui.md and
// docs/protocol/layered-encryption.md, "What the interface shows".

// waitReasonNotes names, per reason a message waits for its recipient's key,
// the line the message menu shows.
var waitReasonNotes = map[domain.LayerWaitReason]string{
	domain.LayerWaitContactDowngraded:     "chat.protection.why.contact_downgraded",
	domain.LayerWaitAwaitingKey:           "chat.protection.why.awaiting_key",
	domain.LayerWaitKeyChannelUnavailable: "chat.protection.why.key_channel_unavailable",
	domain.LayerWaitLayerUnknown:          "chat.protection.why.layer_unknown",
	domain.LayerWaitPolicyRequiresLayer:   "chat.protection.why.policy_requires_layer",
	domain.LayerWaitBehindEarlierMessage:  "chat.protection.why.behind_earlier_message",
}

// undeliverableNotes names, per stored reason a message was settled
// undeliverable, the line the message menu shows.
var undeliverableNotes = map[domain.UndeliverableReason]string{
	domain.UndeliverableLayerRejected:         "chat.protection.why.layer_rejected",
	domain.UndeliverableUnreadableByRecipient: "chat.protection.why.unreadable_by_recipient",
	domain.UndeliverableNoSignedReceipt:       "chat.protection.why.no_signed_receipt",
	domain.UndeliverablePendingOpenFailed:     "chat.protection.why.pending_open_failed",
	domain.UndeliverableRecipientRefusedDM:    "chat.protection.why.recipient_refused_dm",
	domain.UndeliverableFileMissing:           "chat.protection.why.file_missing",
}

// classicSendNotes names, per reason an own message went without the layer,
// the line under its "no PQ" header.
var classicSendNotes = map[domain.ClassicSendReason]string{
	domain.ClassicRecipientHasNoLayer: "chat.protection.classic.recipient_has_no_layer",
	domain.ClassicSentByUser:          "chat.protection.classic.sent_by_user",
	domain.ClassicContactMarked:       "chat.protection.classic.contact_marked_classic",
}

// messageProtectionNotes is the i18n keys of the lines under the message
// menu's protection header, top to bottom: the file's own transfer, then —
// for the author's own message only — why it went without the layer, why it
// waits or was settled, and a key conflict it was sealed through.
//
// view is the contact's protection as last read, nil before the first read.
// A waiting message it does not list yet says it waits for the key: that is
// what holds every message that enters the queue, and the line is replaced
// by the exact reason once the read arrives.
func messageProtectionNotes(message service.DirectMessage, me domain.PeerIdentity, view *service.ContactProtectionView) []string {
	var notes []string
	if message.Command == domain.DMCommandFileAnnounce {
		notes = append(notes, "chat.protection.file")
	}
	if message.Sender != me {
		return notes
	}
	note := message.OwnNote
	if reason, ok := note.Send.WithoutLayer.Get(); ok {
		notes = appendKnownNote(notes, classicSendNotes, reason)
	}
	switch domain.DeliveryStatus(message.ReceiptStatus) {
	case domain.DeliveryStatusAwaitingKey:
		if wait, waits := waitReasonOf(message, view); waits {
			notes = appendKnownNote(notes, waitReasonNotes, wait)
		}
	case domain.DeliveryStatusUndeliverable:
		if reason, ok := note.Undeliverable.Get(); ok {
			notes = appendKnownNote(notes, undeliverableNotes, reason)
		}
	}
	if note.Send.KeyConflict {
		notes = append(notes, "chat.protection.why.key_conflict")
	}
	return notes
}

// waitReasonOf is why the waiting message waits, and false for a head the
// queue is about to send, which waits for nothing.
func waitReasonOf(message service.DirectMessage, view *service.ContactProtectionView) (domain.LayerWaitReason, bool) {
	if view == nil {
		return domain.LayerWaitAwaitingKey, true
	}
	queued, listed := view.Queued(domain.MessageID(message.ID))
	if !listed {
		return domain.LayerWaitAwaitingKey, true
	}
	return queued.Wait.Get()
}

func appendKnownNote[K comparable](notes []string, known map[K]string, reason K) []string {
	if key, ok := known[reason]; ok {
		return append(notes, key)
	}
	return notes
}

// pqMessageAction is what the message menu offers to do about one message's
// post-quantum layer. It starts at one so the zero value offers nothing.
type pqMessageAction uint8

const (
	// pqSendWithoutLayer sends the queue's head without the layer.
	pqSendWithoutLayer pqMessageAction = iota + 1
	// pqSendThroughWithoutLayer sends the message and every one waiting
	// before it without the layer.
	pqSendThroughWithoutLayer
	// pqResendWithoutLayer sends the text of a message the recipient could
	// not read again, as a new message without the layer.
	pqResendWithoutLayer
)

// pqActionItems names each action's menu item.
var pqActionItems = map[pqMessageAction]string{
	pqSendWithoutLayer:        "context.send_without_pq",
	pqSendThroughWithoutLayer: "context.send_without_pq_through",
	pqResendWithoutLayer:      "context.resend_without_pq",
}

// messagePQAction is the action the message menu offers for message, if
// any. Every one is the author's explicit choice under a policy that prefers
// the layer; under require_layered, or before the contact's protection has
// been read, nothing is offered — the service would refuse it anyway, and an
// item that fails on press teaches the author nothing.
func messagePQAction(message service.DirectMessage, me domain.PeerIdentity, view *service.ContactProtectionView) domain.Optional[pqMessageAction] {
	none := domain.None[pqMessageAction]()
	if message.Sender != me || view == nil || !view.WithoutLayerAllowed() {
		return none
	}
	switch domain.DeliveryStatus(message.ReceiptStatus) {
	case domain.DeliveryStatusAwaitingKey:
		return waitingMessageAction(domain.MessageID(message.ID), view.Queue)
	case domain.DeliveryStatusUndeliverable:
		reason, settled := message.OwnNote.Undeliverable.Get()
		if !settled || !reason.OffersResendWithoutLayer() || message.Command != "" {
			return none
		}
		return domain.Some(pqResendWithoutLayer)
	default:
		return none
	}
}

// waitingMessageAction offers the head alone, or a later message with every
// one before it — and nothing when any of them was composed where the author
// may not send it without the layer, because the queue keeps its order.
func waitingMessageAction(id domain.MessageID, queue []service.QueuedMessageView) domain.Optional[pqMessageAction] {
	for i, queued := range queue {
		if !queued.WithoutLayerOffered {
			return domain.None[pqMessageAction]()
		}
		if queued.ID != id {
			continue
		}
		if i == 0 {
			return domain.Some(pqSendWithoutLayer)
		}
		return domain.Some(pqSendThroughWithoutLayer)
	}
	return domain.None[pqMessageAction]()
}

// queuePlaqueState is the plaque over the composer while the open
// conversation has messages waiting for the recipient's key.
type queuePlaqueState struct {
	// head is the message the queue sends first: the one "Details" opens
	// and "Send without PQ" sends.
	head domain.MessageID
	// sendOffered says the plaque carries "Send without PQ".
	sendOffered bool
	// sendingOff says the author's policy does not allow sending without
	// the layer, and the plaque says so instead of offering it.
	sendingOff bool
}

// queuePlaque is the plaque for the open conversation's messages, if any
// waits. The head is the contact's queue head once it has been read, and
// until then the earliest waiting message on screen.
func queuePlaque(messages []service.DirectMessage, me domain.PeerIdentity, view *service.ContactProtectionView) domain.Optional[queuePlaqueState] {
	var plaque queuePlaqueState
	waiting := false
	for _, message := range messages {
		if message.Sender == me && domain.DeliveryStatus(message.ReceiptStatus) == domain.DeliveryStatusAwaitingKey {
			plaque.head, waiting = domain.MessageID(message.ID), true
			break
		}
	}
	if !waiting {
		return domain.None[queuePlaqueState]()
	}
	if view == nil {
		return domain.Some(plaque)
	}
	if !view.WithoutLayerAllowed() {
		plaque.sendingOff = true
		return domain.Some(plaque)
	}
	if len(view.Queue) > 0 {
		plaque.head = view.Queue[0].ID
		plaque.sendOffered = view.Queue[0].WithoutLayerOffered
	}
	return domain.Some(plaque)
}

// sendWithoutLayerDialog is the confirmation before a message goes without
// the layer by the author's choice.
type sendWithoutLayerDialog struct {
	action  pqMessageAction
	peer    domain.PeerIdentity
	through domain.MessageID
	// messages is how many messages the choice sends: one for the head or a
	// resend, the head through the chosen one otherwise.
	messages int
	// downgraded adds the warning that the contact moved to a version
	// without the layer.
	downgraded bool
}

// newSendWithoutLayerDialog is the dialog for action on message.
func newSendWithoutLayerDialog(action pqMessageAction, message service.DirectMessage, view *service.ContactProtectionView) sendWithoutLayerDialog {
	dialog := sendWithoutLayerDialog{action: action, peer: message.Recipient, through: domain.MessageID(message.ID), messages: 1}
	if view == nil {
		return dialog
	}
	dialog.downgraded = view.Downgraded
	if action != pqSendThroughWithoutLayer {
		return dialog
	}
	for i, queued := range view.Queue {
		if queued.ID == dialog.through {
			dialog.messages = i + 1
			break
		}
	}
	return dialog
}
