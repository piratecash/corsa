package desktop

import (
	"slices"
	"testing"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

func pqTestPeers() (me, peer domain.PeerIdentity) {
	return domain.PeerIdentityFromWire("1111111111111111111111111111111111111111"), domain.PeerIdentityFromWire("2222222222222222222222222222222222222222")
}

func pqOwnMessage(id string, status domain.DeliveryStatus) service.DirectMessage {
	me, peer := pqTestPeers()
	return service.DirectMessage{ID: id, Sender: me, Recipient: peer, Body: "hi", ReceiptStatus: string(status)}
}

func pqView(policy domain.DMProtectionPolicy, queue ...service.QueuedMessageView) *service.ContactProtectionView {
	return &service.ContactProtectionView{Policy: policy, Queue: queue}
}

func waitingFor(id string, reason domain.LayerWaitReason, offered bool) service.QueuedMessageView {
	return service.QueuedMessageView{ID: domain.MessageID(id), Wait: domain.Some(reason), WithoutLayerOffered: offered}
}

// TestMessageProtectionNotesSayWhyPerState: the lines under the protection
// header name the reason the author's message waits, was settled, went
// without the layer or under a disputed key — and a file's own transfer.
func TestMessageProtectionNotesSayWhyPerState(t *testing.T) {
	me, peer := pqTestPeers()
	undeliverable := func(reason domain.UndeliverableReason) service.DirectMessage {
		message := pqOwnMessage("m1", domain.DeliveryStatusUndeliverable)
		message.OwnNote.Undeliverable = domain.Some(reason)
		return message
	}
	classic := func(reason domain.ClassicSendReason) service.DirectMessage {
		message := pqOwnMessage("m1", domain.DeliveryStatus("delivered"))
		message.Protection = domain.ClassicMessageProtection()
		message.OwnNote.Send.WithoutLayer = domain.Some(reason)
		return message
	}
	conflict := pqOwnMessage("m1", domain.DeliveryStatus("delivered"))
	conflict.OwnNote.Send.KeyConflict = true
	file := service.DirectMessage{ID: "m1", Sender: peer, Recipient: me, Command: domain.DMCommandFileAnnounce, ReceiptStatus: "delivered"}
	incomingWithNote := undeliverable(domain.UndeliverableLayerRejected)
	incomingWithNote.Sender, incomingWithNote.Recipient = peer, me

	for _, tc := range []struct {
		name    string
		message service.DirectMessage
		view    *service.ContactProtectionView
		want    []string
	}{
		{"waiting, view not loaded yet", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), nil, []string{"chat.protection.why.awaiting_key"}},
		{"waiting, not in the loaded queue yet", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered), []string{"chat.protection.why.awaiting_key"}},
		{"waiting for the key", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, waitingFor("m1", domain.LayerWaitAwaitingKey, true)), []string{"chat.protection.why.awaiting_key"}},
		{"contact downgraded", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, waitingFor("m1", domain.LayerWaitContactDowngraded, true)), []string{"chat.protection.why.contact_downgraded"}},
		{"layer unknown", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, waitingFor("m1", domain.LayerWaitLayerUnknown, true)), []string{"chat.protection.why.layer_unknown"}},
		{"no datagrams", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, waitingFor("m1", domain.LayerWaitKeyChannelUnavailable, true)), []string{"chat.protection.why.key_channel_unavailable"}},
		{"policy requires", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionRequireLayered, waitingFor("m1", domain.LayerWaitPolicyRequiresLayer, false)), []string{"chat.protection.why.policy_requires_layer"}},
		{"behind an earlier one", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, waitingFor("m0", domain.LayerWaitAwaitingKey, true), waitingFor("m1", domain.LayerWaitBehindEarlierMessage, true)), []string{"chat.protection.why.behind_earlier_message"}},
		{"head about to go", pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqView(domain.DMProtectionPreferLayered, service.QueuedMessageView{ID: "m1", WithoutLayerOffered: true}), nil},
		{"layer rejected", undeliverable(domain.UndeliverableLayerRejected), nil, []string{"chat.protection.why.layer_rejected"}},
		{"unreadable", undeliverable(domain.UndeliverableUnreadableByRecipient), nil, []string{"chat.protection.why.unreadable_by_recipient"}},
		{"no signed receipt", undeliverable(domain.UndeliverableNoSignedReceipt), nil, []string{"chat.protection.why.no_signed_receipt"}},
		{"pending open failed", undeliverable(domain.UndeliverablePendingOpenFailed), nil, []string{"chat.protection.why.pending_open_failed"}},
		{"recipient refused", undeliverable(domain.UndeliverableRecipientRefusedDM), nil, []string{"chat.protection.why.recipient_refused_dm"}},
		{"file missing", undeliverable(domain.UndeliverableFileMissing), nil, []string{"chat.protection.why.file_missing"}},
		{"undeliverable without a stored reason", pqOwnMessage("m1", domain.DeliveryStatusUndeliverable), nil, nil},
		{"classic, recipient has no layer", classic(domain.ClassicRecipientHasNoLayer), nil, []string{"chat.protection.classic.recipient_has_no_layer"}},
		{"classic, by the author", classic(domain.ClassicSentByUser), nil, []string{"chat.protection.classic.sent_by_user"}},
		{"classic, contact marked", classic(domain.ClassicContactMarked), nil, []string{"chat.protection.classic.contact_marked_classic"}},
		{"key conflict", conflict, nil, []string{"chat.protection.why.key_conflict"}},
		{"a file", file, nil, []string{"chat.protection.file"}},
		{"a contact's message says nothing of the author's notes", incomingWithNote, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := messageProtectionNotes(tc.message, me, tc.view)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("notes = %q, want %q", got, tc.want)
			}
			for _, key := range got {
				if translate("ru", key) == key {
					t.Errorf("note %q has no Russian text", key)
				}
			}
		})
	}
}

// TestMessagePQActionOffersOnlyWhatPreferAllows: the message menu offers to
// send a waiting message without the layer — the head alone, or a later one
// with every one before it — and to resend one the recipient could not read,
// and only while the author's policy prefers the layer.
func TestMessagePQActionOffersOnlyWhatPreferAllows(t *testing.T) {
	me, _ := pqTestPeers()
	prefer, require := domain.DMProtectionPreferLayered, domain.DMProtectionRequireLayered
	waiting := pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey)
	resendable := func(reason domain.UndeliverableReason) service.DirectMessage {
		message := pqOwnMessage("m1", domain.DeliveryStatusUndeliverable)
		message.OwnNote.Undeliverable = domain.Some(reason)
		return message
	}
	fileResend := resendable(domain.UndeliverableNoSignedReceipt)
	fileResend.Command = domain.DMCommandFileAnnounce
	none := domain.None[pqMessageAction]()

	for _, tc := range []struct {
		name    string
		message service.DirectMessage
		view    *service.ContactProtectionView
		want    domain.Optional[pqMessageAction]
	}{
		{"head", waiting, pqView(prefer, waitingFor("m1", domain.LayerWaitAwaitingKey, true)), domain.Some(pqSendWithoutLayer)},
		{"deeper in the queue", waiting, pqView(prefer, waitingFor("m0", domain.LayerWaitAwaitingKey, true), waitingFor("m1", domain.LayerWaitBehindEarlierMessage, true)), domain.Some(pqSendThroughWithoutLayer)},
		{"an earlier one may not go", waiting, pqView(prefer, waitingFor("m0", domain.LayerWaitPolicyRequiresLayer, false), waitingFor("m1", domain.LayerWaitBehindEarlierMessage, true)), none},
		{"composed under require", waiting, pqView(prefer, waitingFor("m1", domain.LayerWaitPolicyRequiresLayer, false)), none},
		{"under require", waiting, pqView(require, waitingFor("m1", domain.LayerWaitAwaitingKey, true)), none},
		{"view not loaded", waiting, nil, none},
		{"not in the queue", waiting, pqView(prefer), none},
		{"no signed receipt", resendable(domain.UndeliverableNoSignedReceipt), pqView(prefer), domain.Some(pqResendWithoutLayer)},
		{"unreadable", resendable(domain.UndeliverableUnreadableByRecipient), pqView(prefer), domain.Some(pqResendWithoutLayer)},
		{"rejected is not resent", resendable(domain.UndeliverableLayerRejected), pqView(prefer), none},
		{"never sent is not resent", resendable(domain.UndeliverablePendingOpenFailed), pqView(prefer), none},
		{"resend under require", resendable(domain.UndeliverableNoSignedReceipt), pqView(require), none},
		{"a file is not resent", fileResend, pqView(prefer), none},
		{"delivered", pqOwnMessage("m1", domain.DeliveryStatus("delivered")), pqView(prefer), none},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := messagePQAction(tc.message, me, tc.view); got != tc.want {
				t.Fatalf("action = %v, want %v", got, tc.want)
			}
		})
	}

	incoming := waiting
	incoming.Sender, incoming.Recipient = incoming.Recipient, incoming.Sender
	if got := messagePQAction(incoming, me, pqView(prefer, waitingFor("m1", domain.LayerWaitAwaitingKey, true))); got.Present() {
		t.Fatalf("a contact's message offers %v", got)
	}
}

// TestSendWithoutLayerDialogCountsWhatGoes: the confirmation names how many
// messages the choice sends and warns of a downgrade.
func TestSendWithoutLayerDialogCountsWhatGoes(t *testing.T) {
	prefer := domain.DMProtectionPreferLayered
	queue := []service.QueuedMessageView{waitingFor("m0", domain.LayerWaitAwaitingKey, true), waitingFor("m1", domain.LayerWaitBehindEarlierMessage, true), waitingFor("m2", domain.LayerWaitBehindEarlierMessage, true)}
	view := pqView(prefer, queue...)

	head := newSendWithoutLayerDialog(pqSendWithoutLayer, pqOwnMessage("m0", domain.DeliveryStatusAwaitingKey), view)
	if head.messages != 1 || head.through != "m0" {
		t.Fatalf("head: %+v", head)
	}
	through := newSendWithoutLayerDialog(pqSendThroughWithoutLayer, pqOwnMessage("m2", domain.DeliveryStatusAwaitingKey), view)
	if through.messages != 3 || through.through != "m2" || through.downgraded {
		t.Fatalf("through: %+v", through)
	}
	view.Downgraded = true
	if got := newSendWithoutLayerDialog(pqSendWithoutLayer, pqOwnMessage("m0", domain.DeliveryStatusAwaitingKey), view); !got.downgraded {
		t.Fatal("a downgraded contact's dialog does not warn of it")
	}
}

// TestQueuePlaquePerState: the plaque over the composer shows while the open
// conversation has a message waiting for the key, with the button only where
// the author may press it.
func TestQueuePlaquePerState(t *testing.T) {
	me, _ := pqTestPeers()
	prefer, require := domain.DMProtectionPreferLayered, domain.DMProtectionRequireLayered
	waiting := []service.DirectMessage{pqOwnMessage("m0", domain.DeliveryStatus("delivered")), pqOwnMessage("m1", domain.DeliveryStatusAwaitingKey), pqOwnMessage("m2", domain.DeliveryStatusAwaitingKey)}

	if _, shown := queuePlaque(waiting[:1], me, nil).Get(); shown {
		t.Fatal("a plaque with nothing waiting")
	}
	plaque, shown := queuePlaque(waiting, me, nil).Get()
	if !shown || plaque.head != "m1" || plaque.sendOffered || plaque.sendingOff {
		t.Fatalf("not loaded: %+v %v", plaque, shown)
	}
	plaque, _ = queuePlaque(waiting, me, pqView(prefer, waitingFor("m1", domain.LayerWaitAwaitingKey, true), waitingFor("m2", domain.LayerWaitBehindEarlierMessage, true))).Get()
	if !plaque.sendOffered || plaque.sendingOff || plaque.head != "m1" {
		t.Fatalf("prefer: %+v", plaque)
	}
	plaque, _ = queuePlaque(waiting, me, pqView(require, waitingFor("m1", domain.LayerWaitAwaitingKey, false))).Get()
	if plaque.sendOffered || !plaque.sendingOff {
		t.Fatalf("require: %+v", plaque)
	}
	plaque, _ = queuePlaque(waiting, me, pqView(prefer, waitingFor("m1", domain.LayerWaitPolicyRequiresLayer, false))).Get()
	if plaque.sendOffered || plaque.sendingOff {
		t.Fatalf("head composed under require: %+v", plaque)
	}
}

// TestContactProtectionLinesAndItems: the contact menu's state block and the
// two items that change it, each shown only where it acts.
func TestContactProtectionLinesAndItems(t *testing.T) {
	keys := func(lines []pqContactLine) []string {
		out := make([]string, 0, len(lines))
		for _, line := range lines {
			out = append(out, line.key)
		}
		return out
	}
	open := service.ContactProtectionView{Policy: domain.DMProtectionPreferLayered}
	if got := keys(contactProtectionLines(open)); len(got) != 0 {
		t.Fatalf("an unremarkable contact shows %q", got)
	}
	if items := contactPQItems(open); items.mark != domain.Some(pqMarkClassic) || items.release {
		t.Fatalf("open contact items: %+v", items)
	}

	marked := open
	marked.ClassicUntilKeys = true
	if got := keys(contactProtectionLines(marked)); !slices.Equal(got, []string{"contact.pq.classic_until_keys"}) {
		t.Fatalf("marked: %q", got)
	}
	if items := contactPQItems(marked); items.mark != domain.Some(pqUnmarkClassic) || items.release {
		t.Fatalf("marked items: %+v", items)
	}

	required := open
	required.RequiredSince = domain.Some(domain.IdentityRecordSeq(7))
	required.Downgraded = true
	required.KeyConflicts = 2
	lines := contactProtectionLines(required)
	if got := keys(lines); !slices.Equal(got, []string{"contact.pq.required", "contact.pq.downgraded", "contact.pq.key_conflicts", "contact.pq.key_conflicts_hint"}) {
		t.Fatalf("required: %q", got)
	}
	if lines[2].args[0] != 2 {
		t.Fatalf("conflict count = %v", lines[2].args)
	}
	if items := contactPQItems(required); items.mark.Present() || !items.release {
		t.Fatalf("required items: %+v", items)
	}
}
