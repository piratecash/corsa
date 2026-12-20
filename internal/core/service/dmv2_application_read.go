package service

import (
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
)

// applicationDMOpener opens a stored or live direct message for the
// application. Both readers are bound to a network: dm-v1 envelopes through
// the node's reader, dm-v2 only when v2Network opts in. The zero value reads
// classic dm-v1 alone.
//
// pendingNetwork is the network this identity's pending rows are sealed
// for; the zero value opens none of them.
type applicationDMOpener struct {
	envelopes      directmsg.EnvelopeReader
	v2Network      string
	pendingNetwork domain.NetworkID
}

func (d *DMCrypto) applicationOpener() applicationDMOpener {
	opener := applicationDMOpener{envelopes: d.envelopes, v2Network: d.dmV2ReadNetwork}
	if d.protection != nil {
		opener.pendingNetwork = d.protection.network
	}
	return opener
}

// openPending reads a row that waits for its recipient's layer key. It was
// never sealed under any envelope, so it reads under no protection yet.
func (o applicationDMOpener) openPending(id *identity.Identity, ref domain.MessageRef, createdAt time.Time, decision domain.PendingDMDecision, body string) (openedDM, error) {
	if o.pendingNetwork == "" {
		return openedDM{}, identity.ErrPendingOpenFailed
	}
	text, err := openPendingText(id, o.pendingNetwork, ref, createdAt, decision, body)
	if err != nil {
		return openedDM{}, err
	}
	return openedDM{plain: &directmsg.PlainMessage{
		Body: text.Body, CreatedAt: createdAt, ReplyTo: string(text.ReplyTo),
		Command: string(text.Command), CommandData: text.CommandData, RetryOf: string(text.RetryOf),
	}}, nil
}

// openRecord opens one stored record: a pending row with the identity's
// pending-message key, any other with the envelope readers.
func (o applicationDMOpener) openRecord(id *identity.Identity, ref domain.MessageRef, authorKey string, record MessageRecord) (openedDM, error) {
	if decision, pending := record.Pending.Get(); pending {
		return o.openPending(id, ref, record.Timestamp, decision, record.Body)
	}
	return o.open(id, ref, authorKey, record.Body, record.Timestamp, nil)
}

// pendingRecordDecision is the decision snapshot of a stored row that waits
// for its recipient's key, absent for every other row — and for a pending
// row whose snapshot does not parse, which then reads as unreadable.
func pendingRecordDecision(entry *chatlog.Entry) domain.Optional[domain.PendingDMDecision] {
	if entry.DeliveryStatus != domain.DeliveryStatusAwaitingKey {
		return domain.None[domain.PendingDMDecision]()
	}
	decision, err := pendingDecisionOfRow(entry.Metadata)
	if err != nil {
		return domain.None[domain.PendingDMDecision]()
	}
	return domain.Some(decision)
}

// openedDM is a direct message opened for the application together with
// the protection it was read under, both from the one read that opened it.
type openedDM struct {
	plain      *directmsg.PlainMessage
	protection domain.MessageProtection
}

// A live event still has the author's flag. The stored flag represents local
// deletion policy and must not be substituted for the signed wire value.
func (o applicationDMOpener) open(id *identity.Identity, ref domain.MessageRef, authorKey, body string, createdAt time.Time, liveFlag *string) (openedDM, error) {
	if liveFlag == nil && directmsg.IsLocalHistory(body) {
		h, err := directmsg.OpenLocalHistory(id, ref, body)
		if err != nil {
			return openedDM{}, err
		}
		return openedDM{plain: h.Message, protection: h.Protection}, nil
	}
	network := o.v2Network
	if network == "" || !strings.HasPrefix(body, directmsg.V2EnvelopePrefix) {
		reader := o.envelopes
		if liveFlag == nil && o.pendingNetwork == domain.MainnetID {
			reader = directmsg.StoredEnvelopeReader()
		}
		opened, err := reader.OpenForMessage(id, ref, authorKey, body)
		if err != nil {
			return openedDM{}, err
		}
		return openedDM{plain: opened.Message, protection: domain.MessageProtectionOfEnvelope(opened.Protection)}, nil
	}
	if createdAt.IsZero() {
		return openedDM{}, directmsg.ErrEnvelopeAuth
	}
	binding := directmsg.V2Binding{
		Network: network, Topic: ref.Topic, ID: ref.ID,
		Sender: ref.Sender, Recipient: ref.Recipient,
	}
	var plain *directmsg.PlainMessage
	var err error
	if liveFlag != nil {
		binding.Flag = *liveFlag
		plain, err = directmsg.OpenV2(id, binding, authorKey, body)
	} else {
		plain, err = directmsg.OpenStoredV2(id, binding, authorKey, body)
	}
	if err != nil {
		return openedDM{}, err
	}
	if !plain.CreatedAt.Equal(createdAt) {
		return openedDM{}, directmsg.ErrEnvelopeAuth
	}
	// dm-v2 seals each copy once, to the identity box key with X25519 +
	// AES-256-GCM, and has no outer layer: cryptographically it is the
	// classic layer alone, whatever its envelope format.
	return openedDM{plain: plain, protection: domain.ClassicMessageProtection()}, nil
}

func (d *DMCrypto) openPreviewDM(entry *chatlog.Entry, authorKey string) (openedDM, error) {
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	if decision, pending := pendingRecordDecision(entry).Get(); pending {
		createdAt, err := parseTimestamp(entry.CreatedAt)
		if err != nil {
			return openedDM{}, identity.ErrPendingOpenFailed
		}
		return d.applicationOpener().openPending(d.id, ref, createdAt, decision, entry.Body)
	}
	var createdAt time.Time
	if d.dmV2ReadNetwork != "" && strings.HasPrefix(entry.Body, directmsg.V2EnvelopePrefix) {
		var err error
		createdAt, err = parseTimestamp(entry.CreatedAt)
		if err != nil {
			return openedDM{}, directmsg.ErrEnvelopeAuth
		}
	}
	return d.applicationOpener().open(d.id, ref, authorKey, entry.Body, createdAt, nil)
}
