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
type applicationDMOpener struct {
	envelopes directmsg.EnvelopeReader
	v2Network string
}

func (d *DMCrypto) applicationOpener() applicationDMOpener {
	return applicationDMOpener{envelopes: d.envelopes, v2Network: d.dmV2ReadNetwork}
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
	network := o.v2Network
	if network == "" || !strings.HasPrefix(body, directmsg.V2EnvelopePrefix) {
		opened, err := o.envelopes.OpenForMessage(id, ref, authorKey, body)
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
	var createdAt time.Time
	if d.dmV2ReadNetwork != "" && strings.HasPrefix(entry.Body, directmsg.V2EnvelopePrefix) {
		var err error
		createdAt, err = parseTimestamp(entry.CreatedAt)
		if err != nil {
			return openedDM{}, directmsg.ErrEnvelopeAuth
		}
	}
	ref := domain.MessageRef{Topic: "dm", ID: entry.ID, Sender: entry.Sender, Recipient: entry.Recipient}
	return d.applicationOpener().open(d.id, ref, authorKey, entry.Body, createdAt, nil)
}
