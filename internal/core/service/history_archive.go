package service

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
	"github.com/piratecash/corsa/internal/core/protocol"
	"github.com/rs/zerolog/log"
)

func historyMessageRef(e chatlog.Entry) domain.MessageRef {
	return domain.MessageRef{Topic: "dm", ID: e.ID, Sender: e.Sender, Recipient: e.Recipient}
}

// Open a transport envelope, never a local archive. The legacy reader is
// available only to migration of existing rows, not to the storage adapter.
func (a *MessageStoreAdapter) historySource(ref domain.MessageRef, body, pub string, created time.Time, stored bool) (directmsg.LocalHistory, bool, error) {
	var h directmsg.LocalHistory
	if ref.Sender == a.id.Address {
		pub = identity.PublicKeyBase64(a.id.PublicKey)
	}
	if !stored && pub == "" {
		pub, _ = a.history.resolveSenderPubKey(ref.Sender)
	}
	if identity.VerifyPublicKeyFingerprint(ref.Sender, pub) != nil {
		return h, false, directmsg.ErrEnvelopeAuth
	}
	if strings.HasPrefix(body, directmsg.V2EnvelopePrefix) {
		plain, err := directmsg.OpenStoredV2(a.id, directmsg.V2Binding{Network: domain.MainnetID, Topic: ref.Topic, ID: ref.ID, Sender: ref.Sender, Recipient: ref.Recipient}, pub, body)
		if err != nil || !plain.CreatedAt.Equal(created) {
			return h, false, directmsg.ErrEnvelopeAuth
		}
		return directmsg.LocalHistory{Message: plain, V2: true, WireHash: sha256.Sum256([]byte(body)), Protection: domain.ClassicMessageProtection(), ReceiptPolicy: domain.ReceiptSignatureStrict}, false, nil
	}
	reader, err := directmsg.NewEnvelopeReader(domain.MainnetID)
	if err != nil {
		return h, false, err
	}
	if stored {
		reader = directmsg.StoredEnvelopeReader()
	}
	return reader.OpenHistorySource(a.id, ref, pub, body)
}

// Outgoing sent is the durable outbox. Preserve its exact signed bytes
// until it settles. Only the copy handed to the adapter changes on receive.
func (a *MessageStoreAdapter) prepareHistory(e *protocol.Envelope, mode node.StoreMode) bool {
	incoming := mode == node.StoreModeIncoming
	if incoming && e.Recipient != a.id.Address || !incoming && e.Sender != a.id.Address {
		return false
	}
	ref := domain.MessageRef{Topic: e.Topic, ID: string(e.ID), Sender: e.Sender, Recipient: e.Recipient}
	h, _, err := a.historySource(ref, string(e.Payload), e.LocalAuthorKey, e.CreatedAt, false)
	if err != nil {
		return false
	}
	if !incoming {
		return true
	}
	body, err := directmsg.SealLocalHistory(a.id, ref, h)
	if err != nil {
		return false
	}
	e.Payload = []byte(body)
	e.ReceiptSignature = h.ReceiptPolicy
	return true
}

// A matching ID alone is insufficient to confirm receipt. In particular,
// migration can leave an unreadable original under the same reference.
func (a *MessageStoreAdapter) sameIncomingHistory(ctx context.Context, incoming chatlog.Entry, pub string) bool {
	ref := historyMessageRef(incoming)
	st := a.chatlog.Store()
	row, found, err := st.EntryByRef(ctx, ref)
	if err != nil || !found || (row.DeliveryStatus != chatlog.StatusDelivered && row.DeliveryStatus != chatlog.StatusSeen) {
		return false
	}
	fresh, err := directmsg.OpenLocalHistory(a.id, ref, incoming.Body)
	if err != nil {
		return false
	}
	var existing directmsg.LocalHistory
	if directmsg.IsLocalHistory(row.Body) {
		existing, err = directmsg.OpenLocalHistory(a.id, ref, row.Body)
	} else {
		// The initial import may have lacked this first-contact key.
		at, parseErr := time.Parse(time.RFC3339Nano, row.CreatedAt)
		if parseErr != nil {
			return false
		}
		existing, _, err = a.historySource(ref, row.Body, pub, at, false)
	}
	if err != nil || fresh.V2 != existing.V2 {
		return false
	}
	same := !fresh.Fingerprint.IsZero() && fresh.Fingerprint == existing.Fingerprint
	if fresh.V2 {
		same = fresh.WireHash == existing.WireHash
	}
	if !same || directmsg.IsLocalHistory(row.Body) {
		return same
	}
	// Finish the deferred import without replacing a concurrent update.
	replaced, err := st.ReplaceHistoryBody(ctx, row, incoming.Body)
	return err == nil && replaced
}

func (a *MessageStoreAdapter) sameV2Body(ref domain.MessageRef, stored, wire string) bool {
	if !directmsg.IsLocalHistory(stored) {
		return stored == wire
	}
	h, err := directmsg.OpenLocalHistory(a.id, ref, stored)
	return err == nil && h.V2 && h.WireHash == sha256.Sum256([]byte(wire))
}

func (a *MessageStoreAdapter) currentOutbox(entry chatlog.Entry) bool {
	created, err := time.Parse(time.RFC3339Nano, entry.CreatedAt)
	if err != nil {
		return false
	}
	_, _, err = a.historySource(historyMessageRef(entry), entry.Body, "", created, false)
	return err == nil
}

func (a *MessageStoreAdapter) archiveSettled(ctx context.Context, ref domain.MessageRef) {
	if a == nil || a.history == nil || ref.Sender != a.id.Address {
		return
	}
	e, found, err := a.chatlog.Store().EntryByRef(ctx, ref)
	if err == nil && found && e.DeliveryStatus != chatlog.StatusSent && !directmsg.IsLocalHistory(e.Body) {
		err = a.migrateEntry(ctx, e, "")
	}
	if err != nil {
		log.Warn().Msg("local history conversion deferred until next start")
	}
}

// Startup runs before the node registers delivery retries. No cursor or
// transaction spans cryptographic work. Failed opens retain the original.
func (c *DesktopClient) migrateHistory(ctx context.Context) error {
	var after int64
	keys := make(map[string]string)
	for {
		rows, err := c.chatLog.HistoryPage(ctx, after)
		if err != nil || len(rows) == 0 {
			return err
		}
		for _, e := range rows {
			after = e.RowID
			if _, known := keys[e.Sender]; !known && e.Sender != c.id.Address {
				keys[e.Sender], _ = c.dm.resolveSenderPubKey(e.Sender)
			}
			if err := c.store.migrateEntry(ctx, e, keys[e.Sender]); err != nil {
				return err
			}
		}
	}
}

func (a *MessageStoreAdapter) migrateEntry(ctx context.Context, e chatlog.Entry, pub string) error {
	st := a.chatlog.Store()
	if e.DeliveryStatus == domain.DeliveryStatusAwaitingKey {
		if !strings.HasPrefix(e.Body, identity.PendingSealPrefix) {
			return nil
		}
		body, err := migratePendingBody(a.id, e)
		if err != nil {
			return nil
		}
		_, err = st.ReplaceHistoryBody(ctx, e, body)
		return err
	}
	ref := historyMessageRef(e)
	created, err := time.Parse(time.RFC3339Nano, e.CreatedAt)
	if err != nil {
		return nil
	}
	h, old, err := a.historySource(ref, e.Body, pub, created, true)
	if err != nil {
		return nil
	}
	if e.DeliveryStatus == chatlog.StatusSent && !old {
		return nil
	}
	body, err := directmsg.SealLocalHistory(a.id, ref, h)
	if err != nil {
		return nil
	}
	_, err = st.ReplaceHistoryBody(ctx, e, body)
	return err
}
