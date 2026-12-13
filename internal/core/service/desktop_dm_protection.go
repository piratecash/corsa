package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/chatlog"
	"github.com/piratecash/corsa/internal/core/domain"
)

// newDMProtection builds the client's protection gate over its node and
// its state database. A client without either has no gate, and its sends
// fail with ErrDMProtectionUnavailable: what a contact requires is known
// only from the stored requirements and the node's answers, and sealing
// without them would be a classic copy nobody decided on.
func (c *DesktopClient) newDMProtection() *DMProtection {
	if c.localNode == nil || c.layerRequirements == nil {
		log.Warn().Str("address", c.id.Address).Bool("node", c.localNode != nil).
			Bool("requirements", c.layerRequirements != nil).Msg("dm_protection_unavailable")
		return nil
	}
	authorKey, err := c.localNode.OwnLayerKey()
	if err != nil {
		log.Error().Err(err).Str("address", c.id.Address).Msg("dm_protection_author_key_failed")
		return nil
	}
	protection, err := NewDMProtection(DMProtectionOpts{
		Resolver:       c.localNode,
		Requirements:   c.layerRequirements,
		Identity:       c.id,
		AuthorLayerKey: authorKey,
		Network:        c.localNode.LayerNetwork(),
		Policy:         domain.DefaultDMProtectionPolicy,
		Clock:          func() time.Time { return time.Now().UTC() },

		ClassicMarkEnded: c.classicMarkEnded,
	})
	if err != nil {
		log.Error().Err(err).Str("address", c.id.Address).Msg("dm_protection_build_failed")
		return nil
	}
	return protection
}

// MarkContactClassicUntilKeys is the user's mark "classic until it has keys"
// on peer (docs/protocol/layered-encryption.md, "Contact layer requirement"):
// while nothing is known about the contact's post-quantum layer, its
// messages are sealed classic instead of held. The first verified record of
// the contact listing its layer key ends the mark. A contact whose layer is
// already required is refused with domain.ErrContactLayerRequired.
func (c *DesktopClient) MarkContactClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error {
	protection, err := c.protectionGate()
	if err != nil {
		return err
	}
	if err := protection.markClassicUntilKeys(ctx, peer); err != nil {
		return err
	}
	// The mark lets the messages held for the contact go classic; the
	// queue is told now rather than at its next pass minutes later.
	c.pendingQueues.ring(peer)
	return nil
}

// ClearContactClassicUntilKeys takes the user's mark back.
func (c *DesktopClient) ClearContactClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error {
	protection, err := c.protectionGate()
	if err != nil {
		return err
	}
	return protection.clearClassicUntilKeys(ctx, peer)
}

// ContactProtection is the contact's post-quantum protection as the author
// is shown it: its stored state and why each message waiting for it waits.
// It changes nothing.
func (c *DesktopClient) ContactProtection(ctx context.Context, peer domain.PeerIdentity) (ContactProtectionView, error) {
	protection, err := c.protectionGate()
	if err != nil {
		return ContactProtectionView{}, err
	}
	queue, err := c.dm.pendingQueueOf(ctx, peer)
	if err != nil {
		return ContactProtectionView{}, err
	}
	waiting := make([]queuedMessage, 0, len(queue))
	for i := range queue {
		waiting = append(waiting, queuedMessage{id: domain.MessageID(queue[i].ID), snapshot: pendingRecordDecision(&queue[i]), blocksClassic: !c.dm.pendingAllowsClassic(queue[i])})
	}
	return protection.contactProtection(ctx, peer, waiting)
}

// SendWaitingWithoutLayer is the author's explicit choice to send the
// message through, and every message waiting before it for peer's key,
// without the post-quantum layer. The queue keeps its order: the choice
// is recorded on those messages and the queue's drain sends them, head
// first; a message behind through keeps waiting. Returns how many messages
// took the choice.
//
// Refused with domain.ErrSendWithoutLayerRefused under require_layered or
// when one of the messages was composed under it — the choice is all or
// nothing, so no message overtakes one that may not go — and with
// domain.ErrHeldMessageNotFound when through no longer waits.
func (c *DesktopClient) SendWaitingWithoutLayer(ctx context.Context, peer domain.PeerIdentity, through domain.MessageID) (int, error) {
	protection, err := c.protectionGate()
	if err != nil {
		return 0, err
	}
	queue, err := c.dm.pendingQueueOf(ctx, peer)
	if err != nil {
		return 0, err
	}
	chosen, err := c.dm.waitingThrough(queue, through, protection)
	if err != nil {
		return 0, err
	}
	marked, err := c.chatLog.MarkSendWithoutLayer(ctx, peer, chosen)
	if err != nil {
		return 0, err
	}
	log.Info().Str("recipient", logID(peer.String())).Str("through", logID(string(through))).
		Int64("messages", marked).Msg("dm_queue_sent_without_layer_by_user")
	c.pendingQueues.ring(peer)
	return int(marked), nil
}

// waitingThrough is the ids of queue from its head through the message
// through, each of which the author may send without the layer.
func (d *DMCrypto) waitingThrough(queue []chatlog.Entry, through domain.MessageID, protection *DMProtection) ([]domain.MessageID, error) {
	var chosen []domain.MessageID
	for i := range queue {
		if !protection.withoutLayerOffered(pendingRecordDecision(&queue[i])) || !d.pendingAllowsClassic(queue[i]) {
			return nil, domain.ErrSendWithoutLayerRefused
		}
		chosen = append(chosen, domain.MessageID(queue[i].ID))
		if domain.MessageID(queue[i].ID) == through {
			return chosen, nil
		}
	}
	return nil, domain.ErrHeldMessageNotFound
}

// PreviewContactLayerRelease shows what releasing peer's post-quantum
// requirement would act on. A contact whose layer is not required is
// refused with domain.ErrContactLayerNotRequired.
func (c *DesktopClient) PreviewContactLayerRelease(ctx context.Context, peer domain.PeerIdentity) (domain.LayerReleasePreview, error) {
	protection, err := c.protectionGate()
	if err != nil {
		return domain.LayerReleasePreview{}, err
	}
	return protection.previewLayerRelease(ctx, peer)
}

// ConfirmContactLayerRelease releases peer's requirement as the preview
// token names showed it: later messages to the contact may go without the
// layer if it answers without one. Messages already waiting keep the
// snapshot they were composed under. Refused with
// domain.ErrLayerReleasePreviewStale when the contact's state moved since
// the preview.
func (c *DesktopClient) ConfirmContactLayerRelease(ctx context.Context, peer domain.PeerIdentity, token domain.LayerReleaseToken) error {
	protection, err := c.protectionGate()
	if err != nil {
		return err
	}
	return protection.confirmLayerRelease(ctx, peer, token)
}

// allowsSendWithoutLayer refuses the author's choice to send a message
// without the layer with domain.ErrSendWithoutLayerRefused unless the
// policy prefers the layer.
func (c *DesktopClient) allowsSendWithoutLayer() error {
	protection, err := c.protectionGate()
	if err != nil {
		return err
	}
	if protection.policy != domain.DMProtectionPreferLayered {
		return domain.ErrSendWithoutLayerRefused
	}
	return nil
}

// protectionGate is the gate the client's sends pass. A client built without
// a node or a state database has none, and there is no stored requirement
// to keep a mark in.
func (c *DesktopClient) protectionGate() (*DMProtection, error) {
	if c == nil || c.dm == nil || c.dm.protection == nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrContactLayerMarkUnavailable, ErrDMProtectionUnavailable)
	}
	return c.dm.protection, nil
}
