package service

import (
	"context"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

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

// protectionGate is the gate the client's sends pass. A client built without
// a node or a state database has none, and there is no stored requirement
// to keep a mark in.
func (c *DesktopClient) protectionGate() (*DMProtection, error) {
	if c == nil || c.dm == nil || c.dm.protection == nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrContactLayerMarkUnavailable, ErrDMProtectionUnavailable)
	}
	return c.dm.protection, nil
}
