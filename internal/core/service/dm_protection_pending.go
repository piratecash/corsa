package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_protection_pending.go is the gate's part in a message held for its
// recipient's layer key (docs/protocol/layered-encryption.md, "The pending
// message"): the decision snapshot the message is stored with, the seal of
// a held message when its queue is drained, and the one resolution a drain
// may wait for.

// layerLookupAnswer is how a resolution the queue waited for ended. The
// queue's schedule depends on it: a busy node is asked again after the same
// pause, a contact that answered nothing after a longer one.
type layerLookupAnswer uint8

const (
	// layerLookupNotRun — no resolution ran: none was due, the contact is
	// within the pause after a fruitless one, or the wait ended first.
	layerLookupNotRun layerLookupAnswer = iota + 1
	// layerLookupFinished — the resolution ran and stored what it found.
	layerLookupFinished
	// layerLookupNodeBusy — the node refused the request: too many in
	// flight. It says nothing about the contact.
	layerLookupNodeBusy
)

// pendingDecisionFor is the snapshot a message held for peer is stored
// with: the author's policy and the kinds the contact's requirement makes
// mandatory, both as they are when the message is composed. A message held
// under a required kind never leaves the queue as classic by itself, even if
// the stored state later says nothing of the layer. A message that requires
// the layer of its own (requireLayer, a re-send of a layered message) is
// stored as if the contact required it.
func (p *DMProtection) pendingDecisionFor(ctx context.Context, peer domain.PeerIdentity, requireLayer bool) (domain.PendingDMDecision, error) {
	key, err := p.requirementKey(peer)
	if err != nil {
		return domain.PendingDMDecision{}, err
	}
	requirement, err := p.resolution.recorder.Load(ctx, key)
	if err != nil {
		return domain.PendingDMDecision{}, err
	}
	if _, required := requirement.Standing.Required(); required || requireLayer {
		return domain.NewPendingDMDecision(p.policy, key.Kind)
	}
	return domain.NewPendingDMDecision(p.policy)
}

// sealPendingDM seals a held message the way the contact's stored state
// allows now. It never resolves the contact itself — the queue waited for
// that outside the conversation's barrier — and it never seals classic a
// message whose snapshot forbade it: that takes the user's explicit choice.
// ErrLayerKeyPending means the message keeps waiting.
func (p *DMProtection) sealPendingDM(ctx context.Context, recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID, snapshot domain.PendingDMDecision) (sealedDM, error) {
	if msg.WithoutLayer {
		return p.sealWithoutLayerByUser(recipient, msg, id, snapshot.Policy())
	}
	key, err := p.requirementKey(recipient.Address)
	if err != nil {
		return sealedDM{}, err
	}
	decided, err := p.decide(ctx, key)
	if err != nil {
		return sealedDM{}, err
	}
	if decided.decision.action == protectionSendClassic && pendingForbidsClassic(snapshot) {
		return sealedDM{}, fmt.Errorf("%w: %s", ErrLayerKeyPending, holdPolicyRequiresLayer)
	}
	return p.sealAsDecided(ctx, key, recipient, msg, id, decided)
}

// pendingForbidsClassic reports whether the snapshot of a held message rules
// out sealing it classic without the user's choice: a kind was required, or
// the author's policy required the layer, when it was composed.
func pendingForbidsClassic(snapshot domain.PendingDMDecision) bool {
	return len(snapshot.RequiredKinds()) > 0 || snapshot.Policy() == domain.DMProtectionRequireLayered
}

// awaitLookupAnswer runs or joins the contact's resolution, waits for it
// within ctx, and says how it ended. What it stored is read by the send or
// the drain that follows.
func (p *DMProtection) awaitLookupAnswer(ctx context.Context, peer domain.PeerIdentity) layerLookupAnswer {
	key, err := p.requirementKey(peer)
	if err != nil {
		return layerLookupNotRun
	}
	outcome, finished := p.lookups.await(ctx, key.Peer, p.clock, p.refreshFor(key))
	switch {
	case !finished:
		return layerLookupNotRun
	case errors.Is(outcome.refreshed.lookup, node.ErrLayerKeyRequestsBusy):
		return layerLookupNodeBusy
	default:
		return layerLookupFinished
	}
}

// liftLookupPause ends the pause after a fruitless resolution of peer: the
// queue was woken by news about the contact, and the next drain should ask.
func (p *DMProtection) liftLookupPause(peer domain.PeerIdentity) {
	p.lookups.liftPause(peer)
}
