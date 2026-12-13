package service

import (
	"context"

	"github.com/piratecash/corsa/internal/core/domain"
)

// contact_protection_view.go answers what the author is shown about a
// contact's post-quantum protection and the messages that wait for it: the
// contact's stored state, and for each waiting message why it waits now and
// whether the author may send it without the layer. It reads and decides;
// it changes nothing, so asking it never ends a mark or starts a lookup.

// ContactProtectionView is the contact's protection as the author sees it.
type ContactProtectionView struct {
	// Policy is the author's protection policy the gate seals under.
	Policy domain.DMProtectionPolicy
	// RequiredSince is the record the layer has been required since;
	// absent while it is not required.
	RequiredSince domain.Optional[domain.IdentityRecordSeq]
	// KeyVerified says a key of the contact is pinned from a verified
	// record.
	KeyVerified bool
	// Downgraded says the contact's own node answered without the layer
	// while it is required.
	Downgraded bool
	// KeyConflicts counts the records that named another key for the
	// contact than the pinned one.
	KeyConflicts uint32
	// ClassicUntilKeys is the author's mark "no PQ until keys".
	ClassicUntilKeys bool
	// Queue is the contact's messages waiting for its key, head first.
	Queue []QueuedMessageView
}

// QueuedMessageView is one waiting message.
type QueuedMessageView struct {
	ID domain.MessageID
	// Wait is why the message waits; absent for a head the queue is about
	// to send.
	Wait domain.Optional[domain.LayerWaitReason]
	// WithoutLayerOffered says the author may send it without the layer:
	// the policy, and the one it was composed under, prefer the layer.
	WithoutLayerOffered bool
}

// WithoutLayerAllowed reports whether the author's policy allows any
// message to the contact to be sent without the layer by their choice.
func (v ContactProtectionView) WithoutLayerAllowed() bool {
	return v.Policy == domain.DMProtectionPreferLayered
}

// Queued finds the waiting message id.
func (v ContactProtectionView) Queued(id domain.MessageID) (QueuedMessageView, bool) {
	for _, queued := range v.Queue {
		if queued.ID == id {
			return queued, true
		}
	}
	return QueuedMessageView{}, false
}

// queuedMessage is a waiting message as the view needs it: its id and the
// decision snapshot it was stored with, absent when the row stores none
// this build can read.
type queuedMessage struct {
	blocksClassic bool
	id            domain.MessageID
	snapshot      domain.Optional[domain.PendingDMDecision]
}

// holdWaitReasons names, for the author, each reason the gate holds a
// message for.
var holdWaitReasons = map[protectionHoldReason]domain.LayerWaitReason{
	holdContactDowngraded:     domain.LayerWaitContactDowngraded,
	holdAwaitingKey:           domain.LayerWaitAwaitingKey,
	holdKeyChannelUnavailable: domain.LayerWaitKeyChannelUnavailable,
	holdLayerUnknown:          domain.LayerWaitLayerUnknown,
	holdPolicyRequiresLayer:   domain.LayerWaitPolicyRequiresLayer,
}

// contactProtection reads the contact's stored state and decides, the way
// the queue's next drain would, why each of queue waits. queue is the
// contact's waiting messages, head first.
func (p *DMProtection) contactProtection(ctx context.Context, peer domain.PeerIdentity, queue []queuedMessage) (ContactProtectionView, error) {
	key, err := p.requirementKey(peer)
	if err != nil {
		return ContactProtectionView{}, err
	}
	requirement, err := p.resolution.recorder.Load(ctx, key)
	if err != nil {
		return ContactProtectionView{}, err
	}
	channel := layerKeyChannelAvailable
	if p.lookups.keyChannelUnavailable(peer, p.clock()) {
		channel = layerKeyChannelUnavailable
	}
	decided, err := p.decideOn(requirement, channel)
	if err != nil {
		return ContactProtectionView{}, err
	}
	view := contactStateView(requirement, p.policy)
	canChooseClassic := true
	for at, queued := range queue {
		canChooseClassic = canChooseClassic && !queued.blocksClassic
		wait := domain.Some(domain.LayerWaitBehindEarlierMessage)
		if at == 0 {
			wait = headWaitReason(decided.decision, queued.snapshot)
		}
		view.Queue = append(view.Queue, QueuedMessageView{
			ID: queued.id, Wait: wait, WithoutLayerOffered: canChooseClassic && p.withoutLayerOffered(queued.snapshot),
		})
	}
	return view, nil
}

// contactStateView is the stored state of the contact as shown.
func contactStateView(requirement domain.ContactLayerRequirement, policy domain.DMProtectionPolicy) ContactProtectionView {
	view := ContactProtectionView{
		Policy:           policy,
		Downgraded:       requirement.Downgraded.Present(),
		KeyConflicts:     requirement.KeyConflicts,
		ClassicUntilKeys: requirement.ClassicUntilKeys,
	}
	if seq, required := requirement.Standing.Required(); required {
		view.RequiredSince = domain.Some(seq)
	}
	_, _, view.KeyVerified = requirement.BestPinned()
	return view
}

// headWaitReason is why the head of the queue waits under decision. A
// classic send the message's snapshot forbids waits for the policy it was
// composed under, or for the key the contact was required to have then.
func headWaitReason(decision protectionDecision, snapshot domain.Optional[domain.PendingDMDecision]) domain.Optional[domain.LayerWaitReason] {
	switch decision.action {
	case protectionHold:
		reason, held := decision.hold.Get()
		if !held {
			return domain.None[domain.LayerWaitReason]()
		}
		return domain.Some(holdWaitReasons[reason])
	case protectionSendClassic:
		composed, stored := snapshot.Get()
		if !stored || !pendingForbidsClassic(composed) {
			return domain.None[domain.LayerWaitReason]()
		}
		if composed.Policy() == domain.DMProtectionRequireLayered {
			return domain.Some(domain.LayerWaitPolicyRequiresLayer)
		}
		return domain.Some(domain.LayerWaitAwaitingKey)
	default:
		return domain.None[domain.LayerWaitReason]()
	}
}

// withoutLayerOffered reports whether a message stored with snapshot may be
// sent without the layer by the author's choice: sealWithoutLayerByUser
// would accept it.
func (p *DMProtection) withoutLayerOffered(snapshot domain.Optional[domain.PendingDMDecision]) bool {
	composed, stored := snapshot.Get()
	return stored && p.policy == domain.DMProtectionPreferLayered && composed.Policy() == domain.DMProtectionPreferLayered
}
