package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/directmsg"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/node"
)

// dm_protection.go is the gate every outgoing direct message of the dm
// topic passes before it is sealed (docs/protocol/layered-encryption.md,
// "Sending under two layers"): it reads the contact's stored layer
// requirement, decides the protection by the table of
// dm_protection_decision.go, resolves the contact through the node when
// the table asks for it, and seals the message the way the decision says —
// both layers under the pinned key, or classic. A message the decision
// holds is not sealed at all: the caller is told ErrLayerKeyPending.
//
// The order is fixed: the requirement a node answer calls for is written
// before anything is sealed under it, and a failed write seals nothing.

var (
	// ErrLayerKeyPending: the message is not sealed because the contact's
	// layer state does not allow either protection yet — its key is still
	// being resolved, nothing says whether it has the layer, it downgraded,
	// or the author's policy requires the layer. Nothing was sent; the
	// message can be sent again once the state moves.
	ErrLayerKeyPending = errors.New("the recipient's post-quantum key is not known yet — the message is not sent")
	// ErrDMProtectionUnavailable: the send path has no protection gate, so
	// it cannot know which protection the contact requires and seals
	// nothing rather than a silent classic copy.
	ErrDMProtectionUnavailable = errors.New("service: direct messages cannot be sealed without the protection gate")
	// ErrClassicRefusedForRequiredLayer: a classic-only seal (the dm-v2 QA
	// branch) was asked for a contact the post-quantum layer is required
	// for.
	ErrClassicRefusedForRequiredLayer = errors.New("service: the contact requires the post-quantum layer; a classic-only seal is refused")
	// errLayerKeyNotPinnedAtSeal: the key handed to the seal does not hash
	// to the pin of its generation.
	errLayerKeyNotPinnedAtSeal = errors.New("service: the layer key is not the pinned one")
	errInvalidDMProtectionOpts = errors.New("service: invalid dm protection options")
)

// layerLookupBudget bounds one resolution of a contact: the node's live
// question and its key_material requests fit in it with room to spare.
const layerLookupBudget = 15 * time.Second

// layerLookupPause is how long a resolution that ended without both the
// record and the key keeps the next send of the same contact from asking
// again: a contact that is offline stays offline for longer than a burst
// of messages takes, and each of them would otherwise wait a full budget.
const layerLookupPause = 30 * time.Second

// DMProtectionOpts is everything the gate is built from; every field is
// required.
type DMProtectionOpts struct {
	// Resolver is the node's access to a contact's record and layer key.
	Resolver LayerKeyResolver
	// Requirements is the store of contact layer requirements: the only
	// source the decision reads and the only place an answer is written.
	Requirements ContactLayerRequirements
	// Identity is the author: both copies are sealed by it.
	Identity *identity.Identity
	// AuthorLayerKey is the author's own published layer key: the author's
	// copy is sealed under it, so the author reads its history back.
	AuthorLayerKey domain.LayerPublicKey
	// Network is the network the requirements are kept for and the layered
	// envelope is bound to: the node's own.
	Network domain.NetworkID
	// Policy is the author's protection policy.
	Policy domain.DMProtectionPolicy
	// Clock is the time decisions and merges are made at.
	Clock func() time.Time
}

// DMProtection is the gate. It holds no state of a contact besides the
// resolutions in flight: the stored requirement is the single source of
// truth, read again for every message.
type DMProtection struct {
	resolution     contactLayerResolution
	identity       *identity.Identity
	self           domain.PeerIdentity
	authorLayerKey domain.LayerPublicKey
	network        domain.NetworkID
	policy         domain.DMProtectionPolicy
	clock          func() time.Time
	lookups        *layerLookups
}

// sealedDM is what the gate sealed and the protection it sealed under.
type sealedDM struct {
	ciphertext string
	protection domain.MessageProtection
}

// NewDMProtection builds the gate. A missing dependency — nil, or a nil
// pointer behind the interface — or an author layer key that is not the
// identity's own for the network is refused.
func NewDMProtection(opts DMProtectionOpts) (*DMProtection, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	return &DMProtection{
		resolution: contactLayerResolution{
			resolver: opts.Resolver,
			recorder: newContactLayerRequirementRecorder(contactLayerRequirementRecorderOpts{
				Store: opts.Requirements,
				Clock: opts.Clock,
				Log:   log.Logger,
			}),
		},
		identity:       opts.Identity,
		self:           domain.PeerIdentityFromWire(opts.Identity.Address),
		authorLayerKey: opts.AuthorLayerKey,
		network:        opts.Network,
		policy:         opts.Policy,
		clock:          opts.Clock,
		lookups:        newLayerLookups(),
	}, nil
}

func (o DMProtectionOpts) validate() error {
	required := []struct {
		name       string
		dependency any
	}{
		{"resolver", o.Resolver},
		{"requirements", o.Requirements},
		{"identity", o.Identity},
		{"clock", o.Clock},
	}
	for _, dependency := range required {
		if missingDependency(dependency.dependency) {
			return fmt.Errorf("%w: no %s", errInvalidDMProtectionOpts, dependency.name)
		}
	}
	if !o.Policy.Valid() {
		return fmt.Errorf("%w: %w", errInvalidDMProtectionOpts, domain.ErrInvalidDMProtectionPolicy)
	}
	if _, err := domain.AppendLayerNetworkID(nil, o.Network); err != nil {
		return fmt.Errorf("%w: %w", errInvalidDMProtectionOpts, err)
	}
	own, err := o.Identity.LayerEncapsulationKey(o.Network, o.AuthorLayerKey.Kind, o.AuthorLayerKey.Gen)
	if err != nil {
		return fmt.Errorf("%w: author layer key: %w", errInvalidDMProtectionOpts, err)
	}
	if own.KID != o.AuthorLayerKey.KID {
		return fmt.Errorf("%w: the author layer key is not the identity's own", errInvalidDMProtectionOpts)
	}
	return nil
}

// sealDirectMessage seals msg to recipient under the protection the
// contact's stored requirement allows, resolving the contact first when
// the decision asks for it. ErrLayerKeyPending means nothing was sealed and
// the message waits; any other error is a failure of the store or of the
// seal itself.
func (p *DMProtection) sealDirectMessage(ctx context.Context, recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID) (sealedDM, error) {
	if recipient.Address == p.self {
		// A note to oneself has no contact requirement: both copies are the
		// author's own, under the author's own key.
		return p.sealLayeredDM(recipient, msg, id, p.authorLayerKey, p.authorLayerKey.KID)
	}
	key, err := p.requirementKey(recipient.Address)
	if err != nil {
		return sealedDM{}, err
	}
	decided, err := p.decide(ctx, key)
	if err != nil {
		return sealedDM{}, err
	}
	if decided.decision.lookup == lookupBeforeSending {
		if decided, err = p.decideAfterLookup(ctx, key); err != nil {
			return sealedDM{}, err
		}
	}
	return p.sealAsDecided(ctx, key, recipient, msg, id, decided)
}

// decidedProtection is a decision together with the stored state it was
// made from: a layered seal needs the pin the decision's key was checked
// against.
type decidedProtection struct {
	decision    protectionDecision
	requirement domain.ContactLayerRequirement
}

func (p *DMProtection) requirementKey(peer domain.PeerIdentity) (domain.ContactLayerRequirementKey, error) {
	return domain.NewContactLayerRequirementKey(p.network, p.self, peer, domain.LayerKindMLKEM768)
}

// decide reads the stored requirement and decides from it. A contact the
// user marked classic until it has keys is first checked against the record
// the node holds, so the mark ends with the first record that lists the
// kind rather than outliving it.
func (p *DMProtection) decide(ctx context.Context, key domain.ContactLayerRequirementKey) (decidedProtection, error) {
	requirement, err := p.resolution.recorder.Load(ctx, key)
	if err != nil {
		return decidedProtection{}, err
	}
	if requirement, err = p.resolution.endClassicMarkOnStoredKeys(ctx, key, requirement); err != nil {
		return decidedProtection{}, err
	}
	return p.decideOn(requirement, layerKeyChannelAvailable)
}

func (p *DMProtection) decideOn(requirement domain.ContactLayerRequirement, channel layerKeyChannel) (decidedProtection, error) {
	decision, err := decideProtection(requirement, protectionSignals{now: p.clock(), keyChannel: channel}, p.policy)
	if err != nil {
		return decidedProtection{}, err
	}
	return decidedProtection{decision: decision, requirement: requirement}, nil
}

// decideAfterLookup waits for the contact's resolution — the one in flight,
// or a new one — and decides again on what it stored. A sender whose ctx
// ends first, or a contact still within the pause after a fruitless
// resolution, is decided on the stored state as it is: the message waits.
func (p *DMProtection) decideAfterLookup(ctx context.Context, key domain.ContactLayerRequirementKey) (decidedProtection, error) {
	outcome, finished := p.lookups.await(ctx, key.Peer, p.clock, p.refreshFor(ctx, key))
	if ctx.Err() != nil {
		// The resolution goes on without this sender; the stored state is
		// what it was when the send began, so the message waits.
		return decidedProtection{}, fmt.Errorf("%w: %s", ErrLayerKeyPending, holdAwaitingKey)
	}
	if !finished {
		return p.decide(ctx, key)
	}
	if outcome.err != nil {
		return decidedProtection{}, outcome.err
	}
	channel := layerKeyChannelAvailable
	if errors.Is(outcome.refreshed.lookup, node.ErrLayerKeyChannelUnavailable) {
		channel = layerKeyChannelUnavailable
	}
	return p.decideOn(outcome.refreshed.requirement, channel)
}

// refreshFor is one resolution of the contact. It runs under its own
// budget, detached from the cancellation of the sender that started it: a
// sender that stops waiting leaves the resolution to finish and store its
// answer for the next message, instead of throwing away a half-received
// key.
func (p *DMProtection) refreshFor(ctx context.Context, key domain.ContactLayerRequirementKey) func() (contactLayerRefresh, error) {
	detached := context.WithoutCancel(ctx)
	return func() (contactLayerRefresh, error) {
		lookupCtx, cancel := context.WithTimeout(detached, layerLookupBudget)
		defer cancel()
		return p.resolution.refresh(lookupCtx, key)
	}
}

// sealAsDecided carries the decision out.
func (p *DMProtection) sealAsDecided(ctx context.Context, key domain.ContactLayerRequirementKey, recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID, decided decidedProtection) (sealedDM, error) {
	decision := decided.decision
	switch decision.action {
	case protectionSendLayered:
		if decision.lookup == lookupInBackground {
			p.lookups.startInBackground(key.Peer, p.clock, p.refreshFor(ctx, key))
		}
		layerKey, known := decision.key.Get()
		_, pinned, isPinned := decided.requirement.BestPinned()
		if !known || !isPinned {
			return sealedDM{}, fmt.Errorf("%w: the decision named no pinned key", errLayerKeyNotPinnedAtSeal)
		}
		return p.sealLayeredDM(recipient, msg, id, layerKey, pinned)
	case protectionSendClassic:
		return p.sealClassicDM(recipient, msg, id)
	default:
		return sealedDM{}, heldMessageError(decision)
	}
}

// heldMessageError is ErrLayerKeyPending with what the message waits for.
func heldMessageError(decision protectionDecision) error {
	reason, held := decision.hold.Get()
	if !held {
		return fmt.Errorf("%w: %s", ErrLayerKeyPending, decision.action)
	}
	return fmt.Errorf("%w: %s", ErrLayerKeyPending, reason)
}

// sealLayeredDM is the one production path to both layers. SHA-256 of the
// recipient's key is compared with its pin here, at the seal itself, so a
// key that reaches this point by any route is used only when it is the
// pinned one.
func (p *DMProtection) sealLayeredDM(recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID, recipientKey domain.LayerPublicKey, pinned domain.LayerKeyID) (sealedDM, error) {
	if pinned.IsZero() || domain.LayerKeyIDOf(recipientKey.EK) != pinned || recipientKey.KID != pinned {
		return sealedDM{}, errLayerKeyNotPinnedAtSeal
	}
	ciphertext, err := directmsg.EncryptLayeredForMessage(p.identity, recipient, msg, directmsg.LayeredMessageOpts{
		Network:           p.network,
		MessageID:         id,
		RecipientLayerKey: recipientKey,
		AuthorLayerKey:    p.authorLayerKey,
	})
	if err != nil {
		return sealedDM{}, err
	}
	protection, err := domain.LayeredMessageProtection(domain.LayerProfile1)
	if err != nil {
		return sealedDM{}, err
	}
	return sealedDM{ciphertext: ciphertext, protection: protection}, nil
}

// sealClassicDM seals the classic layer alone; the decision marked the
// message as sent without the post-quantum layer.
func (p *DMProtection) sealClassicDM(recipient domain.DMRecipient, msg domain.OutgoingDM, id domain.MessageID) (sealedDM, error) {
	ciphertext, err := directmsg.EncryptForMessageWithSignedReceipts(p.identity, recipient, msg, "dm", string(id), true)
	if err != nil {
		return sealedDM{}, err
	}
	return sealedDM{ciphertext: ciphertext, protection: domain.ClassicMessageProtection()}, nil
}

// refuseClassicOnly is asked before a seal that has no outer layer at all
// (the dm-v2 QA branch): it is refused for a contact the layer is required
// for, whatever the rest of the state says.
func (p *DMProtection) refuseClassicOnly(ctx context.Context, peer domain.PeerIdentity) error {
	if peer == p.self {
		return nil
	}
	key, err := p.requirementKey(peer)
	if err != nil {
		return err
	}
	requirement, err := p.resolution.recorder.Load(ctx, key)
	if err != nil {
		return err
	}
	if _, required := requirement.Standing.Required(); required {
		return ErrClassicRefusedForRequiredLayer
	}
	return nil
}

// lookupDue reports whether a send to peer would wait for the contact's
// resolution: the decision asks for it and no pause after a fruitless one
// holds. The router uses it to wait outside its send barrier.
func (p *DMProtection) lookupDue(ctx context.Context, peer domain.PeerIdentity) bool {
	if peer == p.self {
		return false
	}
	key, err := p.requirementKey(peer)
	if err != nil {
		return false
	}
	decided, err := p.decide(ctx, key)
	if err != nil {
		return false
	}
	return decided.decision.lookup == lookupBeforeSending && p.lookups.mayRun(key.Peer, p.clock)
}

// awaitLookup runs or joins the contact's resolution and waits for it
// within ctx. What it stored is read by the send that follows.
func (p *DMProtection) awaitLookup(ctx context.Context, peer domain.PeerIdentity) {
	key, err := p.requirementKey(peer)
	if err != nil {
		return
	}
	p.lookups.await(ctx, key.Peer, p.clock, p.refreshFor(ctx, key))
}

// markClassicUntilKeys stores the user's mark "classic until it has keys"
// for peer: while nothing is known about the contact's layer, its messages
// are sealed classic instead of held. It is refused for a contact whose
// layer is required (domain.ErrContactLayerRequired), and for the author
// itself, who has no contact requirement.
func (p *DMProtection) markClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error {
	key, err := p.requirementKey(peer)
	if err != nil {
		return err
	}
	_, err = p.resolution.recorder.MarkClassicUntilKeys(ctx, key)
	return err
}

// clearClassicUntilKeys takes the mark back: the contact's messages are
// decided by the table without it again.
func (p *DMProtection) clearClassicUntilKeys(ctx context.Context, peer domain.PeerIdentity) error {
	key, err := p.requirementKey(peer)
	if err != nil {
		return err
	}
	_, err = p.resolution.recorder.ClearClassicUntilKeys(ctx, key)
	return err
}
