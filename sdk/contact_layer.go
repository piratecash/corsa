package sdk

import (
	"context"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/service"
)

// PeerIdentity is a node's identity: the 40 lowercase hex characters of its
// address. The zero value names nobody.
type PeerIdentity = domain.PeerIdentity

// ParsePeerIdentity parses the text form of a peer identity.
func ParsePeerIdentity(text string) (PeerIdentity, error) {
	return domain.ParsePeerIdentity(text)
}

// These errors retain their identity across the SDK's in-process boundary.
var (
	// ErrLayerKeyPending: the recipient's post-quantum layer is not resolved
	// yet and no rule allows a classic message. SendDirectMessage no longer
	// returns it — such a message is held in the recipient's queue and its
	// DirectMessage.Protection says awaiting_key — and the value is kept so
	// that code matching it with errors.Is still compiles.
	ErrLayerKeyPending = service.ErrLayerKeyPending
	// ErrContactLayerRequired: MarkContactClassicUntilKeys was refused
	// because the contact's post-quantum layer is already required, where
	// the mark would not act.
	ErrContactLayerRequired = domain.ErrContactLayerRequired
	// ErrContactLayerMarkUnavailable: the runtime has no protection gate to
	// keep the mark in.
	ErrContactLayerMarkUnavailable = domain.ErrContactLayerMarkUnavailable
)

// MarkContactClassicUntilKeys marks peer "classic until it has keys": while
// nothing is known about the contact's post-quantum layer, messages to it are
// sealed with the classic layer alone instead of being held — they are NOT
// protected against a quantum adversary. Use it for contacts that cannot
// answer the layer lookup: builds before the layer, or a runtime without
// the datagram plane (the SDK default). The first verified record of the
// contact that lists its layer key ends the mark by itself; from then on
// the layer is required. A contact whose layer is already required is
// refused with ErrContactLayerRequired. The mark is stored in the runtime's
// state database and survives a restart.
func (r *Runtime) MarkContactClassicUntilKeys(ctx context.Context, peer PeerIdentity) error {
	return r.changeContactClassicMark(ctx, peer, r.client.MarkContactClassicUntilKeys)
}

// ClearContactClassicUntilKeys takes the mark back: messages to a contact
// nothing is known about are held again until its layer is resolved.
func (r *Runtime) ClearContactClassicUntilKeys(ctx context.Context, peer PeerIdentity) error {
	return r.changeContactClassicMark(ctx, peer, r.client.ClearContactClassicUntilKeys)
}

func (r *Runtime) changeContactClassicMark(ctx context.Context, peer PeerIdentity, change func(context.Context, domain.PeerIdentity) error) error {
	if !r.beginOperation() {
		return errClosed
	}
	defer r.endOperation()
	// Merged with the runtime's own context, like a command: the write
	// must not outlive the shutdown's operation drain.
	changeCtx, release := r.commandContext(ctx)
	defer release()
	return change(changeCtx, peer)
}
