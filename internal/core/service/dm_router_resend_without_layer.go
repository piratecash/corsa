package service

import (
	"github.com/rs/zerolog/log"

	"github.com/piratecash/corsa/internal/core/domain"
)

// dm_router_resend_without_layer.go is the author's resend of a message its
// recipient could not read under the post-quantum layer
// (docs/protocol/layered-encryption.md, "What the interface shows"): a new
// message with a new id, naming the original as the one it re-sends, sealed
// without the layer by the author's choice. The original keeps its terminal
// status; the resend is an ordinary send from there on.

// ResendWithoutLayer sends the text of original again to peer, without the
// layer. Refused with domain.ErrSendWithoutLayerRefused under
// require_layered, and with domain.ErrResendWithoutLayerNotOffered unless
// original is one of the author's own text messages in the open
// conversation settled for a reason that offers it.
func (r *DMRouter) ResendWithoutLayer(peer domain.PeerIdentity, original domain.MessageID) error {
	peer = normalizePeer(peer)
	if err := r.client.allowsSendWithoutLayer(); err != nil {
		return err
	}
	shown, err := r.resendableOriginal(peer, original)
	if err != nil {
		return err
	}
	log.Info().Str("recipient", logID(peer.String())).Str("original", logID(string(original))).Msg("dm_resend_without_layer_by_user")
	return r.SendMessageAsync(peer, domain.OutgoingDM{
		Body: shown.Body, ReplyTo: shown.ReplyTo, RetryOf: original, WithoutLayer: true,
	})
}

// resendableOriginal is the original as the conversation shows it, once
// its stored row confirms the verdict: the cache gives the text the author
// read, the store the terminal status and its reason, which the cache may
// show late.
func (r *DMRouter) resendableOriginal(peer domain.PeerIdentity, original domain.MessageID) (DirectMessage, error) {
	ref := domain.MessageRef{Topic: "dm", ID: string(original), Sender: r.client.id.Address, Recipient: peer.String()}
	shown, inConversation := r.cache.MessageByRef(ref)
	store := r.client.chatlog.Store()
	if !inConversation || store == nil || shown.Command != "" {
		return DirectMessage{}, domain.ErrResendWithoutLayerNotOffered
	}
	entry, found, err := store.EntryByRef(r.opContext(), ref)
	if err != nil {
		return DirectMessage{}, err
	}
	if !found {
		return DirectMessage{}, domain.ErrResendWithoutLayerNotOffered
	}
	reason, settled := ownMessageNoteOf(entry).Undeliverable.Get()
	if !settled || !reason.OffersResendWithoutLayer() {
		return DirectMessage{}, domain.ErrResendWithoutLayerNotOffered
	}
	return shown, nil
}
