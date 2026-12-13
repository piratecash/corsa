package domain

import "errors"

// send_without_layer.go names the refusals of the author's explicit choice
// to send a message without the post-quantum layer — the one-off action on
// a message waiting for its recipient's key, on the head of the queue and
// every message before a chosen one, and the resend of a message its
// recipient could not read. A caller across a transport boundary tells them
// apart by errors.Is.

var (
	// ErrSendWithoutLayerRefused: the author's policy requires the layer
	// (require_layered), or the message was composed under it, so no message
	// is ever sent without it — not even by the author's own choice.
	ErrSendWithoutLayerRefused = errors.New("domain: the protection policy requires the post-quantum layer; sending without it is refused")
	// ErrHeldMessageNotFound: the message the choice names does not wait in
	// its recipient's queue any more — it was sent, settled or deleted
	// meanwhile.
	ErrHeldMessageNotFound = errors.New("domain: the message no longer waits for its recipient's key")
	// ErrResendWithoutLayerNotOffered: the message the resend names is not
	// one of the author's own messages settled for a reason that offers it
	// (UndeliverableReason.OffersResendWithoutLayer).
	ErrResendWithoutLayerNotOffered = errors.New("domain: the message cannot be resent without the post-quantum layer")
)
