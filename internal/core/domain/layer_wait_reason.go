package domain

import "errors"

// ErrInvalidLayerWaitReason marks a value that is not a reason a message
// waits for its recipient's layer key, on encode or decode.
var ErrInvalidLayerWaitReason = errors.New("domain: invalid layer wait reason")

// LayerWaitReason is why one of the author's own messages still waits in
// its recipient's queue (delivery status awaiting_key). It is not stored: it
// is read from the contact's state and the message's place in the queue
// when the author asks, so it always says what holds the message now.
//
// It starts at one: the zero value is no reason.
type LayerWaitReason uint8

const (
	// LayerWaitContactDowngraded — the layer is required, and the contact's
	// own node answered without it: the contact downgraded.
	LayerWaitContactDowngraded LayerWaitReason = iota + 1
	// LayerWaitAwaitingKey — the layer is required and its key is not known
	// yet; the message goes by itself once it is.
	LayerWaitAwaitingKey
	// LayerWaitKeyChannelUnavailable — the key is not known, and this node
	// has no datagram plane to request it with.
	LayerWaitKeyChannelUnavailable
	// LayerWaitLayerUnknown — nothing says yet whether the contact has the
	// layer; the message waits for its answer.
	LayerWaitLayerUnknown
	// LayerWaitPolicyRequiresLayer — the contact has no layer, and the
	// author's policy (or the message's own snapshot) requires it.
	LayerWaitPolicyRequiresLayer
	// LayerWaitBehindEarlierMessage — the message is not the head of its
	// queue: an earlier one to the same contact goes first.
	LayerWaitBehindEarlierMessage
)

var layerWaitReasonText = textEnum[LayerWaitReason]{
	LayerWaitContactDowngraded:     "contact_downgraded",
	LayerWaitAwaitingKey:           "awaiting_key",
	LayerWaitKeyChannelUnavailable: "key_channel_unavailable",
	LayerWaitLayerUnknown:          "layer_unknown",
	LayerWaitPolicyRequiresLayer:   "policy_requires_layer",
	LayerWaitBehindEarlierMessage:  "behind_earlier_message",
}

// Valid reports whether r is one of the reasons.
func (r LayerWaitReason) Valid() bool { return layerWaitReasonText.valid(r) }

// String returns the text form, or "unset" for a value that is not a reason.
func (r LayerWaitReason) String() string { return layerWaitReasonText.name(r) }

// MarshalText refuses a value that is not a reason.
func (r LayerWaitReason) MarshalText() ([]byte, error) {
	return layerWaitReasonText.marshal(r, ErrInvalidLayerWaitReason)
}

// UnmarshalText accepts exactly the texts MarshalText produces. The receiver
// is left untouched on failure.
func (r *LayerWaitReason) UnmarshalText(text []byte) error {
	reason, err := layerWaitReasonText.unmarshal(text, ErrInvalidLayerWaitReason)
	if err != nil {
		return err
	}
	*r = reason
	return nil
}
