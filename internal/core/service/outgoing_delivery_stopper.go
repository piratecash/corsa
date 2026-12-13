package service

import (
	"context"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// OutgoingDeliveryStopper ends the node's delivery of one of this node's own
// direct messages once the service settled it undeliverable
// (docs/protocol/layered-encryption.md, "Terminal status"): every place that
// could still put the envelope on the wire is emptied, and the recipient is
// asked for nothing. Calling it again for the same message finds nothing and
// succeeds.
//
// *node.Service implements it. The router depends on this narrow interface so
// that what a settlement stops can be observed by a test.
type OutgoingDeliveryStopper interface {
	StopOutgoingDelivery(ctx context.Context, ref domain.MessageRef, reason domain.UndeliverableReason) (node.StopOutgoingDeliveryResult, error)
}

// The node is the production stopper; a change of either side that breaks
// the contract fails here at compile time, not at the composition root.
var _ OutgoingDeliveryStopper = (*node.Service)(nil)
