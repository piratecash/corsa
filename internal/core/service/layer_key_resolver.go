package service

import (
	"context"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/node"
)

// LayerKeyResolver is what the service needs from the node to decide how a
// direct message is protected (docs/protocol/layered-encryption.md,
// "Resolving a contact's layer key"): the contact's verified identity record
// and the contact's layer key. The node keeps nothing of the contact's layer
// requirement; the service owns it and records what these answers say.
//
// *node.Service implements it. The router depends on this narrow interface
// rather than on the node so that the decision can be driven by a mock.
type LayerKeyResolver interface {
	// VerifiedRecord reads the contact's verified record from the node's
	// trust store. The bool is false when the node holds none.
	VerifiedRecord(network domain.NetworkID, peer domain.PeerIdentity) (domain.VerifiedRecordView, bool)
	// EnsureLayerKey asks the contact's own node for its record and fetches
	// the key the request or the record names; every part it did not find
	// is absent from the result.
	EnsureLayerKey(ctx context.Context, request domain.LayerKeyRequest) (domain.LayerKeyResult, error)
}

// The node is the production resolver; a change of either side that breaks
// the contract fails here at compile time, not at the composition root.
var _ LayerKeyResolver = (*node.Service)(nil)
