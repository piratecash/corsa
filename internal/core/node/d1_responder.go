package node

import (
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
)

// NewD1ResponderService builds a full node with the D1 responder ready before its first handshake.
func NewD1ResponderService(cfg config.Node, id *identity.Identity, bus *ebus.Bus) (*Service, error) {
	return newFindNodeReadyFullResponderCandidateService(cfg, id, bus)
}
