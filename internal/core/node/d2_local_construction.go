package node

import (
	"errors"
	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
	"slices"
)

// NewLocalD2Service enables recursive lookup on a closed set of adjacent
// loopback peers. Neighbors are identities, never routes or target addresses.
func NewLocalD2Service(cfg config.Node, id *identity.Identity, bus *ebus.Bus, neighbors ...domain.PeerIdentity) (*Service, error) {
	if id == nil || !d2Loopback(cfg.ListenAddress) || cfg.ProxyAddress != "" || len(neighbors) < 1 || len(neighbors) > 2 || (cfg.ConnectOnly != "" && !d2Loopback(cfg.ConnectOnly)) {
		return nil, errors.New("D2 lookup: invalid local node configuration")
	}
	for _, address := range cfg.BootstrapPeers {
		if !d2Loopback(address) {
			return nil, errors.New("D2 lookup: bootstrap must be loopback")
		}
	}
	for i, n := range neighbors {
		if n.IsZero() || n.String() == id.Address || slices.Contains(neighbors[:i], n) {
			return nil, errors.New("D2 lookup: invalid neighbor identity")
		}
	}
	s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, bus)
	if err != nil {
		return nil, err
	}
	s.localD2 = &localD2Lookup{neighbors: slices.Clone(neighbors), pending: make(map[domain.FindNodeRequestID]*localD2Request)}
	return s, nil
}
