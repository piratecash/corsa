package node

import (
	"errors"
	"slices"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/ebus"
	"github.com/piratecash/corsa/internal/core/identity"
)

// NewLocalD2Service selects structural neighbors from authenticated loopback
// sessions. Supplying identities restricts selection and ingress to that set.
func NewLocalD2Service(cfg config.Node, id *identity.Identity, bus *ebus.Bus, neighbors ...domain.PeerIdentity) (*Service, error) {
	if id == nil || !d2Loopback(cfg.ListenAddress) || cfg.ProxyAddress != "" || len(neighbors) > 2 || (cfg.ConnectOnly != "" && !d2Loopback(cfg.ConnectOnly)) {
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
	return newD2LookupService(cfg, id, bus, false, slices.Clone(neighbors))
}

// NewXORLookupService enables bounded FIND_NODE routing over established
// authenticated sessions of an explicitly selected headless responder.
func NewXORLookupService(cfg config.Node, id *identity.Identity, bus *ebus.Bus) (*Service, error) {
	return newD2LookupService(cfg, id, bus, true, nil)
}

func newD2LookupService(cfg config.Node, id *identity.Identity, bus *ebus.Bus, xorRelay bool, neighbors []domain.PeerIdentity) (*Service, error) {
	s, err := NewD1ResponderService(cfg, id, bus)
	if err != nil {
		return nil, err
	}
	s.localD2 = &localD2Lookup{xorRelay: xorRelay, allowlist: neighbors, pending: make(map[domain.FindNodeRequestID]*localD2Request)}
	return s, nil
}

// The experimental address-sampling frames are confined to the loopback fixture.
func (s *Service) localD2DiscoveryEnabled() bool {
	return s.localD2 != nil && !s.localD2.xorRelay
}
