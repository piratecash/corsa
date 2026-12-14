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
	if id == nil || !d2LoopbackConfig(cfg) || len(neighbors) > 2 {
		return nil, errors.New("D2 lookup: invalid local node configuration")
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
	s.localD2 = &localD2Lookup{
		xorRelay: xorRelay, allowlist: neighbors,
		loopbackDiscovery: d2LoopbackConfig(cfg),
		pending:           make(map[domain.FindNodeRequestID]*localD2Request),
	}
	if xorRelay && s.localD2DiscoveryEnabled() {
		for _, seed := range cfg.BootstrapPeers {
			s.peerProvider.allowD2LoopbackCandidate(domain.PeerAddress(seed))
		}
	}
	return s, nil
}

// Sampling is experimental. A wildcard listener, proxy or non-local seed
// must never opt into address exchange just by selecting the XOR role.
func d2LoopbackConfig(cfg config.Node) bool {
	if !d2Loopback(cfg.ListenAddress) || cfg.ProxyAddress != "" || (cfg.ConnectOnly != "" && !d2Loopback(cfg.ConnectOnly)) {
		return false
	}
	for _, seed := range cfg.BootstrapPeers {
		if !d2Loopback(seed) {
			return false
		}
	}
	return true
}

func (s *Service) localD2DiscoveryEnabled() bool {
	return s.localD2 != nil && s.localD2.loopbackDiscovery
}
