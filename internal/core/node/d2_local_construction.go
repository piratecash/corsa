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

// NewDHTService selects the mandatory role for a production node. The
// embedded SDK uses the same constructors without reading process settings.
func NewDHTService(cfg config.Node, id *identity.Identity, bus *ebus.Bus) (*Service, error) {
	switch cfg.Type {
	case config.NodeTypeFull:
		return NewXORLookupService(cfg, id, bus)
	case config.NodeTypeClient:
		return NewLightDHTService(cfg, id, bus)
	default:
		return nil, errors.New("DHT requires a full or client node")
	}
}

// NewLightDHTService uses existing client connections for local lookups
// and delivery. It neither samples contacts nor opens extra DHT connections.
func NewLightDHTService(cfg config.Node, id *identity.Identity, bus *ebus.Bus) (*Service, error) {
	s, err := newFindNodeLightClient(cfg, id, bus)
	if err != nil {
		return nil, err
	}
	s.localD2 = &localD2Lookup{pending: make(map[domain.FindNodeRequestID]*localD2Request)}
	return s, nil
}

// NewXORLookupService enables bounded FIND_NODE routing over established
// authenticated sessions of a full node.
func NewXORLookupService(cfg config.Node, id *identity.Identity, bus *ebus.Bus) (*Service, error) {
	return newD2LookupService(cfg, id, bus, true, nil)
}

func newD2LookupService(cfg config.Node, id *identity.Identity, bus *ebus.Bus, xorRelay bool, neighbors []domain.PeerIdentity) (*Service, error) {
	s, err := newFindNodeReadyFullResponderCandidateService(cfg, id, bus)
	if err != nil {
		return nil, err
	}
	s.localD2 = &localD2Lookup{
		xorRelay: xorRelay, allowlist: neighbors,
		loopbackDiscovery: d2LoopbackConfig(cfg),
		publicDiscovery:   xorRelay && d2PublicConfig(cfg),
		pending:           make(map[domain.FindNodeRequestID]*localD2Request),
	}
	if xorRelay && s.localD2DiscoveryEnabled() {
		for _, seed := range cfg.BootstrapPeers {
			s.peerProvider.allowD2LoopbackCandidate(domain.PeerAddress(seed))
		}
	}
	return s, nil
}

// A wildcard listener, proxy or non-local seed must never enable loopback sampling.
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
