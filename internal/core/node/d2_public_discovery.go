package node

import (
	"encoding/json"
	"net"
	"net/netip"
	"slices"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// Public and loopback sampling never share a capability, frame or address space.
const (
	d2PublicRequest = "overlay_xor_sample"
	d2PublicReply   = "overlay_xor_sample_reply"
)

func d2PublicConfig(cfg config.Node) bool {
	if cfg.AllowPrivatePeers || cfg.ProxyAddress != "" || !cfg.EffectiveListenerEnabled() {
		return false
	}
	host, _, err := net.SplitHostPort(cfg.ListenAddress)
	if err != nil {
		return false
	}
	if host == "" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && (ip.IsUnspecified() || d2PublicIP(ip))
}

// Exclude special-use blocks in addition to the ordinary peer-exchange filter.
// Accept only native IPv4 and global IPv6 unicast, never host names or tunnels.
var d2SpecialUse = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

func d2PublicIP(ip netip.Addr) bool {
	if ip.Zone() != "" || !ip.IsGlobalUnicast() || isNonRoutableIP(net.IP(ip.AsSlice())) {
		return false
	}
	if ip.Is6() && ip.As16()[0]>>5 != 1 {
		return false
	}
	for _, block := range d2SpecialUse {
		if block.Contains(ip) {
			return false
		}
	}
	return true
}

func d2PublicEndpoint(raw string) bool {
	ep, err := netip.ParseAddrPort(raw)
	return err == nil && ep.Port() >= 1024 && d2PublicIP(ep.Addr()) && ep.String() == raw
}

func (s *Service) d2DiscoveryEnabled() bool {
	return s.localD2 != nil && (s.localD2.loopbackDiscovery || s.localD2.publicDiscovery)
}

func (s *Service) d2SamplingCapability() domain.Capability {
	if s.localD2.publicDiscovery {
		return domain.CapOverlayXORSampleV1
	}
	return domain.CapLocalD2SampleV1
}

func (s *Service) d2RequestType() string {
	if s.localD2.publicDiscovery {
		return d2PublicRequest
	}
	return d2SampleRequest
}

func (s *Service) d2ReplyType() string {
	if s.localD2.publicDiscovery {
		return d2PublicReply
	}
	return d2SampleReply
}

func (s *Service) d2AddressAllowed(raw string) bool {
	if s.localD2.publicDiscovery {
		return d2PublicEndpoint(raw)
	}
	return d2Loopback(raw)
}

type d2Candidate struct {
	id   domain.PeerIdentity
	addr domain.PeerAddress
}

// peerMu held. Only the exact endpoint of a confirmed outgoing session
// may be shared. Fail closed on missing metadata, aliases and fallback ports.
func (s *Service) d2AnnounceableLocked(info connInfo) bool {
	if string(info.address) != info.remoteAddr || !d2PublicEndpoint(info.remoteAddr) {
		return false
	}
	slots := s.loadCMSlotsSnapshot()
	if slots == nil {
		return false
	}
	slot, ok := slots.byAddress[info.address]
	if !ok || slot.State != domain.SlotStateActive || (slot.ConnectedAddress != nil && *slot.ConnectedAddress != info.address) {
		return false
	}
	pm := s.persistedMeta[info.address]
	if pm == nil || pm.AnnounceState != announceStateAnnounceable || pm.TrustedAdvertiseSource != trustedAdvertiseSourceOutbound || pm.TrustedAdvertiseIP == nil {
		return false
	}
	return net.JoinHostPort(pm.TrustedAdvertiseIP.String(), pm.TrustedAdvertisePort) == info.remoteAddr
}

// A signed record certifies identity and keys, never a third party's address.
// No record from a hint is imported into the contact or trust stores.
type d2Contact struct {
	Address string                        `json:"address"`
	ID      domain.PeerIdentity           `json:"id"`
	Record  protocol.SignedIdentityRecord `json:"record"`
}

func (s *Service) d2PublicContacts(best []d2Candidate, network domain.NetworkID) (json.RawMessage, error) {
	contacts := make([]d2Contact, 0, len(best))
	var groups []string
	for _, peer := range best {
		if peer.id.IsZero() {
			continue
		}
		host, _, _ := net.SplitHostPort(string(peer.addr))
		group := subnetGroupKey(host)
		if group == "" || slices.Contains(groups, group) {
			continue
		}
		record, _, ok := s.trust.recordFor(network, peer.id)
		if ok {
			groups = append(groups, group)
			contacts = append(contacts, d2Contact{string(peer.addr), peer.id, record})
		}
	}
	return json.Marshal(contacts)
}

// Only invoked after consuming a live, single-use challenge. Bound decoding
// and signature checks before the frame gets anywhere near the dial queue.
func d2VerifiedContacts(raw json.RawMessage, self, source domain.PeerIdentity, bucket int) ([]d2Contact, bool) {
	const limit = d2SampleLimit * (domain.MaxIdentityRecordBytes + 256)
	if len(raw) == 0 || len(raw) > limit || raw[0] != '[' {
		return nil, false
	}
	var records []json.RawMessage
	if json.Unmarshal(raw, &records) != nil || len(records) > d2SampleLimit {
		return nil, false
	}
	var contacts []d2Contact
	var groups []string
	for _, item := range records {
		var c d2Contact
		if json.Unmarshal(item, &c) != nil || !d2PublicEndpoint(c.Address) || c.ID == source || c.ID == self || d2Bucket(self, c.ID) != bucket {
			return nil, false
		}
		host, _, _ := net.SplitHostPort(c.Address)
		group := subnetGroupKey(host)
		if group == "" || slices.Contains(groups, group) || slices.ContainsFunc(contacts, func(other d2Contact) bool { return other.ID == c.ID }) {
			return nil, false
		}
		network := domain.NetworkID(networkName)
		if c.Record.Version == domain.IdentityRecordVersion {
			network = domain.LegacyMainnetID
		}
		if _, err := protocol.VerifyIdentityRecord(c.Record, network, c.ID); err != nil {
			return nil, false
		}
		groups = append(groups, group)
		contacts = append(contacts, c)
	}
	return contacts, true
}
