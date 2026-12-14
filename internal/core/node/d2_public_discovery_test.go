package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/identity"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// No external endpoints. Run inside a networkless Linux namespace with
// five global-unicast IPv4 aliases on lo, each in a different /24.
func TestXORLookupIsolatedPublic(t *testing.T) {
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skip("requires isolated Linux lo")
	}
	addresses, err := lo.Addrs()
	if err != nil {
		t.Fatal(err)
	}
	var hosts []string
	for _, a := range addresses {
		p, err := netip.ParsePrefix(a.String())
		if err == nil && p.Addr().Is4() && d2PublicIP(p.Addr()) {
			hosts = append(hosts, p.Addr().String())
		}
	}
	if len(hosts) != 5 {
		t.Skip("requires five IPv4 aliases on isolated lo")
	}
	const (
		relay = iota
		seed
		first
		second
		spare
		count
	)
	var nodes [count]*Service
	var ids [count]domain.PeerIdentity
	var addr [count]string
	for i := range addr {
		addr[i] = net.JoinHostPort(hosts[i], "64646")
	}
	// R starts with W only. W learns two contacts after R's get_peers sync.
	// The contacts cover two different empty buckets at R.
	for i := range nodes {
		cfg, key := readyTestInputs(t)
		for {
			ids[i] = domain.PeerIdentityFromWire(key.Address)
			b := d2Bucket(ids[relay], ids[i])
			if i == relay || i == seed && b >= 2 || i >= first && b == (i-first)%2 {
				break
			}
			key, err = identity.Generate()
			if err != nil {
				t.Fatal(err)
			}
		}
		cfg.AllowPrivatePeers = false
		cfg.EnableDatagramV1 = true
		cfg.ListenAddress = addr[i]
		cfg = deriveTestAdvertisePort(cfg)
		cfg.MaxOutgoingPeers = 3
		if i == relay {
			cfg.BootstrapPeers = []string{addr[seed]}
		}
		nodes[i], err = NewXORLookupService(cfg, key, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	var cut context.CancelFunc
	for _, i := range []int{first, second, spare, seed, relay} {
		ctx, cancel := context.WithCancel(t.Context())
		if i == first {
			cut = cancel
		}
		_, stop := startTestService(t, ctx, cancel, nodes[i])
		t.Cleanup(stop)
	}
	linked := func(i, j int) bool { return nodes[i].d2NextHop(domain.PeerIdentity{}, ids[j]).id == ids[j] }
	r, w := nodes[relay], nodes[seed]
	waitFor(t, 5*time.Second, "R → W", func() bool { return linked(relay, seed) && linked(seed, relay) })
	for _, j := range []int{first, second} {
		if !w.addPeerAddress(domain.PeerAddress(addr[j]), "", domain.PeerIdentity{}) {
			t.Fatal("W could not add candidate")
		}
	}
	w.connManager.EmitHint(NewPeersDiscovered{Count: 2})
	waitFor(t, 4*time.Second, "W has authenticated both contacts and received their signed records", func() bool {
		for _, j := range []int{first, second} {
			if !linked(seed, j) {
				return false
			}
			if _, _, ok := w.trust.recordFor(domain.NetworkID(networkName), ids[j]); !ok {
				return false
			}
		}
		return true
	})
	for _, j := range []int{first, second} {
		if r.peerProvider.KnownPeerStatic(domain.PeerAddress(addr[j])) != nil {
			t.Fatal("candidate leaked via ordinary peer exchange")
		}
	}
	var previous time.Time
	for _, j := range []int{first, second, spare} {
		if j == spare {
			// The spare belongs to bucket 0, already swept on startup. W
			// learns it only now, then the original relay disappears.
			if !w.addPeerAddress(domain.PeerAddress(addr[spare]), "", domain.PeerIdentity{}) {
				t.Fatal("W could not add spare")
			}
			w.connManager.EmitHint(NewPeersDiscovered{Count: 1})
			waitFor(t, 4*time.Second, "W knows the spare", func() bool {
				_, _, ok := w.trust.recordFor(domain.NetworkID(networkName), ids[spare])
				return ok && linked(seed, spare)
			})
			if r.peerProvider.KnownPeerStatic(domain.PeerAddress(addr[spare])) != nil {
				t.Fatal("spare known before disconnect")
			}
			cut()
		}
		if j == spare {
			waitFor(t, 2*d2SampleInterval, "spare admitted during the old slot's reconnect cycle", func() bool {
				return r.peerProvider.KnownPeerStatic(domain.PeerAddress(addr[spare])) != nil
			})
		}
		waitFor(t, d2DialWait, fmt.Sprintf("R dials contact %d", j), func() bool { return linked(relay, j) })
		if r.connManager.SlotCount() > 3 {
			t.Fatal("exceeded outbound slot limit")
		}
		d := &r.localD2.discovery
		d.mu.Lock()
		requested := d.requested
		d.mu.Unlock()
		if requested.IsZero() || requested.Sub(previous) < d2SampleInterval {
			t.Fatal("startup bypassed sample budget")
		}
		previous = requested
		res, err := r.LookupLocalD2(t.Context(), ids[j])
		if err != nil {
			t.Fatal(err)
		}
		if err := protocol.VerifyFindNodeAnswer(res.Answer, res.Request, domain.NetworkID(networkName)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestXORLookupPublicContactValidation(t *testing.T) {
	cfg, key := readyTestInputs(t)
	cfg.AllowPrivatePeers = false
	cfg.ListenAddress = ":64646"
	s, err := NewXORLookupService(cfg, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !capsContain(s.localHandshakeCapabilities(), domain.CapOverlayXORSampleV1) || capsContain(s.localHandshakeCapabilities(), domain.CapLocalD2SampleV1) {
		t.Fatal("public and local sampling capabilities mixed")
	}
	record, body := s.SelfIdentityRecord()
	self := body.Address
	self[0] ^= 0x80
	source := self
	source[0] ^= 0x20
	good := d2Contact{Address: "11.24.1.10:64646", ID: body.Address, Record: record}
	verify := func(want bool, bucket int, contacts ...d2Contact) {
		t.Helper()
		raw, err := json.Marshal(contacts)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := d2VerifiedContacts(raw, self, source, bucket)
		if ok != want || ok && len(got) != len(contacts) {
			t.Fatalf("contact validation: got %t, want %t", ok, want)
		}
	}
	verify(true, 0, good)
	verify(false, 1, good)
	verify(false, 0, good, good)
	verify(false, 0, good, good, good)
	for _, address := range []string{"127.0.0.1:64646", "10.0.0.1:64646", "100.64.0.1:64646", "169.254.1.10:64646", "[::1]:64646", "[::ffff:11.24.1.10]:64646", "[fc00::1]:64646", "[2001:db8::1]:64646", "localhost:64646", "224.0.0.1:64646", "11.24.1.10:80"} {
		bad := good
		bad.Address = address
		verify(false, 0, bad)
	}
	forged := good
	forged.ID[3] ^= 1
	verify(false, 0, forged)
	forged = good
	forged.Record.Sig = append([]byte(nil), record.Sig...)
	forged.Record.Sig[0] ^= 1
	verify(false, 0, forged)
}

func TestXORLookupPublicDisclosure(t *testing.T) {
	const addr domain.PeerAddress = "11.24.1.10:64646"
	ip, err := domain.ParsePeerIP("11.24.1.10")
	if err != nil {
		t.Fatal(err)
	}
	pm := &peerEntry{AnnounceState: announceStateAnnounceable, TrustedAdvertiseIP: &ip, TrustedAdvertisePort: "64646", TrustedAdvertiseSource: trustedAdvertiseSourceOutbound}
	s := &Service{persistedMeta: map[domain.PeerAddress]*peerEntry{addr: pm}}
	info := connInfo{address: addr, remoteAddr: string(addr)}
	if s.d2AnnounceableLocked(info) {
		t.Fatal("shared an inactive slot")
	}
	slot := cmSlotRecord{State: domain.SlotStateActive, Address: addr}
	s.cmSlotsSnap.Store(&cmSlotsSnapshot{byAddress: map[domain.PeerAddress]cmSlotRecord{addr: slot}})
	if !s.d2AnnounceableLocked(info) {
		t.Fatal("missing confirmed outbound contact")
	}
	pm.AnnounceState = announceStateDirectOnly
	if s.d2AnnounceableLocked(info) {
		t.Fatal("shared direct-only address")
	}
	pm.AnnounceState = announceStateAnnounceable
	alias := domain.PeerAddress("11.24.1.10:64647")
	slot.ConnectedAddress = &alias
	s.cmSlotsSnap.Store(&cmSlotsSnapshot{byAddress: map[domain.PeerAddress]cmSlotRecord{addr: slot}})
	if s.d2AnnounceableLocked(info) {
		t.Fatal("shared a fallback address")
	}
}

func TestXORLookupPublicDialOutcome(t *testing.T) {
	const addr domain.PeerAddress = "11.24.1.10:64646"
	owner := domain.PeerIdentity{0x80}
	r := &d2Repair{bucket: 0, expected: map[domain.PeerAddress]domain.PeerIdentity{addr: owner}, dialOutcomes: map[domain.PeerAddress]d2DialState{addr: d2DialPending}, dialDeadline: time.Now().Add(time.Minute)}
	d := d2Discovery{pending: []*d2Repair{r}}
	if i, _ := d.nextRangeLocked(); i != -1 {
		t.Fatal("retry raced a pending connection")
	}
	r.dialDeadline = time.Now().Add(-time.Second)
	if i, _ := d.nextRangeLocked(); i != 0 {
		t.Fatal("filtered candidate blocked the range indefinitely")
	}
	d.dialIdentity(addr, 0, domain.PeerIdentity{0x81})
	if !r.hasDial(d2DialMiss) {
		t.Fatal("unexpected identity confirmed a contact")
	}
	d.dialIdentity(addr, 0, owner)
	if !r.hasDial(d2DialInRange) {
		t.Fatal("verified contact did not fill the range")
	}
}
