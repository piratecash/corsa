package node

import (
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/piratecash/corsa/internal/core/config"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/protocol"
)

// ---------------------------------------------------------------------------
// PeerProvider — single source of dial candidates
// ---------------------------------------------------------------------------
//
// PeerProvider aggregates all known peers from every discovery source
// (bootstrap, persisted, peer exchange, announce, manual), deduplicates
// them by IP, applies filtering (banned, connected, queued, cooldown,
// network reachability), and returns a sorted candidate list for
// ConnectionManager.
//
// Scoring and health tracking remain in Service — PeerProvider reads
// them through callback functions (healthFn, bannedIPsFn, etc.) only
// when Candidates() is called.

// knownPeer is the internal record stored by PeerProvider.
type knownPeer struct {
	Address    domain.PeerAddress
	Source     domain.PeerSource
	IP         string
	Port       string
	Network    domain.NetGroup
	AddedAt    time.Time
	FreshUntil *time.Time

	localD2Candidate bool
}

// PeerHealthView is the subset of peerHealth that PeerProvider needs
// for filtering and scoring. Returned by healthFn callback.
// Internal to node package — not exposed beyond Service ↔ PeerProvider
// boundary.
type PeerHealthView struct {
	Aging               peerEntry
	Score               int
	ConsecutiveFailures int
	LastDisconnectedAt  time.Time
	BannedUntil         time.Time
	Connected           bool
	// LastErrorCode is the protocol.ErrorCode that produced the
	// current BannedUntil window. Carried on the snapshot so
	// buildBannedIPsSet can discriminate reasons that scope to a
	// single address (ErrCodeSelfIdentity — a specific host:port
	// answered with our own identity) from reasons that scope to
	// the whole IP (incompatible protocol — every port on the host
	// ships the same client, so the ban must propagate). Without
	// this field the per-address BannedUntil was unconditionally
	// widened to the whole IP, which silenced unrelated peers
	// behind the same NAT for 24h on a single self-loopback hit.
	LastErrorCode string
}

// banRunning reports whether the health record carries a ban that has not
// expired at now.
func (v *PeerHealthView) banRunning(now time.Time) bool {
	return !v.BannedUntil.IsZero() && now.Before(v.BannedUntil)
}

// banWidensToIP reports whether the record's running ban covers every port
// of its host. Every reason does except the self-identity cooldown, which
// names one alias of this node — see buildBannedIPsSet for the rationale.
func (v *PeerHealthView) banWidensToIP(now time.Time) bool {
	return v.banRunning(now) && v.LastErrorCode != protocol.ErrCodeSelfIdentity
}

// ipBanRunning reports whether an IP-wide ban entry has not expired at now.
func ipBanRunning(entry domain.BannedIPEntry, now time.Time) bool {
	return now.Before(entry.BannedUntil)
}

// PeerProviderConfig holds all callback functions that PeerProvider uses
// to read external state. All fields are required.
//
// SNAPSHOT CONTRACT: Every callback that returns a map or pointer must
// return a fresh snapshot (new map / copied struct). PeerProvider iterates
// results without holding the caller's lock, so returning a live mutable
// map will cause concurrent map read/write panics when Service mutates it.
// Stage 3 wiring must copy maps before returning them.
type PeerProviderConfig struct {
	// HealthFn returns a snapshot of health view for a peer address.
	// Nil means no health record. The returned *PeerHealthView must not
	// be mutated by the caller after return.
	HealthFn func(domain.PeerAddress) *PeerHealthView

	// ConnectedFn returns one snapshot of the hosts this node holds a peer
	// connection with, split by direction: outbound sessions, and inbound
	// connections that completed authentication (v1 auth_session or v2
	// session_proof). A silent socket, a hello without auth and an
	// unfinished handshake are in neither set. The exact-host gate reads
	// both directions; the subnet-diversity filter reads only the outbound
	// one (see ConnectedHosts). Must be a new snapshot each call.
	ConnectedFn func() ConnectedHosts

	// QueuedFn returns a snapshot copy of IPs currently in ConnectionManager
	// queue. Must be a new map each call.
	QueuedFn func() map[string]struct{}

	// ForbiddenFn checks whether an IP must never be dialled
	// (loopback when not allowed, self-address, link-local, etc.).
	ForbiddenFn func(net.IP) bool

	// NetworksFn returns a snapshot copy of reachable NetGroups for this node.
	// Must be a new map each call.
	NetworksFn func() map[domain.NetGroup]struct{}

	// BannedIPsFn returns a snapshot copy of the current IP-wide ban set
	// from Service.bannedIPSet. Must be a new map each call.
	BannedIPsFn func() map[string]domain.BannedIPEntry

	// VersionLockedOutFn reports whether a peer has a persisted version
	// lockout (our protocol version was too old, peer rejected us). The
	// peer should not be dialled until the local version changes.
	VersionLockedOutFn func(domain.PeerAddress) bool

	// RemoteBannedFn reports whether the remote peer has told us (via a
	// connection_notice{code=peer-banned}) that it is refusing our
	// connections, and the ban has not yet expired. Honouring the remote
	// ban keeps the dialler from hammering a bouncer that already told us
	// it will reject us — the same cascade that produces no-op ebus
	// storms elsewhere. The recorded window is sourced from the remote
	// and trusted as-is, so a peer that asks for a long ban gets exactly
	// that. Returns false when the callback is nil or when the window
	// has elapsed; callers should not gate on the expiration timestamp
	// separately.
	RemoteBannedFn func(domain.PeerAddress) bool

	// SetupFailureBannedFn reports whether the address is currently inside
	// a local setup-failure cooldown. Unlike RemoteBannedFn (driven by an
	// explicit peer-banned notice from the remote) this gate is purely
	// local: we accumulated N consecutive cm_session_setup_failed events
	// against the peer and chose to stop dialling it for a short window.
	// Used to break the reconnect storm against bootstraps whose
	// handshake reply keeps failing during session setup (see
	// setup_failure.go). Returns false when the callback is nil or when
	// the cooldown has elapsed.
	SetupFailureBannedFn func(domain.PeerAddress) bool

	// DialHeldFn reports whether the address waits for its next dial:
	// its old-version delay runs (a correct answer there claimed a version
	// below this node's minimum), its v2 retry backoff
	// runs — an attempt there ended for a reason that says nothing against
	// the address — or its last v2 session was refused for this node's full
	// pin store, which has no room yet (session_address_marks.go). It holds
	// in every mode, a v1-only node included. It is pacing, not a penalty: unlike the cooldown
	// of 6f it reads no failure count and writes nothing into the address's
	// health, score or setup failures, because such a refusal is this
	// node's decision and a man in the middle can provoke it. Not part of
	// IsDialBanned: it is not a ban. Returns false when the callback is nil.
	DialHeldFn func(domain.PeerAddress) bool

	// ListenAddr is this node's own listen address (for self-filtering).
	ListenAddr domain.ListenAddress

	// DefaultPort is the default peer port (for fallback dial addresses).
	DefaultPort string

	// IsSelfAddress checks if an address is self (handles advertise, listen, external).
	IsSelfAddress func(domain.PeerAddress) bool

	// NowFn returns the current time. Injected for testability.
	NowFn func() time.Time

	// ConnectOnlyFn returns the single-peer egress pin: the normalised
	// target address and ok=true when connectOnly is active, ok=false when
	// dialing is unrestricted. When active, Candidates() drops every peer
	// whose address differs from the target, so the ConnectionManager can
	// only ever (re)dial that one peer. nil is treated as "never pinned"
	// (the production wiring always sets it; some unit tests leave it nil).
	ConnectOnlyFn func() (domain.PeerAddress, bool)

	// AllowPrivateCandidates disables the private/loopback IP filter in
	// Candidates(), letting RFC1918 / loopback peers become automatic dial
	// candidates. In production it is wired from cfg.AllowPrivatePeers — the
	// dev/LAN mode (see service.go) — and is off by default; unit tests that
	// use RFC1918 addresses as fake peers also set it. The subnet-diversity
	// filter exempts private addresses in this same mode (see
	// subnetGroupKey), so the two carve-outs stay aligned.
	AllowPrivateCandidates bool

	// AllowSameSubnetCandidates disables the subnet-diversity filter in
	// Candidates() (one automatic outbound connection per subnet group:
	// /24 for IPv4, /64 for IPv6). Production nodes never set this — it
	// exists solely for unit tests that use many fake peers inside one
	// public subnet.
	AllowSameSubnetCandidates bool
}

// PeerProvider manages the set of known peers and produces filtered
// candidate lists for ConnectionManager.
type PeerProvider struct {
	mu     sync.RWMutex
	known  map[domain.PeerAddress]*knownPeer
	config PeerProviderConfig
	// Recheck rotation is protected by mu, alongside known.
	recheckRound uint64
	recheckAfter domain.PeerAddress
}

const (
	// Freshly discovered peers get a short-lived ranking bump so the next
	// candidate selection can try them without bypassing normal filters.
	freshPeerTTL   = 2 * time.Minute
	freshPeerBonus = 5
)

// NewPeerProvider creates a PeerProvider with the given configuration.
func NewPeerProvider(cfg PeerProviderConfig) *PeerProvider {
	if cfg.NowFn == nil {
		cfg.NowFn = time.Now
	}
	if cfg.DefaultPort == "" {
		cfg.DefaultPort = config.DefaultPeerPort
	}
	return &PeerProvider{
		known:  make(map[domain.PeerAddress]*knownPeer),
		config: cfg,
	}
}

// Add registers a peer discovered at runtime (peer exchange, announce, manual).
// If the address already exists, Source is updated only if the new source
// has higher priority (bootstrap > others). AddedAt and Network are never
// overwritten by Add — use Restore for startup loading.
func (pp *PeerProvider) Add(address domain.PeerAddress, source domain.PeerSource) {
	address = domain.PeerAddress(strings.TrimSpace(string(address)))
	if address == "" {
		return
	}

	host, port, ok := splitHostPort(string(address))
	if !ok {
		return
	}

	network := classifyAddress(address)

	pp.mu.Lock()
	defer pp.mu.Unlock()

	if existing, exists := pp.known[address]; exists {
		// Merge rule: bootstrap source takes priority.
		if source == domain.PeerSourceBootstrap {
			existing.Source = source
		}
		return
	}

	pp.known[address] = &knownPeer{
		Address: address,
		Source:  source,
		IP:      host,
		Port:    port,
		Network: network,
		AddedAt: pp.config.NowFn(),
	}
}

// Promote updates the discovery source, preserving the first discovery time.
func (pp *PeerProvider) Promote(address domain.PeerAddress, source domain.PeerSource) {
	address = domain.PeerAddress(strings.TrimSpace(string(address)))
	if address == "" {
		return
	}

	host, port, ok := splitHostPort(string(address))
	if !ok {
		return
	}

	pp.mu.Lock()
	defer pp.mu.Unlock()

	if existing, exists := pp.known[address]; exists {
		existing.Source = source
		return
	}

	pp.known[address] = &knownPeer{
		Address: address,
		Source:  source,
		IP:      host,
		Port:    port,
		Network: classifyAddress(address),
		AddedAt: pp.config.NowFn(),
	}
}

// Only explicit local seeds and validated D2 hints may bypass the private
// candidate filter. This permission belongs to this in-memory entry only.
func (pp *PeerProvider) allowD2LoopbackCandidate(address domain.PeerAddress) {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	if kp := pp.known[address]; kp != nil && d2Loopback(string(address)) {
		kp.localD2Candidate = true
	}
}

// MarkFresh gives a known peer a temporary candidate-ranking boost.
// Callers use it only on first discovery; repeated sightings do not refresh it.
func (pp *PeerProvider) MarkFresh(address domain.PeerAddress, ttl time.Duration) {
	address = domain.PeerAddress(strings.TrimSpace(string(address)))
	if address == "" {
		return
	}

	pp.mu.Lock()
	defer pp.mu.Unlock()

	peer := pp.known[address]
	if peer == nil {
		return
	}

	freshUntil := pp.config.NowFn().Add(ttl)
	if peer.FreshUntil != nil && peer.FreshUntil.After(freshUntil) {
		return
	}
	peer.FreshUntil = &freshUntil
}

// Restore loads a peer from persisted state (peers.json) at startup.
// Preserves all static fields from the persisted entry.
func (pp *PeerProvider) Restore(entry domain.RestoreEntry) {
	address := domain.PeerAddress(strings.TrimSpace(string(entry.Address)))
	if address == "" {
		return
	}

	host, port, ok := splitHostPort(string(address))
	if !ok {
		return
	}

	network := entry.Network
	if network == "" {
		network = classifyAddress(address)
	}

	pp.mu.Lock()
	defer pp.mu.Unlock()

	pp.known[address] = &knownPeer{
		Address: address,
		Source:  entry.Source,
		IP:      host,
		Port:    port,
		Network: network,
		AddedAt: entry.AddedAt,
	}
}

// Remove deletes a peer from the known set.
func (pp *PeerProvider) Remove(address domain.PeerAddress) {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	delete(pp.known, address)
}

// Count returns the number of known peers.
func (pp *PeerProvider) Count() int {
	pp.mu.RLock()
	defer pp.mu.RUnlock()
	return len(pp.known)
}

// Candidates returns the filtered, deduplicated, sorted list of dial
// candidates. Implements the full 10-step algorithm from the spec.
func (pp *PeerProvider) Candidates() []domain.CandidatePeer {
	pp.mu.Lock()
	defer pp.mu.Unlock()

	cfg := pp.config
	now := cfg.NowFn()

	// Step 1: connected hosts, split by direction (outbound + authenticated
	// inbound).
	connected := cfg.ConnectedFn()

	// Step 2: queued IPs in CM.
	queuedIPs := cfg.QueuedFn()

	// Step 3: forbidden IPs — checked per-peer via ForbiddenFn.

	// Step 4: reachable network groups.
	reachableGroups := cfg.NetworksFn()

	// Step 5: build bannedIPs set from two sources.
	bannedIPs := pp.buildBannedIPsSet(now)

	// Steps 6-8: filter, score, and deduplicate.
	type scored struct {
		peer    *knownPeer
		score   int
		addedAt time.Time
		aging   peerEntry
	}

	// connectOnly pin: when active, only the pinned address survives — every
	// other known peer is dropped before the regular gates run, so the
	// ConnectionManager has exactly one (re)dial target. Evaluated once
	// outside the loop. ok=false leaves dialing unrestricted.
	pinAddr, pinned := domain.PeerAddress(""), false
	if cfg.ConnectOnlyFn != nil {
		pinAddr, pinned = cfg.ConnectOnlyFn()
	}

	// First pass: filter peers, collect scored entries.
	var filtered []scored
	for _, kp := range pp.known {
		// 6a.0: connectOnly egress pin — when pinned, only the target
		// survives. isPin also exempts the target from the private/loopback
		// auto-dial guard below so a LAN/private pin keeps being re-dialed.
		isPin := pinned && kp.Address == pinAddr
		if pinned && !isPin {
			continue
		}

		// 6a: skip self-address.
		if cfg.IsSelfAddress != nil && cfg.IsSelfAddress(kp.Address) {
			continue
		}

		// 6a.1: never auto-dial loopback / RFC1918 IPv4 peers in the
		// default (public) mode. Private addresses are reachable only as
		// a runtime-only dial intent driven by the operator: `addpeer`
		// enqueues a slot directly via
		// ConnectionManager.EmitSlot(ManualPeerRequested), which bypasses
		// this filter entirely. Persisted Source=Manual entries do NOT
		// get a free pass here — granting one would turn the operator's
		// one-shot "connect to my LAN node" into a permanent reconnect
		// loop on every boot. Without this guard, inbound connections
		// from localhost would also teach the node ephemeral 127.0.0.1:*
		// addresses (Source=Announce) and drive CM into a
		// connect→EOF→re-dial storm.
		//
		// The explicit AllowPrivateCandidates escape hatch (wired from
		// cfg.AllowPrivatePeers — the dev/LAN mode) disables this guard
		// so private peers DO become automatic candidates. That is the
		// same mode under which subnetGroupKey deliberately exempts
		// private addresses from the subnet-diversity filter (see
		// netgroup.go) — the two carve-outs are intentionally aligned.
		//
		// The connectOnly pin is a third carve-out: an explicit operator
		// dial intent (like add_peer's ManualPeerRequested bypass) that must
		// be re-dialed indefinitely, so a pinned LAN/private target is NOT
		// dropped here — otherwise the pin would dial once and never reconnect.
		if !isPin && !cfg.AllowPrivateCandidates && shouldSkipPersistedPrivatePeer(kp) {
			continue
		}

		// 6b: skip forbidden IPs. The connectOnly pin is exempt for the same
		// reason as the private carve-out above: in production ForbiddenFn
		// (svc.isForbiddenDialIP) rejects loopback/RFC1918, which would drop a
		// pinned LAN target and break its indefinite re-dial. This exemption is
		// only ever reached by a VALIDATED pin: a runtime pin that equals a real
		// peer has already cleared validateAddPeerTarget (which admits LAN via
		// isManualLocalDialIP and still rejects structurally-undialable
		// ranges), while a fail-closed startup pin uses a sentinel
		// that no real peer address can equal (connectOnlyBlockedSentinel), so
		// this branch never matches a forbidden peer restored from peers.json.
		ip := net.ParseIP(kp.IP)
		if !isPin && cfg.ForbiddenFn != nil && cfg.ForbiddenFn(ip) {
			continue
		}

		// 6c: skip banned IPs.
		if _, banned := bannedIPs[kp.IP]; banned {
			continue
		}

		// 6c.1: skip version-locked-out peers — they rejected our
		// protocol version and a retry would be futile until we upgrade.
		if cfg.VersionLockedOutFn != nil && cfg.VersionLockedOutFn(kp.Address) {
			continue
		}

		// 6c.2: skip peers that told us (via peer-banned notice) that
		// they are refusing our connections. Honouring a remote ban
		// removes a whole class of pointless retry storms where every
		// failed handshake would otherwise fan out into cm_session_setup_failed
		// cascades and churn the ebus. The window is sourced from the
		// remote and recorded verbatim — a peer that asks for a long
		// ban gets exactly that.
		//
		// 6c.3: skip peers locally muted by the setup-failure cooldown.
		// Sibling gate to 6c.2 but driven from our side: after N
		// consecutive cm_session_setup_failed events against the same
		// address we suppress dial attempts for setupFailureCooldown so
		// the storm against full-routing-table bootstraps subsides
		// even when the remote never sends a peer-banned notice.
		if pp.addressRefusesDials(kp.Address) {
			continue
		}

		// 6c.4: skip addresses waiting for their v2 retry backoff. A dial
		// would be refused before its socket, and picking the address
		// would only occupy a slot.
		if cfg.DialHeldFn != nil && cfg.DialHeldFn(kp.Address) {
			continue
		}

		// 6d: skip hosts this node already has a peer connection with,
		// in either direction.
		if connected.Holds(kp.IP) {
			continue
		}

		// 6e: skip already queued IPs.
		if _, queued := queuedIPs[kp.IP]; queued {
			continue
		}

		// 6f: check health — per-address ban and cooldown.
		peerScore := 0
		aging := peerEntry{Address: kp.Address, AddedAt: &kp.AddedAt}
		if cfg.HealthFn != nil {
			if h := cfg.HealthFn(kp.Address); h != nil {
				peerScore = h.Score
				aging = h.Aging
				aging.Address = kp.Address
				if aging.AddedAt == nil {
					aging.AddedAt = &kp.AddedAt
				}
				if addressStale(aging, now) && now.Before(addressRecheckAt(aging)) {
					continue
				}

				// Skip peers carrying an active address-level ban that did
				// NOT widen to the whole IP (self-identity carve-out — see
				// buildBannedIPsSet docstring). The IP-wide filter at step
				// 6c no longer covers those entries, so without this check
				// the offending address would re-appear as a candidate and
				// ConnectionManager would immediately re-dial the self-alias
				// that the 24h cooldown was written to suppress. For ban
				// reasons that still widen (incompatible_protocol, etc.)
				// this check is redundant with 6c but not incorrect — the
				// address would have been filtered by the IP-wide ban one
				// step earlier.
				if h.banRunning(now) {
					continue
				}

				// Skip peers in cooldown.
				// A single failure does NOT trigger cooldown — the peer gets
				// an immediate retry. This avoids stalling reconnection when
				// a peer was simply not started yet.
				if h.ConsecutiveFailures > 1 && !h.LastDisconnectedAt.IsZero() {
					cooldown := peerCooldownDuration(h.ConsecutiveFailures - 1)
					if now.Sub(h.LastDisconnectedAt) < cooldown {
						continue
					}
				}
			}
		}
		if kp.FreshUntil != nil && now.Before(*kp.FreshUntil) {
			peerScore += freshPeerBonus
		}

		// 6g: skip unreachable network groups.
		if _, reachable := reachableGroups[kp.Network]; !reachable {
			continue
		}

		filtered = append(filtered, scored{
			peer:    kp,
			score:   peerScore,
			addedAt: kp.AddedAt,
			aging:   aging,
		})
	}

	// Step 7: deduplicate by IP — keep entry with max score.
	// Tie-breaking mirrors the final sort: score desc → AddedAt asc → Address asc.
	// Without the Address tie-breaker, two ports on the same IP with equal
	// score and AddedAt would flap depending on map iteration order.
	bestByIP := make(map[string]scored, len(filtered))
	for _, s := range filtered {
		existing, ok := bestByIP[s.peer.IP]
		if !ok {
			bestByIP[s.peer.IP] = s
			continue
		}
		left, right := s.aging, existing.aging
		left.Score, right.Score = s.score, existing.score
		if addressRankBefore(left, right, now) {
			bestByIP[s.peer.IP] = s
		}

	}

	// Collect deduplicated entries.
	deduped := make([]scored, 0, len(bestByIP))
	for _, s := range bestByIP {
		deduped = append(deduped, s)
	}

	// Step 8: sort by score desc, tie-break by AddedAt asc,
	// then by Address asc for full determinism when score and AddedAt
	// are equal (e.g. bootstrap peers added in the same batch).
	sort.Slice(deduped, func(i, j int) bool {
		left, right := deduped[i].aging, deduped[j].aging
		left.Score, right.Score = deduped[i].score, deduped[j].score
		return addressRankBefore(left, right, now)
	})
	// Every fourth eligible selection reserves a recheck for an address that
	// worked before. A cursor advances independently of newly discovered peers.
	pp.recheckRound++
	if pp.recheckRound%4 == 0 && !pinned {
		selected := -1
		for i := range deduped {
			if deduped[i].aging.LastSessionAt == nil {
				continue
			}
			if selected < 0 || deduped[i].peer.Address < deduped[selected].peer.Address {
				selected = i
			}
		}
		next := -1
		for i := range deduped {
			address := deduped[i].peer.Address
			if deduped[i].aging.LastSessionAt == nil || address <= pp.recheckAfter {
				continue
			}
			if next < 0 || address < deduped[next].peer.Address {
				next = i
			}
		}
		if next >= 0 {
			selected = next
		}
		if selected >= 0 {
			pp.recheckAfter = deduped[selected].peer.Address
			deduped = []scored{deduped[selected]}
		}
	}

	// Step 9: subnet-diversity filter — at most one automatic outbound
	// connection per subnet group (/24 IPv4, /64 IPv6). The occupied set
	// is seeded from this node's own outbound choices only — outbound
	// sessions and connection-manager slots in any state — so a candidate
	// sharing a subnet with an existing or in-flight outbound connection is
	// skipped entirely. Inbound connections do not occupy a group: the
	// remote side chooses them (see ConnectedHosts). Within the candidate
	// list itself the sorted order decides the winner: the best-ranked
	// candidate claims the subnet, the rest are skipped. Manual add_peer
	// bypasses Candidates() via ManualPeerRequested and is deliberately
	// exempt.
	occupiedSubnets := pp.occupiedSubnetGroups(connected, queuedIPs)

	// Step 10: generate DialAddresses and build result.
	result := make([]domain.CandidatePeer, 0, len(deduped))
	for _, s := range deduped {
		subnetKey := ""
		if occupiedSubnets != nil {
			subnetKey = subnetGroupKey(s.peer.IP)
			if subnetKey != "" {
				if _, taken := occupiedSubnets[subnetKey]; taken {
					continue
				}
			}
		}

		dialAddrs := pp.buildDialAddresses(s.peer)
		if pinned {
			// Egress pin: dial EXACTLY the pinned address, never the
			// default-port fallback. Falling back to host:<DefaultPort>
			// could reach a different node/identity, breaking the
			// "connect only to this address" contract.
			dialAddrs = []domain.PeerAddress{s.peer.Address}
		}
		if len(dialAddrs) == 0 {
			continue
		}

		if subnetKey != "" {
			occupiedSubnets[subnetKey] = struct{}{}
		}
		result = append(result, domain.CandidatePeer{
			Address:       s.peer.Address,
			DialAddresses: dialAddrs,
			Source:        s.peer.Source,
			Score:         s.score,
		})
	}

	return result
}

// IsDialBanned reports whether Candidates would drop address for a ban, so
// a dial made outside the connection manager skips what the manager skips.
// It runs the candidate filter's ban checks, through the same predicates:
//
//   - 6c — an IP-wide ban of the address's host: a running entry of
//     Service.bannedIPSet for the host, or a running ban of any known port
//     on the host that widens to the IP (every reason but the self-identity
//     cooldown; buildBannedIPsSet documents the carve-out);
//   - 6c.2 — the address told us it refuses our connections (remote ban);
//   - 6c.3 — the address is in the local setup-failure cooldown;
//   - 6f — the address carries a running ban of its own, the address-scoped
//     self-identity cooldown included.
//
// 6c.1 (version lockout) is deliberately not among them: a lockout is not a
// ban of the peer but evidence that THIS build is too old for it, lifted by
// upgrading, and it stays a gate of the connection manager's session
// dialling. The address need not be a known peer. Only the address's own
// host is examined — the known ports on it, not the whole table.
//
// Takes pp.mu and, through HealthFn, BannedIPsFn, RemoteBannedFn and
// SetupFailureBannedFn, s.peerMu and s.ipStateMu: the caller holds none of
// them.
func (pp *PeerProvider) IsDialBanned(address domain.PeerAddress) bool {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	now := pp.config.NowFn()
	if host, _, ok := splitHostPort(string(address)); ok && pp.hostBannedLocked(host, now) {
		return true
	}
	if pp.addressRefusesDials(address) {
		return true
	}
	return pp.addressBanRunning(address, now)
}

// hostBannedLocked reports whether host is under an IP-wide ban: a running
// bannedIPSet entry, or a running ban of a known port on host that widens to
// the IP. It is buildBannedIPsSet answered for one host. Caller holds pp.mu
// (read).
func (pp *PeerProvider) hostBannedLocked(host string, now time.Time) bool {
	cfg := pp.config
	if cfg.BannedIPsFn != nil {
		if entry, ok := cfg.BannedIPsFn()[host]; ok && ipBanRunning(entry, now) {
			return true
		}
	}
	if cfg.HealthFn == nil {
		return false
	}
	for _, kp := range pp.known {
		if kp.IP != host {
			continue
		}
		if h := cfg.HealthFn(kp.Address); h != nil && h.banWidensToIP(now) {
			return true
		}
	}
	return false
}

// addressRefusesDials reports the two per-address refusals of the candidate
// filter that are not health bans: the peer told us it refuses our
// connections (step 6c.2, RemoteBannedFn), or the local setup-failure
// cooldown mutes it (step 6c.3, SetupFailureBannedFn).
func (pp *PeerProvider) addressRefusesDials(address domain.PeerAddress) bool {
	cfg := pp.config
	if cfg.RemoteBannedFn != nil && cfg.RemoteBannedFn(address) {
		return true
	}
	return cfg.SetupFailureBannedFn != nil && cfg.SetupFailureBannedFn(address)
}

// addressBanRunning reports whether address's own health record carries a
// running ban (step 6f).
func (pp *PeerProvider) addressBanRunning(address domain.PeerAddress, now time.Time) bool {
	if pp.config.HealthFn == nil {
		return false
	}
	h := pp.config.HealthFn(address)
	return h != nil && h.banRunning(now)
}

// occupiedSubnetGroups builds the initial set of subnet-diversity group
// keys occupied by this node's outbound choices: its outbound sessions and
// its queued CM slots (any state). Authenticated inbound connections in
// connected are deliberately ignored — the remote side picked them, and
// letting them occupy a group would let any remote veto this node's
// outbound dials to a whole group. Returns nil when the filter is disabled
// (AllowSameSubnetCandidates) — callers use the nil map as the "filter
// off" signal.
func (pp *PeerProvider) occupiedSubnetGroups(connected ConnectedHosts, queuedIPs map[string]struct{}) map[string]struct{} {
	if pp.config.AllowSameSubnetCandidates {
		return nil
	}
	occupied := make(map[string]struct{}, len(queuedIPs))
	connected.ForEachOutbound(func(host string) {
		if key := subnetGroupKey(host); key != "" {
			occupied[key] = struct{}{}
		}
	})
	for ip := range queuedIPs {
		if key := subnetGroupKey(ip); key != "" {
			occupied[key] = struct{}{}
		}
	}
	return occupied
}

// KnownPeers returns the full unfiltered list of all known peers with
// diagnostic ExcludeReasons explaining why each was excluded from
// Candidates() (if applicable). Empty ExcludeReasons means the peer
// is a valid candidate.
func (pp *PeerProvider) KnownPeers() []domain.KnownPeerInfo {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	cfg := pp.config
	now := cfg.NowFn()

	connected := cfg.ConnectedFn()
	queuedIPs := cfg.QueuedFn()
	reachableGroups := cfg.NetworksFn()
	bannedIPs := pp.buildBannedIPsSet(now)

	result := make([]domain.KnownPeerInfo, 0, len(pp.known))
	ranks := make(map[domain.PeerAddress]peerEntry, len(pp.known))
	rank := func(peer domain.KnownPeerInfo) peerEntry {
		entry := ranks[peer.Address]
		entry.Score = peer.Score
		return entry
	}

	for _, kp := range pp.known {
		var reasons []domain.ExcludeReason

		// Mirror the Candidates() gate exactly: private/loopback peers are
		// only forbidden in the default (public) mode. With
		// AllowPrivateCandidates (dev/LAN mode, wired from AllowPrivatePeers)
		// they are valid automatic candidates, so list_peers must not report
		// them as excluded. ForbiddenFn below also relaxes for private IPs in
		// that mode, so the two forbidden sources stay consistent with
		// Candidates() steps 6a.1 and 6b.
		if !cfg.AllowPrivateCandidates && shouldSkipPersistedPrivatePeer(kp) {
			reasons = append(reasons, domain.ExcludeReasonForbidden)
		}

		// Forbidden check.
		ip := net.ParseIP(kp.IP)
		if cfg.ForbiddenFn != nil && cfg.ForbiddenFn(ip) {
			if len(reasons) == 0 || reasons[len(reasons)-1] != domain.ExcludeReasonForbidden {
				reasons = append(reasons, domain.ExcludeReasonForbidden)
			}
		}

		// Self-address check — also falls under forbidden.
		if cfg.IsSelfAddress != nil && cfg.IsSelfAddress(kp.Address) {
			if len(reasons) == 0 || reasons[len(reasons)-1] != domain.ExcludeReasonForbidden {
				reasons = append(reasons, domain.ExcludeReasonForbidden)
			}
		}

		// Banned (IP-wide).
		if _, banned := bannedIPs[kp.IP]; banned {
			reasons = append(reasons, domain.ExcludeReasonBanned)
		}

		// Cache health snapshot once per peer to avoid inconsistency
		// from multiple HealthFn calls against mutable state.
		var health *PeerHealthView
		if cfg.HealthFn != nil {
			health = cfg.HealthFn(kp.Address)
		}

		aging := peerEntry{Address: kp.Address, AddedAt: &kp.AddedAt}
		if health != nil {
			aging = health.Aging
			aging.Address = kp.Address
			aging.AddedAt = &kp.AddedAt
		}
		ranks[kp.Address] = aging
		if addressStale(aging, now) && now.Before(addressRecheckAt(aging)) {
			reasons = append(reasons, domain.ExcludeReasonCooldown)
		}

		// Banned direct (per-address).
		if health != nil && !health.BannedUntil.IsZero() && now.Before(health.BannedUntil) {
			reasons = append(reasons, domain.ExcludeReasonBannedDirect)
		}

		// Cooldown.
		if health != nil && health.ConsecutiveFailures > 1 && !health.LastDisconnectedAt.IsZero() {
			cooldown := peerCooldownDuration(health.ConsecutiveFailures - 1)
			if now.Sub(health.LastDisconnectedAt) < cooldown {
				reasons = append(reasons, domain.ExcludeReasonCooldown)
			}
		}

		// Connected.
		if connected.Holds(kp.IP) {
			reasons = append(reasons, domain.ExcludeReasonConnected)
		}

		// Queued.
		if _, queued := queuedIPs[kp.IP]; queued {
			reasons = append(reasons, domain.ExcludeReasonQueued)
		}

		// Unreachable.
		if _, reachable := reachableGroups[kp.Network]; !reachable {
			reasons = append(reasons, domain.ExcludeReasonUnreachable)
		}

		peerScore := 0
		failures := 0
		var bannedUntil time.Time
		isConnected := false
		if health != nil {
			peerScore = health.Score
			failures = health.ConsecutiveFailures
			bannedUntil = health.BannedUntil
			isConnected = health.Connected
		}
		// Reflect IP-level connectivity: if any port on this IP is
		// connected, this address is effectively connected too.
		// Keeps Connected consistent with ExcludeReasons=[connected].
		if connected.Holds(kp.IP) {
			isConnected = true
		}

		// If this peer's IP is banned (IP-wide or propagated from another
		// port), reflect the effective ban expiry so operators see a
		// non-zero BannedUntil consistent with the ExcludeReasons=[banned].
		if entry, ipBanned := bannedIPs[kp.IP]; ipBanned {
			if entry.BannedUntil.After(bannedUntil) {
				bannedUntil = entry.BannedUntil
			}
		}

		result = append(result, domain.KnownPeerInfo{
			Address:        kp.Address,
			Source:         kp.Source,
			AddedAt:        kp.AddedAt,
			Network:        kp.Network,
			Score:          peerScore,
			Failures:       failures,
			BannedUntil:    bannedUntil,
			Connected:      isConnected,
			ExcludeReasons: reasons,
		})
	}

	// IP dedup pass: among peers with no other exclude reasons, only the
	// highest-scoring entry per IP actually appears in Candidates(). Mark
	// the rest with ExcludeReasonIPDedup so list_peers accurately explains
	// why they are not dial candidates despite passing all other filters.
	type ipWinner struct {
		score   int
		addedAt time.Time
		address domain.PeerAddress
		idx     int
	}
	bestByIP := make(map[string]ipWinner)
	for i := range result {
		r := &result[i]
		if len(r.ExcludeReasons) > 0 {
			continue // already excluded by other filters
		}
		kp := pp.known[r.Address]
		if kp == nil {
			continue
		}
		ip := kp.IP
		existing, ok := bestByIP[ip]
		if !ok {
			bestByIP[ip] = ipWinner{score: r.Score, addedAt: r.AddedAt, address: r.Address, idx: i}
			continue
		}
		// Same tie-breaking as Candidates() Step 7.
		replace := addressRankBefore(rank(*r), rank(result[existing.idx]), now)
		if replace {
			// Previous winner loses — mark it as deduped.
			result[existing.idx].ExcludeReasons = append(result[existing.idx].ExcludeReasons, domain.ExcludeReasonIPDedup)
			bestByIP[ip] = ipWinner{score: r.Score, addedAt: r.AddedAt, address: r.Address, idx: i}
		} else {
			// Current entry loses.
			r.ExcludeReasons = append(r.ExcludeReasons, domain.ExcludeReasonIPDedup)
		}
	}

	// Subnet-diversity pass: mirrors Candidates() step 9. Among entries
	// that survived all other filters, walk them in the same order
	// Candidates() selects (score desc, AddedAt asc, Address asc) and
	// mark every entry whose subnet group is already occupied — by an
	// outbound session, a queued CM slot or a better-ranked surviving
	// entry — with ExcludeReasonSameSubnet. An authenticated inbound
	// connection does not occupy a group here either.
	if occupiedSubnets := pp.occupiedSubnetGroups(connected, queuedIPs); occupiedSubnets != nil {
		eligible := make([]int, 0, len(result))
		for i := range result {
			if len(result[i].ExcludeReasons) == 0 {
				eligible = append(eligible, i)
			}
		}
		sort.Slice(eligible, func(a, b int) bool {
			ri, rj := result[eligible[a]], result[eligible[b]]
			return addressRankBefore(rank(ri), rank(rj), now)
		})
		for _, i := range eligible {
			kp := pp.known[result[i].Address]
			if kp == nil {
				continue
			}
			key := subnetGroupKey(kp.IP)
			if key == "" {
				continue
			}
			if _, taken := occupiedSubnets[key]; taken {
				result[i].ExcludeReasons = append(result[i].ExcludeReasons, domain.ExcludeReasonSameSubnet)
				continue
			}
			occupiedSubnets[key] = struct{}{}
		}
	}

	// Sort for deterministic output: score desc, AddedAt asc, Address asc.
	// Third tie-breaker by Address ensures stable ordering when score and
	// timestamp are equal (same treatment as Candidates sort).
	sort.Slice(result, func(i, j int) bool {
		return addressRankBefore(rank(result[i]), rank(result[j]), now)
	})

	return result
}

// BannedIPs returns the list of banned IPs with origin and affected peers.
func (pp *PeerProvider) BannedIPs() []domain.BannedIPInfo {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	cfg := pp.config
	now := cfg.NowFn()

	// Collect all ban sources.
	bannedIPs := pp.buildBannedIPsSet(now)

	// For each banned IP, merge persisted AffectedPeers (survives
	// top-500 trim) with live pp.known scan (catches newly discovered
	// peers on the same IP). Dedup by address.
	result := make([]domain.BannedIPInfo, 0, len(bannedIPs))
	for ip, entry := range bannedIPs {
		seen := make(map[domain.PeerAddress]struct{})
		var affected []domain.PeerAddress

		// Persisted affected peers from ban creation time.
		for _, a := range entry.AffectedPeers {
			if _, dup := seen[a]; !dup {
				seen[a] = struct{}{}
				affected = append(affected, a)
			}
		}
		// Live scan — catch peers added after the ban.
		for _, kp := range pp.known {
			if kp.IP == ip {
				if _, dup := seen[kp.Address]; !dup {
					seen[kp.Address] = struct{}{}
					affected = append(affected, kp.Address)
				}
			}
		}
		// Sort affected for deterministic output.
		sort.Slice(affected, func(i, j int) bool {
			return affected[i] < affected[j]
		})

		result = append(result, domain.BannedIPInfo{
			IP:            ip,
			BannedUntil:   entry.BannedUntil,
			BanOrigin:     entry.BanOrigin,
			BanReason:     entry.BanReason,
			AffectedPeers: affected,
		})
	}

	// Sort by IP for deterministic output.
	sort.Slice(result, func(i, j int) bool {
		return result[i].IP < result[j].IP
	})

	return result
}

// Addresses returns all known peer addresses (for persistence building).
func (pp *PeerProvider) Addresses() []domain.PeerAddress {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	addrs := make([]domain.PeerAddress, 0, len(pp.known))
	for addr := range pp.known {
		addrs = append(addrs, addr)
	}
	return addrs
}

// KnownPeerStatic returns the static fields of a known peer for persistence.
// Returns nil if the address is not known.
func (pp *PeerProvider) KnownPeerStatic(address domain.PeerAddress) *knownPeer {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	kp, ok := pp.known[address]
	if !ok {
		return nil
	}
	// Return a copy to avoid mutation.
	cp := *kp
	return &cp
}

// StaticSnapshotAll returns a copy of every known peer's static fields,
// keyed by address.  The returned map is owned by the caller and never
// reflects later mutations to pp.known — safe to read without holding any
// Service-side lock.
//
// Exists so Service can consume provider metadata WITHOUT creating an
// s.peerMu → pp.mu lock edge from inside an s.peerMu write section.  The
// reverse edge (pp.mu → s.peerMu via Candidates() → RemoteBannedFn /
// HealthFn / ConnectedFn / NetworksFn / VersionLockedOutFn) already
// exists, so the forward edge would close a cycle and — under Go's
// writer-preferring RWMutex — deadlock in a three-goroutine interleaving
// (refresher holds pp.mu.RLock and waits on s.peerMu; a concurrent
// Promote/Add queues pp.mu.Lock; flushPeerState holds s.peerMu.Lock and
// tries to take pp.mu.RLock as a new reader, which the queued writer
// blocks).  Take this snapshot OUTSIDE any s.peerMu hold and feed it in.
func (pp *PeerProvider) StaticSnapshotAll() map[domain.PeerAddress]knownPeer {
	pp.mu.RLock()
	defer pp.mu.RUnlock()

	snap := make(map[domain.PeerAddress]knownPeer, len(pp.known))
	for addr, kp := range pp.known {
		if kp == nil {
			continue
		}
		snap[addr] = *kp
	}
	return snap
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// buildBannedIPsSet constructs the set of banned IPs from two sources:
// (a) Service.bannedIPSet (IP-wide bans) via bannedIPsFn,
// (b) per-address BannedUntil from healthFn (direct ban → whole IP banned).
// Must be called with pp.mu held (read lock).
//
// Self-identity carve-out (source (b)): a BannedUntil stamped with
// LastErrorCode == protocol.ErrCodeSelfIdentity is explicitly
// address-scoped — the ban records that ONE host:port reflected our
// own identity, typically via NAT reflection / peer-exchange echo /
// fallback-port alias. Widening that to the whole IP would suppress
// unrelated peers behind the same NAT or cloud host for 24h on a
// single self-loopback hit, which contradicts the "terminal failure
// against the address" contract documented in peer_state.go
// (peerBanSelfIdentity) and peer_management.go
// (applySelfIdentityCooldown). Entries carrying that code are
// skipped from the IP-wide propagation; the offending address is
// still held off the dial queue by the per-address BannedUntil
// filter in PeerProvider.Candidates() (step 6f — see the comment
// there), so only the sibling ports on the same IP are freed. Other
// per-address reasons (incompatible_protocol, remote ban hint
// applied as local state, etc.) continue to widen because the
// underlying cause is host-level (every port on that host runs the
// same client / the same peer refuses us at every port) and the
// widened ban is the intended behaviour.
func (pp *PeerProvider) buildBannedIPsSet(now time.Time) map[string]domain.BannedIPEntry {
	cfg := pp.config
	banned := make(map[string]domain.BannedIPEntry)

	// Source (a): IP-wide bans from Service.bannedIPSet.
	if cfg.BannedIPsFn != nil {
		for ip, entry := range cfg.BannedIPsFn() {
			if ipBanRunning(entry, now) {
				banned[ip] = entry
			}
		}
	}

	// Source (b): per-address BannedUntil → propagate to whole IP.
	// Multiple ports on the same IP may have different BannedUntil times.
	// We aggregate by taking the maximum BannedUntil so the IP stays
	// banned until ALL ports' bans expire. BanOrigin tracks the port
	// that produced the latest ban.
	if cfg.HealthFn != nil {
		for _, kp := range pp.known {
			h := cfg.HealthFn(kp.Address)
			if h == nil {
				continue
			}
			// banWidensToIP skips an address-scoped ban reason
			// (self-identity); see the function docstring.
			if !h.banWidensToIP(now) {
				continue
			}
			existing, exists := banned[kp.IP]
			if exists && !h.BannedUntil.After(existing.BannedUntil) {
				// Already banned with equal or later expiry — keep existing.
				continue
			}
			banned[kp.IP] = domain.BannedIPEntry{
				IP:          kp.IP,
				BannedUntil: h.BannedUntil,
				BanOrigin:   kp.Address,
				BanReason:   "incompatible_protocol",
			}
		}
	}

	return banned
}

// buildDialAddresses generates the ordered list of addresses to try for
// a given peer: [0] primary, [1] fallback (default port) if applicable.
// Delegates to BuildDialAddresses for the actual logic.
func (pp *PeerProvider) buildDialAddresses(kp *knownPeer) []domain.PeerAddress {
	return pp.BuildDialAddresses(kp.Address)
}

// shouldSkipPersistedPrivatePeer returns true for loopback / private LAN
// addresses (IPv4 RFC1918 AND IPv6 ULA fd00::/8, plus loopback of either
// family) regardless of Source. Private addresses are never valid CM
// auto-dial candidates: the operator's `addpeer` command is a runtime-only
// dial intent (the immediate connect flows through
// ConnectionManager.EmitSlot(ManualPeerRequested), which bypasses
// Candidates() entirely — see connection_manager.go handleManualPeer), so a
// persisted Source=Manual entry on a private IP must not silently resurrect
// after restart. Granting Manual a permanent override would turn a one-shot
// "connect to my LAN node" into a permanent reconnect loop on every boot,
// and would also let inbound learning from a localhost peer (which records
// Source=Announce, not Manual) accumulate stale candidates that the guard
// is supposed to suppress. Public addresses are unaffected.
//
// The predicate matches isManualLocalDialIP — the exact set addPeerFrame
// admits as a manual LAN peer — so the "addable by hand, never re-selected
// from peers.dat" contract holds identically for IPv4 and IPv6 and does not
// depend solely on ForbiddenFn being wired (defence in depth).
func shouldSkipPersistedPrivatePeer(kp *knownPeer) bool {
	if kp == nil {
		return false
	}
	return !kp.localD2Candidate && isManualLocalDialIP(net.ParseIP(kp.IP))
}

// BuildDialAddresses generates the ordered dial address list for an
// arbitrary address: [0] primary, [1] fallback (default port) when the
// primary uses a non-default port on a non-loopback, non-forbidden IP.
//
// This is the public counterpart of buildDialAddresses — intended for
// callers that have a raw domain.PeerAddress but no *knownPeer (e.g.
// addPeerFrame → ManualPeerRequested).
func (pp *PeerProvider) BuildDialAddresses(address domain.PeerAddress) []domain.PeerAddress {
	// Egress pin: the pinned target is dialled EXACTLY as specified — no
	// default-port fallback, which could otherwise reach a different
	// node/identity and break the "connect only to this address" contract.
	// This covers the operator add-peer manual-dial path (ManualPeerRequested
	// uses BuildDialAddresses); the Candidates() re-dial path is pinned in
	// Candidates' DialAddresses generation.
	if pp.config.ConnectOnlyFn != nil {
		if pin, ok := pp.config.ConnectOnlyFn(); ok && address == pin {
			return []domain.PeerAddress{address}
		}
	}

	host, port, err := net.SplitHostPort(string(address))
	if err != nil {
		return []domain.PeerAddress{address}
	}
	addresses := []domain.PeerAddress{address}

	if port != pp.config.DefaultPort {
		ip := net.ParseIP(host)
		if ip != nil && !ip.IsLoopback() {
			if pp.config.ForbiddenFn == nil || !pp.config.ForbiddenFn(ip) {
				fallback := domain.PeerAddress(net.JoinHostPort(host, pp.config.DefaultPort))
				addresses = append(addresses, fallback)
			}
		}
	}

	return addresses
}

// Score returns the current peer score for the given address.
// Returns 0 if the address is unknown or has no health record.
// Thread-safe: acquires read lock internally.
func (pp *PeerProvider) Score(address domain.PeerAddress) int {
	if pp.config.HealthFn == nil {
		return 0
	}
	h := pp.config.HealthFn(address)
	if h == nil {
		return 0
	}
	return h.Score
}
