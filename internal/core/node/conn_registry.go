package node

import (
	"net"
	"net/netip"
	"slices"
	"time"

	"github.com/piratecash/corsa/internal/core/connauth"
	"github.com/piratecash/corsa/internal/core/connbudget"
	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/findnodebridge"
	"github.com/piratecash/corsa/internal/core/netcore"
	"github.com/piratecash/corsa/internal/core/routing"
	"github.com/piratecash/corsa/internal/core/sessionv2"
)

// connInfo is a read-only snapshot of registry state for a single connection,
// captured under s.peerMu (registry state is peer-domain) and handed to
// walker callbacks. It is the abstraction boundary that keeps callers off
// the *netcore.NetCore handle and off the connEntry shape: walkers no
// longer leak the live core pointer, so callbacks cannot inadvertently
// mutate identity/address/auth or race with the handshake-time writes
// that coreForIDLocked still permits.
//
// All fields are value-typed; the capabilities slice is a READ-ONLY alias of
// the live *netcore.NetCore's capability set (via CapabilitiesRef, no per-entry
// copy — it was a top alloc_space source). It is safe to alias because
// domain.Capability is an immutable string and pc.caps is replace-only, and
// every connInfo.capabilities consumer treats it read-only (capsContain /
// range); the one consumer needing its own buffer (dm_router) makes a defensive
// copy. Callers MUST NOT mutate it. Walkers must populate every field — partial
// snapshots are a contract violation.
//
// remoteIP and peerDir are resolved at snapshot time so consumers that need
// typed network metadata (capture resolver, traffic bridge) never dereference
// net.Conn or entry.core themselves. Keeping the resolution inside the
// registry is the only way to enforce the §2.9 net-import whitelist: the
// raw socket lives here, and only here.
type connInfo struct {
	id              domain.ConnID
	remoteAddr      string
	remoteIP        netip.Addr
	address         domain.PeerAddress
	identity        domain.PeerIdentity
	capabilities    []domain.Capability
	dir             netcore.Direction
	peerDir         domain.PeerDirection
	lastActivity    time.Time
	protocolVersion domain.ProtocolVersion
	tracked         bool
}

// HasCapability reports whether the snapshot lists cap. The lookup is linear
// because peer capability sets are tiny (typically <=4 entries) and the
// snapshot is short-lived; introducing a map here would cost more than it
// saves.
func (c connInfo) HasCapability(cap domain.Capability) bool {
	for _, have := range c.capabilities {
		if have == cap {
			return true
		}
	}
	return false
}

// snapshotEntryLocked builds a connInfo from a registry entry. The capability
// slice is a READ-ONLY alias of NetCore-owned storage (via CapabilitiesRef, no
// per-entry copy — see the connInfo type doc and CapabilitiesRef); consumers
// must not mutate it, and any consumer that needs to retain a mutable copy
// makes its own (e.g. connCapabilitiesForID, routing_announce's AnnounceTarget
// build). Returns the zero value and false if the entry or its core is
// missing — the caller
// must treat that as "skip this connection". The caller must hold s.peerMu.
func snapshotEntryLocked(id domain.ConnID, entry *connEntry) (connInfo, bool) {
	if entry == nil || entry.core == nil {
		return connInfo{}, false
	}
	core := entry.core
	// Use CapabilitiesRef (no copy) rather than Capabilities (per-call
	// cloneCaps): snapshotEntryLocked is the dominant cloneCaps caller
	// (forEachInboundConnLocked / sendGossipFrameToPeer hot path), and that
	// per-entry copy was a top alloc_space source. The ref is safe here because
	// every consumer of connInfo.capabilities is read-only (capsContain / range
	// — see capabilities.go), and pc.caps is an immutable, replace-only slice
	// (see CapabilitiesRef's doc). The one consumer that needs its own buffer
	// (dm_router) makes a defensive copy. Normalise an empty (possibly non-nil)
	// slice back to nil to preserve the previous nil-for-empty
	// connInfo.capabilities semantics (this only reassigns the local).
	caps := core.CapabilitiesRef()
	if len(caps) == 0 {
		caps = nil
	}
	return connInfo{
		id:              id,
		remoteAddr:      core.RemoteAddr(),
		remoteIP:        coreRemoteIP(core),
		address:         core.Address(),
		identity:        core.Identity(),
		capabilities:    caps,
		dir:             core.Dir(),
		peerDir:         coreToPeerDirection(core.Dir()),
		lastActivity:    core.LastActivity(),
		protocolVersion: core.ProtocolVersion(),
		tracked:         entry.tracked,
	}, true
}

// resolveRemoteIPFromAddr normalises a net.Addr (TCP or otherwise) into a
// netip.Addr. netcore-plan §4.4 mandates netip.Addr for the runtime model,
// not string. IPv4-mapped addresses are unmapped so equality comparisons
// against caller-supplied netip.Addr values behave as expected.
//
// The helper accepts net.Addr rather than net.Conn deliberately: net.Addr
// carries the same information we need without adding another entry to the
// §2.9 net.Conn-accepting carve-out. Callers that start from a net.Conn
// pass conn.RemoteAddr() inline; the single nil-guard inside the helper
// handles the case where a freshly-accepted connection has not published
// its remote yet.
func resolveRemoteIPFromAddr(addr net.Addr) netip.Addr {
	if addr == nil {
		return netip.Addr{}
	}
	if tcpAddr, ok := addr.(*net.TCPAddr); ok && tcpAddr.IP != nil {
		if mapped, ok := netip.AddrFromSlice(tcpAddr.IP); ok {
			return mapped.Unmap()
		}
	}
	addrPort, err := netip.ParseAddrPort(addr.String())
	if err == nil {
		return addrPort.Addr().Unmap()
	}
	return netip.Addr{}
}

// coreRemoteIP returns the remote peer IP for a connection core, or the
// zero netip.Addr when the core (or its underlying raw socket) is missing.
// This is the ConnID-path companion to resolveRemoteIPFromAddr: snapshot
// builders hold a *netcore.NetCore from entry.core, so centralising the
// nil-guarded .Conn().RemoteAddr() chain here keeps the §2.9 boundary
// invariant that only conn_registry.go dereferences the raw net.Conn.
func coreRemoteIP(core *netcore.NetCore) netip.Addr {
	if core == nil {
		return netip.Addr{}
	}
	conn := core.Conn()
	if conn == nil {
		return netip.Addr{}
	}
	return resolveRemoteIPFromAddr(conn.RemoteAddr())
}

// coreToPeerDirection maps netcore.Direction to domain.PeerDirection.
// Centralised in conn_registry.go so external consumers never need to
// import netcore just to translate a direction value read through the
// snapshot boundary.
func coreToPeerDirection(d netcore.Direction) domain.PeerDirection {
	if d == netcore.Outbound {
		return domain.PeerDirectionOutbound
	}
	return domain.PeerDirectionInbound
}

// conn_registry.go contains the narrow helper layer that encapsulates all
// direct access to s.conns and its secondary index s.connIDByNetConn.
// Both maps are peer-domain state (see service.go struct comments);
// every helper carries the -Locked suffix and assumes the caller holds
// s.peerMu (either Lock or RLock, matching the existing convention for
// peerTypeForAddressLocked, ensurePeerHealthLocked, computePeerStateAtLocked).
// Helpers do not acquire locks themselves.
//
// PR 9.7 rekeyed s.conns from map[net.Conn]*connEntry to
// map[netcore.ConnID]*connEntry. Pure-lookup helpers
// (coreForIDLocked / meteredForIDLocked / isInboundTrackedByIDLocked) take
// ConnID directly — this moves the inner shape of the registry off net.Conn
// and keeps ConnID as the single identity currency inside the gate.
// Callers that start from a net.Conn go through connIDForLocked once to
// cross the boundary, then operate on ConnID.
//
// PR 9.10b-2 moved iteration helpers (forEachInboundConnLocked,
// forEachTrackedInboundConnLocked) onto *netcore.NetCore as the single
// identity currency, and made the tracked-flag mutation helper ConnID-first
// (setTrackedByIDLocked). PR 10.16 completed the closure: those walkers and
// forEachConnLocked now hand callers a value-typed connInfo snapshot, so
// the live *netcore.NetCore pointer no longer escapes the registry. Reads
// of identity / address / capabilities / tracked / direction / activity at
// callback sites go through the snapshot fields; mutating writes
// (SetIdentity, SetAddress, SetAuth) keep their handshake-time path through
// coreForIDLocked, which remains the single carve-out for the live handle.
// Two ConnID-first lookup helpers — trackedInboundAddressByIDLocked and
// connIdentityByIDLocked — replace the last entry.core.Address() /
// entry.core.Identity() reads in service.go.
// Lifecycle helpers (registerInboundConnLocked, attachOutboundCoreLocked,
// unregisterConnLocked) are the intentional carve-out: they are the
// entry/exit boundary that creates and tears down the (net.Conn, ConnID)
// binding, so they must accept a raw net.Conn by definition — there is
// no ConnID to key them on before registerInboundConnLocked runs, and
// the secondary index s.connIDByNetConn cannot be trimmed on shutdown
// without the same net.Conn that was registered.
//
// This seam prevents unbounded churn if the internal shape of s.conns
// changes in the future: only the helpers here need to be updated, not
// dozens of call sites throughout the codebase.
//
// net.Conn-first functions in internal/core/node.
//
// The package distinguishes two disjoint sets of functions that accept a
// raw net.Conn: a permanent carve-out whose signatures are frozen by
// structural necessity, and a transitional set of bridges that are still
// net.Conn-first pending later migration. This block-comment is the
// normative source of truth for which functions belong to each set.
// Introducing a net.Conn-accepting function that is not covered here is a
// boundary violation and is rejected at review.
//
// Permanent carve-out (frozen).
//
// These functions accept net.Conn because the signature is dictated by
// structural role, not by an incomplete migration. The criterion is one
// of: entry boundary for a raw socket that has no ConnID yet, lifecycle
// binding that creates or tears down the (net.Conn, ConnID) pairing,
// pre-registration network-level policy that runs before a ConnID exists,
// or the signature of an external interface that pins net.Conn. The
// canonical list is:
//
//   - in this file (conn_registry.go): connIDForLocked, connIDFor,
//     registerInboundConnLocked, attachOutboundCoreLocked,
//     unregisterConnLocked.
//   - in service.go: handleConn (inbound entry boundary), public lifecycle
//     wrappers registerInboundConn / unregisterInboundConn,
//     pre-registration IP policy isBlacklistedConn, and the
//     connauth.AuthStore implementation ConnAuthState / SetConnAuthState
//     (structural carve-out from external interface).
//
// These are not "we'll migrate them later" placeholders — their net.Conn
// signature will not be removed.
//
// Transitional net.Conn-first surface (not part of the frozen carve-out).
//
// PR 10.6 completed the migration of the write-layer bridges and their
// helpers (enqueueFrame → enqueueFrameByID, enqueueFrameSync →
// enqueueFrameSyncByID, writeJSONFrame → writeJSONFrameByID,
// writeJSONFrameSync → writeJSONFrameSyncByID, emitProtocolTrace and
// logUnregisteredWrite now take a string addr, sendAckDeleteOnConn →
// sendAckDeleteByID, isConnTrafficTrustedLocked →
// isConnTrafficTrustedByIDLocked). After that PR only one non-carve-out
// net.Conn-first helper remains:
//
//   - socket-level infrastructure: enableTCPKeepAlive in peer_management.go
//     (operates on the raw socket by definition; may stay net.Conn-first
//     indefinitely, but is classified here rather than in the frozen
//     carve-out because it is not a lifecycle/entry/interface boundary).
//
// New net.Conn-first call sites outside the frozen carve-out require
// explicit justification at review.

// connIDForLocked resolves a net.Conn to its domain.ConnID via the
// secondary index. Returns zero value and false if the connection is not
// registered. This is the single point where net.Conn is translated into
// ConnID for read paths; all pure-lookup helpers below take ConnID directly.
// The caller must hold s.peerMu.
func (s *Service) connIDForLocked(conn net.Conn) (domain.ConnID, bool) {
	id, ok := s.connIDByNetConn[conn]
	if !ok {
		var zero domain.ConnID
		return zero, false
	}
	return id, true
}

// connIDFor resolves a net.Conn to its domain.ConnID without requiring the
// caller to hold s.peerMu. Returns zero value and false if the connection is
// not registered. This is the public adapter over connIDForLocked used by
// non-lock-holding call sites to cross the net.Conn → ConnID boundary
// exactly once; downstream lookups (netCoreForID, meteredForID,
// isInboundTrackedByID) take ConnID directly.
func (s *Service) connIDFor(conn net.Conn) (domain.ConnID, bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	return s.connIDForLocked(conn)
}

// coreForIDLocked returns the NetCore for a given ConnID, or nil if the
// connection is not registered. The caller must hold s.peerMu.
func (s *Service) coreForIDLocked(id domain.ConnID) *netcore.NetCore {
	entry := s.conns[id]
	if entry == nil {
		return nil
	}
	return entry.core
}

// dhtRelayAtLocked reports whether this connection advertised XOR relay support.
// The caller must hold s.peerMu.
func (s *Service) dhtRelayAtLocked(id domain.ConnID) bool {
	core := s.coreForIDLocked(id)
	return core != nil && core.Advertises(domain.CapabilityName(domain.CapOverlayXORRelayV1))
}

// meteredForIDLocked returns the MeteredConn wrapper for a given ConnID,
// or nil if the connection is not registered or not metered.
// The caller must hold s.peerMu.
func (s *Service) meteredForIDLocked(id domain.ConnID) *netcore.MeteredConn {
	entry := s.conns[id]
	if entry == nil {
		return nil
	}
	return entry.metered
}

// isInboundTrackedByIDLocked returns whether the connection is marked as
// tracked (i.e., has completed authentication and health management).
// The caller must hold s.peerMu.
func (s *Service) isInboundTrackedByIDLocked(id domain.ConnID) bool {
	entry := s.conns[id]
	if entry == nil {
		return false
	}
	return entry.tracked
}

// connEntryByIDLocked returns the entire connEntry keyed by ConnID, or nil
// if the connection is not registered. Used by ConnID-first call sites that
// need access to entry-level fields beyond what coreForIDLocked /
// isInboundTrackedByIDLocked expose (e.g. trackedInboundPeerAddress needs
// both the tracked flag and core.Address() in a single critical section).
// The caller must hold s.peerMu.
func (s *Service) connEntryByIDLocked(id domain.ConnID) *connEntry {
	return s.conns[id]
}

// localD2ResponderLinkLocked captures the writer and lifetime together. The
// caller holds peerMu from the registry snapshot through this proof check.
func (s *Service) localD2ResponderLinkLocked(info connInfo, required domain.Capability) localD2Link {
	entry := s.connEntryByIDLocked(info.id)
	if entry == nil || entry.common == nil || !s.signedOverlayResponderLocked(info, required) {
		return localD2Link{}
	}
	return localD2Link{life: entry.common, core: entry.core}
}

// A client can check a neighbor's signed role without binding its own
// FIND_NODE reader or advertising any overlay capability. Caller holds peerMu.
func (s *Service) signedOverlayResponderLocked(info connInfo, required domain.Capability) bool {
	entry := s.connEntryByIDLocked(info.id)
	if entry == nil || entry.core == nil {
		return false
	}
	select {
	case <-entry.core.WriterDone():
		return false
	default:
	}
	var proof sessionv2.ProvenIdentity
	var proven bool
	var signedCaps []string
	if info.dir == netcore.Outbound {
		peer := s.sessions[info.address]
		if peer == nil || peer.netCore != entry.core || peer.proven == nil {
			return false
		}
		proof, proven = peer.provenIdentity()
		signedCaps = peer.proven.Intro.Capabilities
	} else {
		auth := entry.core.Auth()
		if auth == nil {
			return false
		}
		proof, proven = auth.ProvenIdentity()
		signedCaps = auth.Hello.Capabilities
	}
	id, ok := proof.Identity()
	if !proven || !ok || id != info.identity || !slices.Contains(signedCaps, string(domain.CapOverlayResponderV1)) || !slices.Contains(signedCaps, string(required)) {
		return false
	}
	// A sampling opt-in never substitutes for the signed relay role.
	if (required == domain.CapOverlayDMV1 || required == domain.CapOverlayXORSampleV1 || required == domain.CapLocalD2SampleV1) && !slices.Contains(signedCaps, string(domain.CapOverlayXORRelayV1)) {
		return false
	}
	return true
}

// directDMV2ListenerLocked selects the listener-side authority. The caller
// holds peerMu.
func (s *Service) directDMV2ListenerLocked(id domain.ConnID, sender domain.PeerIdentity, capability domain.Capability) (*netcore.NetCore, *connauth.State) {
	entry := s.connEntryByIDLocked(id)
	if entry == nil || entry.core == nil || entry.core.Dir() != netcore.Inbound ||
		!entry.receive.ReceiveReady() || !capsContain(entry.core.CapabilitiesRef(), capability) {
		return nil, nil
	}
	auth := entry.core.Auth()
	proof, proven := auth.ProvenIdentity()
	peer, ok := proof.Identity()
	if !proven || !ok || peer != sender || auth.Hello.PubKey == "" {
		return nil, nil
	}
	return entry.core, auth
}

// connInfoByIDLocked returns a value-typed connInfo snapshot for id, or
// the zero value and false when the id is unknown or its core is missing.
// This is the narrow ConnID-first read path used by consumers that must
// not see *netcore.NetCore or net.Conn (e.g. the traffic capture bridge
// resolving remote IP / peer direction for a single connection).
// The caller must hold s.peerMu.
func (s *Service) connInfoByIDLocked(id domain.ConnID) (connInfo, bool) {
	return snapshotEntryLocked(id, s.conns[id])
}

// overlayIdentityByIDLocked returns the overlay address, identity, and
// direction recorded on the live connection at id, or zero values when the
// id is unknown (or the core has been torn down). Callers who need an
// atomic triple read of these three fields use this helper to avoid
// dereferencing entry.core themselves. The caller must hold s.peerMu.
func (s *Service) overlayIdentityByIDLocked(id domain.ConnID) (domain.PeerAddress, domain.PeerIdentity, domain.PeerDirection) {
	entry := s.conns[id]
	if entry == nil || entry.core == nil {
		return "", domain.PeerIdentity{}, ""
	}
	return entry.core.Address(), entry.core.Identity(), coreToPeerDirection(entry.core.Dir())
}

// overlayIdentityByID is the lock-free adapter over overlayIdentityByIDLocked.
// Public-enough for in-package callers that need the triple atomically without
// holding s.peerMu themselves; behaves identically to the locked variant otherwise.
func (s *Service) overlayIdentityByID(id domain.ConnID) (domain.PeerAddress, domain.PeerIdentity, domain.PeerDirection) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	return s.overlayIdentityByIDLocked(id)
}

// attachCaptureSinkByID attaches a netcore.CaptureSink to the NetCore at id
// and returns a snapshot of the fields the caller needs to build a
// capture.ConnInfo (RemoteIP, PeerDir). Returns (zero, zero, false) when id
// is unknown. The method takes s.peerMu.RLock internally — SetCaptureSink has
// its own sync on *netcore.NetCore, so the registry lock only protects the
// s.conns lookup, not the sink write. This is the single ConnID-first entry
// point for capture-sink lifecycle; the traffic bridge never reaches for
// entry.core.SetCaptureSink directly.
func (s *Service) attachCaptureSinkByID(id domain.ConnID, sink netcore.CaptureSink) (netip.Addr, domain.PeerDirection, bool) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	entry := s.conns[id]
	if entry == nil || entry.core == nil {
		return netip.Addr{}, "", false
	}
	entry.core.SetCaptureSink(sink)
	return coreRemoteIP(entry.core), coreToPeerDirection(entry.core.Dir()), true
}

// forEachConnLocked iterates over every registered connection regardless
// of direction, calling fn with a connInfo snapshot per entry. Iteration
// stops if fn returns false. The caller must hold s.peerMu. Walkers no longer
// expose *netcore.NetCore — callbacks receive a value-typed snapshot so
// they cannot mutate identity/address/auth concurrently with the
// handshake-time writes that coreForIDLocked still permits. Direction-
// specific walks over inbound connections continue to use
// forEachInboundConnLocked and forEachTrackedInboundConnLocked which are
// tuned for their call sites.
func (s *Service) forEachConnLocked(fn func(connInfo) bool) {
	for id, entry := range s.conns {
		info, ok := snapshotEntryLocked(id, entry)
		if !ok {
			continue
		}
		if !fn(info) {
			return
		}
	}
}

// forEachInboundConnLocked iterates over all registered inbound connections
// (Direction == Inbound), calling fn with a connInfo snapshot per entry.
// Iteration stops if fn returns false. The caller must hold s.peerMu.
func (s *Service) forEachInboundConnLocked(fn func(connInfo) bool) {
	for id, entry := range s.conns {
		info, ok := snapshotEntryLocked(id, entry)
		if !ok {
			continue
		}
		if info.dir != netcore.Inbound {
			continue
		}
		if !fn(info) {
			break
		}
	}
}

// forEachInboundConnIDLocked is a LIGHTWEIGHT variant of
// forEachInboundConnLocked for callers that only need to match or return
// connection IDs by overlay address (inboundConnIDsLocked,
// inboundConnIDForAddressLocked). It reads ONLY id / address / tracked and
// deliberately does NOT build a connInfo via snapshotEntryLocked — building the
// full connInfo per entry on the sendGossipFrameToPeer →
// inboundConnIDForAddressLocked hot path is wasted work when capabilities and
// the other snapshot fields are irrelevant to a connID-by-address lookup.
// (Historically snapshotEntryLocked's core.Capabilities() per-call cloneCaps
// copy was the dominant cost here; it now uses the no-copy CapabilitiesRef, but
// skipping the whole connInfo build is still the right call for an ID lookup.)
// fn is invoked once per inbound connection; iteration stops when fn returns
// false. The caller must hold s.peerMu.
func (s *Service) forEachInboundConnIDLocked(fn func(id domain.ConnID, address domain.PeerAddress, tracked bool) bool) {
	for id, entry := range s.conns {
		if entry == nil || entry.core == nil {
			continue
		}
		core := entry.core
		if core.Dir() != netcore.Inbound {
			continue
		}
		if !fn(id, core.Address(), entry.tracked) {
			return
		}
	}
}

// forEachTrackedInboundConnLocked iterates over all registered inbound
// connections that are marked as tracked (i.e., have completed
// authentication), calling fn with a connInfo snapshot per entry. Iteration
// stops if fn returns false. The caller must hold s.peerMu.
func (s *Service) forEachTrackedInboundConnLocked(fn func(connInfo) bool) {
	for id, entry := range s.conns {
		info, ok := snapshotEntryLocked(id, entry)
		if !ok {
			continue
		}
		if info.dir != netcore.Inbound {
			continue
		}
		if !info.tracked {
			continue
		}
		if !fn(info) {
			break
		}
	}
}

// trackedInboundAddressByIDLocked returns the overlay address declared by
// the inbound connection at id, but only when the connection has been
// promoted via trackInboundConnect. Returns the zero PeerAddress when the
// id is unknown, points at an outbound entry, or has not been promoted.
// Callers use this to gate health-mutating side-effects on tracked status
// without materialising *netcore.NetCore. The caller must hold s.peerMu.
func (s *Service) trackedInboundAddressByIDLocked(id domain.ConnID) domain.PeerAddress {
	entry := s.conns[id]
	if entry == nil || entry.core == nil || !entry.tracked {
		return ""
	}
	if entry.core.Dir() != netcore.Inbound {
		return ""
	}
	return entry.core.Address()
}

// connIdentityByIDLocked returns the peer identity recorded on the
// connection at id, or the zero PeerIdentity when the id is unknown.
// Callers use this on disconnect / reconciliation paths that previously
// reached for entry.core.Identity() directly. The caller must hold s.peerMu.
func (s *Service) connIdentityByIDLocked(id domain.ConnID) domain.PeerIdentity {
	entry := s.conns[id]
	if entry == nil || entry.core == nil {
		return domain.PeerIdentity{}
	}
	return entry.core.Identity()
}

// inboundConnCountLocked returns the number of registered inbound connections.
// The caller must hold s.peerMu. Implementation reads entry.core.Dir() directly
// because this is one of the conn_registry-internal sites that owns the
// entry.core access shape; external call sites must go through the walker
// snapshots above.
func (s *Service) inboundConnCountLocked() int {
	count := 0
	for _, entry := range s.conns {
		if entry != nil && entry.core != nil && entry.core.Dir() == netcore.Inbound {
			count++
		}
	}
	return count
}

// connCountLocked returns the total number of registered connections
// (inbound + outbound) regardless of tracked state. Callers use this as a
// capacity hint before iterating via forEachConnLocked; the abstraction
// keeps direct len(s.conns) reads out of external files. The caller must
// hold s.peerMu.
func (s *Service) connCountLocked() int {
	return len(s.conns)
}

// setTrackedByIDLocked marks the tracked flag on a connection entry keyed by
// ConnID. If the connection is not registered, the call is a no-op.
// ConnID is the single identity currency inside the registry after PR 9.7 —
// callers that start from a net.Conn must cross the boundary via
// connIDForLocked once, then operate on ConnID.
// The caller must hold s.peerMu.
func (s *Service) setTrackedByIDLocked(id domain.ConnID, tracked bool) {
	if entry := s.conns[id]; entry != nil {
		entry.tracked = tracked
	}
}

// beginRegistryPublication uses only the original immutable Service binding.
// Callers hold every application lock before W and complete their local lease
// before any further lock, callback, clock, close or I/O. Cleanup is mandatory
// even after lifecycle/clock/phase refusal. Ordinary constructors stay nil.
func (s *Service) beginRegistryPublication() *findnodebridge.Publication {
	if s.bridgeTerminal == nil {
		return nil
	}
	return s.bridgeTerminal.publisher.BeginPublication()
}

// registerInboundConnLocked registers an inbound NetCore in the connection registry.
// It writes to both the primary (ConnID-keyed) map and the secondary (net.Conn-keyed)
// index in lock-step — the only place in the codebase where a (conn, id, entry)
// triple is created for an inbound connection. The caller must hold s.peerMu
// write lock and must ensure the connection is not already registered.
func (s *Service) registerInboundConnLocked(conn net.Conn, core *netcore.NetCore, metered *netcore.MeteredConn, budget *connbudget.Reservation) {
	adTicket := s.beginK3AdvertisedPeerLocked()
	if adTicket != nil {
		defer s.guardK3AdvertisedPeerLocked(adTicket)
	}
	entry := &connEntry{core: core, budget: budget, receive: routing.NewAnnounceReceiveState(core.AcceptingFrames)}
	if metered != nil {
		entry.metered = metered
	}
	id := core.ConnID()
	if wire, ok := conn.(*peekedConn); ok {
		s.bindProofTransportLocked(entry, id, wire)
	}
	s.k10RegisterLocked(conn, entry)
	if s.writerQueueLifecycle != nil {
		_, byID := s.conns[id]
		_, byConn := s.connIDByNetConn[conn]
		s.recordWriterQueueBirthLocked(entry, byID || byConn)
	}
	var k3 k3RegisteredTicket
	if s.k3Registered != nil {
		k3 = s.k3BeginRegistryLocked(id)
	}
	if s.k3Advertised != nil {
		s.k3AdvertisedRegistryAddedLocked(id, k3AdvertisedDirection(core))
	}
	publication := s.beginRegistryPublication()
	s.conns[id] = entry
	s.connIDByNetConn[conn] = id
	if publication != nil {
		publication.Complete()
	}
	if s.k3Registered != nil {
		s.k3FinishRegistryLocked(k3)
	}
	s.finishK3AdvertisedPeerLocked(adTicket)
}

// attachOutboundCoreLocked registers an outbound NetCore in the connection registry.
// Mirrors registerInboundConnLocked on the outbound side and preserves the
// invariant that every entry in s.conns has a matching entry in s.connIDByNetConn.
// The caller must hold s.peerMu write lock and must ensure the connection is
// not already registered.
func (s *Service) attachOutboundCoreLocked(conn net.Conn, core *netcore.NetCore) {
	adTicket := s.beginK3AdvertisedPeerLocked()
	if adTicket != nil {
		defer s.guardK3AdvertisedPeerLocked(adTicket)
	}
	id := core.ConnID()
	entry := &connEntry{core: core, metered: netcore.MeteredOf(conn), receive: routing.NewAnnounceReceiveState(core.AcceptingFrames)}
	if wire, ok := conn.(*peekedConn); ok {
		s.bindProofTransportLocked(entry, id, wire)
	}
	s.k10RegisterLocked(conn, entry)
	if s.writerQueueLifecycle != nil {
		_, byID := s.conns[id]
		_, byConn := s.connIDByNetConn[conn]
		s.recordWriterQueueBirthLocked(entry, byID || byConn)
	}
	var k3 k3RegisteredTicket
	if s.k3Registered != nil {
		k3 = s.k3BeginRegistryLocked(id)
	}
	if s.k3Advertised != nil {
		s.k3AdvertisedRegistryAddedLocked(id, k3AdvertisedDirection(core))
	}
	publication := s.beginRegistryPublication()
	s.conns[id] = entry
	s.connIDByNetConn[conn] = id
	if publication != nil {
		publication.Complete()
	}
	if s.k3Registered != nil {
		s.k3FinishRegistryLocked(k3)
	}
	s.finishK3AdvertisedPeerLocked(adTicket)
}

// receiveForIDLocked returns only the receive owner of the registered ConnID.
// The caller holds peerMu. The pointer remains immutable until unregister closes it.
func (s *Service) receiveForIDLocked(id domain.ConnID) *routing.AnnounceReceiveState {
	entry := s.conns[id]
	if entry == nil {
		return nil
	}
	return entry.receive
}

// unregisterConnLocked removes a connection from the registry, clearing both
// the primary ConnID entry and the secondary net.Conn index in lock-step.
// If the connection is not present in the secondary index (e.g. a second
// teardown path racing with the first), the call is a no-op — both deletes
// are idempotent. The caller must hold s.peerMu.
func (s *Service) unregisterConnLocked(conn net.Conn) {
	adTicket := s.beginK3AdvertisedPeerLocked()
	if adTicket != nil {
		defer s.guardK3AdvertisedPeerLocked(adTicket)
	}
	id, ok := s.connIDByNetConn[conn]
	if !ok {
		s.finishK3AdvertisedPeerLocked(adTicket)
		return
	}
	// The connection stops existing here, so its unit of the shared ceiling
	// stops being owed here. Release is idempotent, so a path that
	// unregisters twice cannot inflate free capacity.
	if entry, exists := s.conns[id]; exists {
		entry.common.end()
		if entry.receive != nil {
			entry.receive.Close()
		}
		entry.budget.Release()
		entry.terminal.remove(entry)
		s.recordWriterQueueRetirementLocked(id, entry)
	} else {
		s.writerQueueLifecycle.fail("registry_coverage_mismatch")
	}
	var k3 k3RegisteredTicket
	if s.k3Registered != nil {
		k3 = s.k3BeginRegistryLocked(id)
	}
	s.k3AdvertisedRegistryRemovedLocked(id)
	publication := s.beginRegistryPublication()
	delete(s.conns, id)
	delete(s.connIDByNetConn, conn)
	if publication != nil {
		publication.Complete()
	}
	if s.k3Registered != nil {
		s.k3FinishRegistryLocked(k3)
	}
	s.finishK3AdvertisedPeerLocked(adTicket)
}

// bindProofTransportLocked is the original registry attach. Tuple checks live
// only here, in the existing net-owning boundary; no caller receives Conn/P.
func (s *Service) bindProofTransportLocked(entry *connEntry, id domain.ConnID, wire *peekedConn) {
	l := wire.common.Load()
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.evidence
	if e == nil || l.ended || l.token != s.proofToken || l.entry != nil || (l.id != 0 && l.id != id) {
		return
	}
	original, err := e.session.Conn()
	inner, innerOK := original.(interface{ NetConn() net.Conn })
	peer, perr := e.session.Peer()
	role, rerr := e.session.Role()
	if err != nil || perr != nil || rerr != nil || !innerOK || entry.core == nil || l.outbound != (entry.core.Dir() == netcore.Outbound) || role != l.role || peer.Identity != e.identity || e.protected != original || e.wire != wire || wire.Conn != original || wire.reader != original || e.raw == nil || e.raw.common.Load() != l || e.raw.Conn != entry.metered || (l.outbound != (role == sessionv2.RoleDialer)) {
		return
	}
	// Accept's TLS input is R itself. Dial owns exactly one firstByteConn
	// between TLS and R; its NetConn exposes that same originally supplied R.
	// The role comes from genuine P, never from an address/current registry.
	rawInput := inner.NetConn()
	switch role {
	case sessionv2.RoleListener:
		// No extra unwrap on the accepted path.
	case sessionv2.RoleDialer:
		first, ok := rawInput.(interface{ NetConn() net.Conn })
		if !ok {
			return
		}
		rawInput = first.NetConn()
	default:
		return
	}
	if rawInput != e.raw {
		return
	}
	publication := s.beginRegistryPublication()
	l.entry, l.id = entry, id
	entry.common = l
	if publication != nil {
		publication.Complete()
	}
	s.bindInboundLeafLocked(entry, id, wire)
}

// The general attach gate is already held. N-in repeats its independent policy
// binding and never derives eligibility from the general transport receipt.
func (s *Service) bindInboundLeafLocked(entry *connEntry, id domain.ConnID, wire *peekedConn) {
	l := wire.common.Load()
	w := l.nin
	if w == nil {
		return
	}
	peer, err := w.session.Peer()
	role, rerr := w.session.Role()
	if err != nil || rerr != nil || role != sessionv2.RoleListener || l.outbound || w.transport != l || w.phase != inboundProvisional || w.producer != s.inboundPins || s.inboundPins == nil || w.binding.owner != s.inboundPins.store || peer.Identity != w.binding.identity || l.entry != entry || l.id != id {
		l.nin = nil
	}
}

// inboundTerminalForWire binds id+owner in ONE peerMu read section before any
// capture callback. The concrete pointer is the original opaque wire token.
func (s *Service) inboundTerminalForWire(wire *peekedConn) (domain.ConnID, *proofTransportOwner) {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	id, ok := s.connIDForLocked(wire)
	if !ok {
		return 0, nil
	}
	entry := s.conns[id]
	if entry == nil || entry.core == nil || entry.core.Conn() != wire || entry.common != wire.common.Load() {
		return id, nil
	}
	return id, s.transportTerminalLocked(id)
}

// transportTerminalLocked requires peerMu. It captures only the selected entry's
// original leaf, never a later identity/ID lookup in a callback.
func (s *Service) transportTerminalLocked(id domain.ConnID) *proofTransportOwner {
	e := s.conns[id]
	if e == nil || e.common == nil {
		return nil
	}
	l := e.common
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entry != e || l.id != id || l.token != s.proofToken {
		return nil
	}
	return l.ownerLocked()
}

// publishAcceptedProofTransport validates the actual accepted auth publication.
// N-in clock failure does not suppress an independently valid FindNode binding.
func (s *Service) publishAcceptedProofTransport(owner *proofTransportOwner) {
	if owner == nil || owner.life == nil {
		return
	}
	s.peerMu.Lock()
	l := owner.life
	l.mu.Lock()
	e := s.conns[owner.id]
	valid := owner.matchesTransportLocked(s, owner.id) && !l.outbound && l.role == sessionv2.RoleListener && !s.inboundClosed && e != nil && e == l.entry && e.common == l && e.core != nil && s.runCtx.Err() == nil
	if valid {
		auth := e.core.Auth()
		valid = auth != nil
		if valid {
			proof, ok := auth.ProvenIdentity()
			identity, identityOK := proof.Identity()
			expected := domain.PeerIdentity{}
			if l.evidence != nil {
				expected = l.evidence.identity
			}
			if l.findNode != nil {
				expected = l.findNode.identity
			}
			if l.nin != nil {
				expected = l.nin.binding.identity
			}
			valid = ok && identityOK && !identity.IsZero() && (expected.IsZero() || identity == expected)
		}
	}
	if valid {
		s.publishFindNodeLocked(l)
		l.evidence = nil
	}
	l.mu.Unlock()
	s.peerMu.Unlock()
	if valid {
		s.publishInboundLifetime(owner)
	} else {
		owner.end()
	}
}

// publishInboundLifetime performs H1 under peerMu -> original leaf. The sole
// elapsed read follows ALL publication mutex waits and final auth validation.
func (s *Service) publishInboundLifetime(owner *proofTransportOwner) bool {
	if owner == nil || owner.life == nil || owner.life.nin == nil {
		return false
	}
	s.peerMu.Lock()
	leaf := owner.life.nin
	leaf.transport.mu.Lock()
	entry := s.conns[owner.id]
	valid := !s.inboundClosed && leaf.phase == inboundProvisional && !leaf.transport.ended && leaf.producer == s.inboundPins && s.inboundPins != nil && leaf.binding.owner == s.inboundPins.store && entry != nil && entry == leaf.transport.entry && entry.common == leaf.transport && entry.core != nil && entry.core.Conn() != nil && leaf.transport.id == owner.id && s.runCtx.Err() == nil
	if valid {
		state := entry.core.Auth()
		peer, peerErr := leaf.session.Peer()
		role, roleErr := leaf.session.Role()
		valid = state != nil && peerErr == nil && roleErr == nil && role == sessionv2.RoleListener && peer.Identity == leaf.binding.identity
		if valid {
			proof, proven := state.ProvenIdentity()
			identity, identityOK := proof.Identity()
			valid = proven && identityOK && identity == leaf.binding.identity
		}
	}
	if valid {
		reading, err := s.inboundPins.store.ninElapsed()
		if err == nil && reading >= 0 && s.runCtx.Err() == nil {
			leaf.ready, leaf.phase = reading, inboundPublished
		} else {
			valid = false
		}
	}
	leaf.transport.mu.Unlock()
	s.peerMu.Unlock()
	if valid {
		s.inboundPins.notify()
	}
	return valid
}

// selectInboundPinAfterLocked requires peerMu and retains at most ONE leaf.
// Cursor wraps through the current registry; no copied map/identity inventory.
func (s *Service) selectInboundPinAfterLocked(cursor domain.ConnID) (*matureInboundWitness, domain.ConnID) {
	var first, next *matureInboundWitness
	var firstID, nextID domain.ConnID
	for id, entry := range s.conns {
		if entry.common == nil || entry.common.nin == nil {
			continue
		}
		leaf := entry.common.nin
		leaf.transport.mu.Lock()
		eligible := leaf.phase == inboundPublished && !leaf.transport.ended && leaf.producer == s.inboundPins && leaf.transport.entry == entry && leaf.transport.id == id
		leaf.transport.mu.Unlock()
		if !eligible {
			continue
		}
		if first == nil || id < firstID {
			first, firstID = leaf, id
		}
		if id > cursor && (next == nil || id < nextID) {
			next, nextID = leaf, id
		}
	}
	if next != nil {
		return next, nextID
	}
	return first, firstID
}

// endInboundLeavesLocked requires peerMu; no core/transport/diagnostic call.
func (s *Service) endInboundLeavesLocked() {
	for _, entry := range s.conns {
		entry.common.end()
	}
}

type staleInboundTerminal struct {
	id     domain.ConnID
	addr   domain.PeerAddress
	ident  domain.PeerIdentity
	remote string
	owner  *proofTransportOwner
}

// staleInboundTerminalsLocked requires peerMu. Snapshot core locks are released
// before End. This replaces the existing ONE temporary stale slice.
func (s *Service) staleInboundTerminalsLocked(now time.Time, threshold time.Duration) []staleInboundTerminal {
	var stale []staleInboundTerminal
	for id, entry := range s.conns {
		if entry.core == nil || entry.core.Dir() != netcore.Inbound {
			continue
		}
		info, ok := snapshotEntryLocked(id, entry)
		if !ok || info.lastActivity.IsZero() || now.Sub(info.lastActivity) < threshold {
			continue
		}
		owner := s.transportTerminalLocked(id)
		owner.end()
		stale = append(stale, staleInboundTerminal{id: id, addr: info.address, ident: info.identity, remote: info.remoteAddr, owner: owner})
	}
	return stale
}

// condemnInboundSelected commits the existing ID-selected condemnation and
// ends THAT selected leaf before peerMu is released or diagnostics execute.
func (s *Service) condemnInboundSelected(id domain.ConnID) bool {
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	owner := s.transportTerminalLocked(id)
	first := s.loopbackInbound.condemn(id) // its leaf mutex is released here
	if first || s.loopbackInbound.isCondemned(id) {
		owner.end()
	}
	return first
}

// forEachConnIDLocked visits every registered key, including entries whose
// core is nil. The caller holds s.peerMu; returning false stops the walk.
// It exposes only ConnID and does not acquire locks or retain an inventory.
func (s *Service) forEachConnIDLocked(fn func(domain.ConnID) bool) {
	for id := range s.conns {
		if !fn(id) {
			return
		}
	}
}

// K10 raw-connection access remains inside this original net-owning boundary.
func (s *Service) k10RegisterLocked(conn net.Conn, entry *connEntry) {
	o := s.terminalObservation
	if o == nil {
		return
	}
	id := entry.core.ConnID()
	capsule := &k10TerminalCapsule{source: o, entry: entry, id: id}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.frozen != "" {
		return
	}
	_, byID := s.conns[id]
	_, byConn := s.connIDByNetConn[conn]
	if id == 0 || byID || byConn {
		o.failLocked("registry-identity-collision")
		return
	}
	if o.registered == k10Max || o.active == k10Max || o.registrationSerial == k10Max || o.version == k10Max {
		o.failLocked("registration-overflow")
		return
	}
	direction := uint8(0)
	if entry.core.Dir() == netcore.Outbound {
		direction = 1
	}
	o.registered++
	o.active++
	o.registrationSerial++
	o.version++
	capsule.serial, capsule.direction = o.registrationSerial, direction
	entry.terminal = capsule
}
func (s *Service) k10ForRegistered(conn net.Conn) *k10TerminalCapsule {
	if s.terminalObservation == nil {
		return nil
	}
	s.peerMu.RLock()
	defer s.peerMu.RUnlock()
	id, ok := s.connIDByNetConn[conn]
	if !ok {
		return nil
	}
	if entry := s.conns[id]; entry != nil {
		return entry.terminal
	}
	return nil
}

func (s *Service) k10Request(id domain.ConnID, request k10CloseRequest) {
	if s.terminalObservation == nil {
		return
	}
	s.peerMu.RLock()
	var capsule *k10TerminalCapsule
	if entry := s.conns[id]; entry != nil {
		capsule = entry.terminal
	}
	s.peerMu.RUnlock()
	capsule.request(request)
}

// Caller holds peerMu; no raw registry access leaves the original boundary.
func (s *Service) k10ForIDLocked(id domain.ConnID) *k10TerminalCapsule {
	if entry := s.conns[id]; entry != nil {
		return entry.terminal
	}
	return nil
}
