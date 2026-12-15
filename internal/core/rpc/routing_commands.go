package rpc

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
	"github.com/piratecash/corsa/internal/core/routing"
)

// RegisterRoutingCommands registers RPC commands for routing table observability.
// When the routing provider is nil (nodes without distance-vector routing),
// commands are registered as unavailable — hidden from help/autocomplete
// and returning 503 on execution, consistent with other mode-gated commands.
func RegisterRoutingCommands(t *CommandTable, rp RoutingProvider) {
	tableInfo := CommandInfo{
		Name:        "fetchRouteTable",
		Description: "Get full routing table snapshot with all entries",
		Category:    "routing",
	}
	summaryInfo := CommandInfo{
		Name:        "fetchRouteSummary",
		Description: "Get routing table summary: total/active entries, destinations, flap state",
		Category:    "routing",
	}
	lookupInfo := CommandInfo{
		Name:        "fetchRouteLookup",
		Description: "Lookup routes for a specific destination identity",
		Category:    "routing",
		Usage:       "<identity>",
	}
	// Phase 2 (cluster-mesh) — per-(Identity, Uplink) route
	// health, RTT EWMA, and transition timestamps. Read-only
	// observability surface; does NOT trigger probe sends. See
	// docs/protocol/route_health.md
	healthInfo := CommandInfo{
		Name:        "fetchRouteHealth",
		Description: "Get Phase 2 route health states per (Identity, Uplink) pair",
		Category:    "routing",
	}
	// Phase 3 PR 12.7 — per-(Identity, Uplink) hop-ack reputation
	// observability (HopAckAttempts / HopAckSuccesses /
	// ReliabilityScore / ConsecutiveFailures / CooldownUntil).
	// Read-only over RoutingProvider.ReputationSnapshot; never
	// triggers a probe, digest, or MarkHopFailure side effect
	// (Phase 3 §2.4 architectural-constraint contract).
	reputationInfo := CommandInfo{
		Name:        "fetchRouteReputation",
		Description: "Get Phase 3 per-(Identity, Uplink) reputation (hop-ack success ratio, cooldown state)",
		Category:    "routing",
	}

	dhtInfo := CommandInfo{Name: "getDHTStats", Category: "routing", Description: "Get local DHT role, neighbors, lookups, confirmed deliveries, traffic and route counts"}
	if provider, ok := rp.(interface{ DHTStats() domain.DHTStats }); ok {
		t.Register(dhtInfo, func(req CommandRequest) CommandResponse {
			if r, done := ctxDone(req); done {
				return r
			}
			if len(req.Args) != 0 {
				return validationError(fmt.Errorf("getDHTStats takes no arguments"))
			}
			return jsonResponse(provider.DHTStats())
		})
	} else {
		t.RegisterUnavailable(dhtInfo)
	}

	if rp == nil {
		t.RegisterUnavailable(tableInfo)
		t.RegisterUnavailable(summaryInfo)
		t.RegisterUnavailable(lookupInfo)
		t.RegisterUnavailable(healthInfo)
		t.RegisterUnavailable(reputationInfo)
		return
	}

	t.Register(tableInfo, routeTableHandler(rp))
	t.Register(summaryInfo, routeSummaryHandler(rp))
	t.Register(lookupInfo, routeLookupHandler(rp))
	t.Register(healthInfo, routeHealthHandler(rp))
	t.Register(reputationInfo, routeReputationHandler(rp))
}

// routeTableHandler returns the full routing table as a structured JSON response.
// Each destination identity maps to its route entries with source, hops, seqno,
// next-hop, origin, and TTL remaining.
func routeTableHandler(rp RoutingProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		snap := rp.RoutingSnapshot()
		snapTime := snap.TakenAt

		type wireNextHop struct {
			Identity string `json:"identity"`
			Address  string `json:"address,omitempty"`
			Network  string `json:"network,omitempty"`
		}

		type wireRoute struct {
			Identity   string      `json:"identity"`
			Origin     string      `json:"origin"`
			NextHop    wireNextHop `json:"next_hop"`
			Hops       int         `json:"hops"`
			SeqNo      uint64      `json:"seq_no"`
			Source     string      `json:"source"`
			Withdrawn  bool        `json:"withdrawn"`
			Expired    bool        `json:"expired"`
			TTLSeconds float64     `json:"ttl_seconds"`
		}

		// Cache transport lookups — many routes share the same next_hop.
		nextHopCache := make(map[string]wireNextHop)

		var routes []wireRoute
		for _, entries := range snap.Routes {
			for _, e := range entries {
				ttl := e.ExpiresAt.Sub(snapTime).Seconds()
				if ttl < 0 {
					ttl = 0
				}

				nhKey := e.NextHop.String()
				nh, ok := nextHopCache[nhKey]
				if !ok {
					addr, net := rp.PeerTransport(e.NextHop)
					nh = wireNextHop{Identity: nhKey, Address: string(addr), Network: net.String()}
					nextHopCache[nhKey] = nh
				}

				routes = append(routes, wireRoute{
					Identity:   e.Identity.String(),
					Origin:     e.Origin.String(),
					NextHop:    nh,
					Hops:       e.Hops,
					SeqNo:      e.SeqNo,
					Source:     e.Source.String(),
					Withdrawn:  e.IsWithdrawn(),
					Expired:    e.IsExpired(snapTime),
					TTLSeconds: ttl,
				})
			}
		}

		// Stable sort: identity → origin → next_hop identity → source.
		sort.Slice(routes, func(i, j int) bool {
			if routes[i].Identity != routes[j].Identity {
				return routes[i].Identity < routes[j].Identity
			}
			if routes[i].Origin != routes[j].Origin {
				return routes[i].Origin < routes[j].Origin
			}
			if routes[i].NextHop.Identity != routes[j].NextHop.Identity {
				return routes[i].NextHop.Identity < routes[j].NextHop.Identity
			}
			return routes[i].Source < routes[j].Source
		})

		return jsonResponse(map[string]interface{}{
			"routes":      routes,
			"total":       snap.TotalEntries,
			"active":      snap.ActiveEntries,
			"snapshot_at": snapTime.UTC().Format(time.RFC3339),
		})
	}
}

// routeSummaryHandler returns a compact overview of routing table health:
// entry counts, reachable destinations, and flap detection state.
func routeSummaryHandler(rp RoutingProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		snap := rp.RoutingSnapshot()
		snapTime := snap.TakenAt

		// PR 11.28 P2#2 — health-aware reachability. "Reachable"
		// means the relay path could actually select at least one
		// route to the identity, matching the contract on
		// Table.Lookup: skip withdrawn / expired AND skip
		// HealthDead pairs unless Source == Direct. Without the
		// Dead filter a target with one transit route stuck in
		// Dead would be reported as reachable even though Lookup
		// excludes it and the relay path falls back to gossip /
		// triggers a route query. Direct claims are exempt because
		// their session-bound lifecycle is the ground truth (PR
		// 11.25 / 11.26 alignment).
		//
		// Build the per-(Identity, Uplink) Dead lookup from
		// snap.Health (cached alongside Routes by the publisher's
		// Table.SnapshotIncremental, PR 11.27 P2#1) — no extra
		// RoutingProvider call.
		deadPair := make(map[routing.PeerIdentity]map[routing.PeerIdentity]struct{})
		for _, h := range snap.Health {
			if h.Health != routing.HealthDead {
				continue
			}
			byUplink, ok := deadPair[h.Identity]
			if !ok {
				byUplink = make(map[routing.PeerIdentity]struct{})
				deadPair[h.Identity] = byUplink
			}
			byUplink[h.Uplink] = struct{}{}
		}

		// Phase 3 PR 12.4 — black-hole cooldown filter, matching
		// Table.Lookup. A (Identity, Uplink) pair inside an armed
		// cooldown window is NOT selectable by the relay path, so
		// reachability must exclude it too — otherwise fetchRouteSummary
		// reports a route as reachable that the relay path would skip.
		// Unlike the Dead filter there is NO Direct exemption: the 5
		// consecutive hop-ack failures that armed the cooldown are
		// empirical "cannot deliver" evidence regardless of session
		// liveness (mirrors healthStore.isCooledDownLocked). snapTime is
		// the consistent "now" the rest of this handler already uses.
		cooledPair := make(map[routing.PeerIdentity]map[routing.PeerIdentity]struct{})
		for _, h := range snap.Health {
			if h.CooldownUntil.IsZero() || !snapTime.Before(h.CooldownUntil) {
				continue
			}
			byUplink, ok := cooledPair[h.Identity]
			if !ok {
				byUplink = make(map[routing.PeerIdentity]struct{})
				cooledPair[h.Identity] = byUplink
			}
			byUplink[h.Uplink] = struct{}{}
		}

		// Count unique reachable destinations (selectable routes).
		// RouteSourceLocal (synthetic self-route) is excluded —
		// reachability is about remote peers, not the node itself.
		destinations := make(map[string]struct{})
		directPeers := make(map[string]struct{})
		for ident, entries := range snap.Routes {
			for _, e := range entries {
				if e.IsWithdrawn() || e.IsExpired(snapTime) {
					continue
				}
				if e.Source == routing.RouteSourceLocal {
					continue
				}
				if e.Source != routing.RouteSourceDirect {
					if _, dead := deadPair[ident][e.NextHop]; dead {
						continue
					}
				}
				// Cooldown filter has no Direct exemption — applies to
				// every source.
				if _, cooled := cooledPair[ident][e.NextHop]; cooled {
					continue
				}
				destinations[ident.String()] = struct{}{}
				if e.Source == routing.RouteSourceDirect {
					directPeers[ident.String()] = struct{}{}
				}
			}
		}

		// Flap state from the same atomic snapshot.
		type wireFlapEntry struct {
			PeerIdentity      string `json:"peer_identity"`
			RecentWithdrawals int    `json:"recent_withdrawals"`
			InHoldDown        bool   `json:"in_hold_down"`
			HoldDownUntil     string `json:"hold_down_until,omitempty"`
		}

		var flapState []wireFlapEntry
		for _, fe := range snap.FlapState {
			wfe := wireFlapEntry{
				PeerIdentity:      fe.PeerIdentity.String(),
				RecentWithdrawals: fe.RecentWithdrawals,
				InHoldDown:        fe.InHoldDown,
			}
			if fe.InHoldDown {
				wfe.HoldDownUntil = fe.HoldDownUntil.UTC().Format(time.RFC3339)
			}
			flapState = append(flapState, wfe)
		}

		// Stable sort by peer identity for deterministic output.
		sort.Slice(flapState, func(i, j int) bool {
			return flapState[i].PeerIdentity < flapState[j].PeerIdentity
		})

		// Cap admission counters from the same atomic snapshot. The
		// JSON envelope carries FOUR independent policies with
		// SEPARATE kill switches:
		//   - K-cap (`accepted` / `accepted_replaced` / `rejected_full`
		//     / `rejected_all_protected`) — stays at zero only when
		//     `MaxNextHopsPerOrigin <= 0`.
		//   - SeqNo flap cap (`seqno_flap_holdowns`) — stays at zero
		//     only when `MaxSeqAdvancePerWindow <= 0` OR
		//     `SeqAdvanceWindow <= 0`.
		//   - Fast invalidation (`fast_invalidations`) — stays at
		//     zero only when `MaxSaneHops <= 0`.
		//   - Bad-hops hysteresis (`bad_hops_holdowns`) — stays at
		//     zero when `MaxSaneHops <= 0` (the hysteresis is only
		//     reachable from the fast-invalidation branch) OR when
		//     its own budget/window is non-positive
		//     (WithMaxBadHopsPerWindow / WithBadHopsWindow; both
		//     positive by default).
		// Disabling the K-cap does NOT silence the P2/P3 counters,
		// and disabling either P2/P3 knob does NOT silence the K-cap
		// counters. See routing.RouteCapStats for the per-field
		// semantics.
		// Per-policy kill-switch knobs are documented in the block
		// comment above; per-field semantics live on
		// routing.RouteCapStats. JSON key ordering is NOT a wire
		// contract — encoding/json sorts map keys alphabetically on
		// marshal, and dashboards key on field names. If a future
		// caller needs a stable ordered shape it should switch to a
		// struct with explicit json tags instead of editing this
		// map literal.
		capStats := map[string]uint64{
			"accepted":               snap.CapStats.Accepted,
			"accepted_replaced":      snap.CapStats.AcceptedReplaced,
			"rejected_full":          snap.CapStats.RejectedFull,
			"rejected_all_protected": snap.CapStats.RejectedAllProtected,
			"seqno_flap_holdowns":    snap.CapStats.SeqNoFlapHoldowns,
			"fast_invalidations":     snap.CapStats.FastInvalidations,
			"bad_hops_holdowns":      snap.CapStats.BadHopsHoldowns,
		}

		// Phase 0 overload-gate counters. Stay at zero when the gate
		// is not wired (CORSA_OVERLOAD_GOROUTINE_THRESHOLD unset) or
		// has never engaged. See routing.OverloadStats and
		// docs/routing.md "Operator tuning" section.
		overload := rp.OverloadStats()
		overloadStats := map[string]uint64{
			"engaged_cycles": overload.EngagedCycles,
		}

		// route_sync digest-as-heartbeat counters (docs/protocol/route_sync.md).
		// summary_match ≫ summary_mismatch means our periodic heartbeats are
		// confirmed and full syncs are suppressed; a high mismatch share means
		// digests diverge and the heartbeat is escalating to fulls.
		digest := rp.DigestHeartbeatStats()
		digestStats := map[string]uint64{
			"heartbeats_sent":  digest.HeartbeatsSent,
			"summary_match":    digest.SummaryMatch,
			"summary_mismatch": digest.SummaryMismatch,
			"digests_compared": digest.DigestsCompared,
			"compare_match":    digest.CompareMatch,
		}

		// Change-journal churn attribution (docs/routing.md). A dominant
		// health_aging share means quiet routes flap Dead↔Good on the passive
		// timeline between forced-fulls — control-plane churn with no real
		// topology change — rather than announce_upsert (a peer told us
		// something new). Sample this to see which cause leads before tuning.
		journalChurn := rp.JournalCauseStats()

		// Capability-rollout telemetry (docs/rpc/routing.md, fetchRouteSummary).
		// Grouped into their own objects rather than sprinkled among the
		// existing keys: they answer a different question (what the fleet
		// around this node runs) and are read together or not at all.
		//
		// Four snapshots, and they are deliberately NOT presented as one
		// atomic view: mode_selection, session_outcomes and transport_traffic
		// are cumulative counters read at slightly different instants,
		// neighbours is a gauge refreshed on a background cadence with its own
		// updated_at. Pretending
		// otherwise would invite arithmetic across them that the timestamps do
		// not support.
		modeSelection := rp.ModeSelectionStats()
		decisions := make([]map[string]interface{}, 0, len(modeSelection.Decisions))
		for _, decision := range modeSelection.Decisions {
			decisions = append(decisions, map[string]interface{}{
				"operation": decision.Operation.String(),
				"mode":      decision.Mode.String(),
				"reason":    decision.Reason.String(),
				"count":     decision.Count,
			})
		}
		modeSelectionStats := map[string]interface{}{
			// started_at anchors the cumulative counts: they are in-memory and
			// reset on restart, so a bare total is unreadable without it.
			"started_at": formatOptionalTime(modeSelection.StartedAt),
			// read_at closes the period. It is NOT snapshot_at: that one belongs
			// to the cached routing snapshot and does not move while the table
			// is unchanged, so two answers can share it and carry different
			// counts — and a rate computed from that pair is wrong by however
			// long the table stood still.
			"read_at":   formatOptionalTime(modeSelection.ReadAt),
			"decisions": decisions,
		}

		outcomes := rp.SessionOutcomeStats()
		sessionOutcomes := map[string]interface{}{
			"started_at":     formatOptionalTime(outcomes.StartedAt),
			"read_at":        formatOptionalTime(outcomes.ReadAt),
			"attempts":       outcomes.Attempts,
			"succeeded":      outcomes.Succeeded,
			"errors_connect": outcomes.ErrorsConnect,
			"errors_compat":  outcomes.ErrorsCompat,
			"errors_other":   outcomes.ErrorsOther,
		}

		composition := rp.NeighbourComposition()
		capabilityRows := make([]map[string]interface{}, 0, len(composition.Capabilities))
		for _, usage := range composition.Capabilities {
			capabilityRows = append(capabilityRows, capabilityUsageJSON(usage))
		}
		neighbours := map[string]interface{}{
			// ready distinguishes "the census has not run yet" from "the
			// census ran and found nobody". Both are all-zero rows.
			"ready":              composition.Ready,
			"updated_at":         formatOptionalTime(composition.UpdatedAt),
			"connections":        composition.Connections,
			"peers":              composition.Peers,
			"identity_unproven":  composition.IdentityUnproven,
			"identity_unknown":   composition.IdentityUnknown,
			"capabilities":       capabilityRows,
			"routing_v3_triplet": capabilityUsageJSON(composition.RoutingV3Triplet),
		}

		// Transport bytes (metric 05, §5.3): cumulative since started_at,
		// never reset by reading. A different started_at between two answers
		// means the node restarted and the pair must be discarded.
		transport := rp.TransportTrafficStats()
		transportTraffic := map[string]interface{}{
			"started_at":     formatOptionalTime(transport.StartedAt),
			"read_at":        formatOptionalTime(transport.ReadAt),
			"bytes_sent":     transport.BytesSent,
			"bytes_received": transport.BytesReceived,
		}

		// The v2 downgrade-protection store (docs/protocol/session_v2.md):
		// when it is full, a v2 session of an identity not pinned yet is
		// refused with pin_store_full — pinned identities keep being served —
		// a protected endpoint binding refused at a bound is counted by
		// reason, and a new ordinary binding refused by its source group's
		// daily quota is counted too; this is where an operator sees them
		// without reading logs.
		pinStore := rp.SecureSessionStoreStats()
		secureSessions := map[string]interface{}{
			"read_at":                                 formatOptionalTime(pinStore.ReadAt),
			"pinned_identities":                       pinStore.PinnedIdentities,
			"pin_capacity":                            pinStore.PinCapacity,
			"selected_allocations":                    pinStore.SelectedAllocations,
			"selected_confirmed":                      pinStore.SelectedConfirmed,
			"selected_capacity":                       pinStore.SelectedCapacity,
			"selected_over_capacity":                  pinStore.SelectedOverCapacity,
			"selected_accounting_available":           pinStore.SelectedAccountingAvailable,
			"pin_store_full":                          pinStore.Full,
			"pin_refusals_pin_store_full":             pinStore.PinRefusalsStoreFull,
			"v1_refusals_identity_pinned":             pinStore.V1RefusalsIdentityPinned,
			"v1_refusals_endpoint_bound":              pinStore.V1RefusalsEndpointBound,
			"v1_dials_held_by_refusal_backoff":        pinStore.V1DialsHeldByRefusalBackoff,
			"dials_held_by_v2_retry_backoff":          pinStore.DialsHeldByV2RetryBackoff,
			"protected_bindings_contact":              pinStore.ProtectedBindingsContact,
			"protected_bindings_relation":             pinStore.ProtectedBindingsRelation,
			"protected_capacity":                      pinStore.ProtectedCapacity,
			"protected_reserve_contact":               pinStore.ProtectedReserveContact,
			"protected_per_identity_capacity":         pinStore.ProtectedPerIdentityCapacity,
			"general_bindings":                        pinStore.GeneralBindings,
			"general_capacity":                        pinStore.GeneralCapacity,
			"protected_refusals_per_identity":         pinStore.ProtectedRefusalsPerIdentity,
			"protected_refusals_pool_r_full":          pinStore.ProtectedRefusalsPoolRFull,
			"protected_refusals_store_full":           pinStore.ProtectedRefusalsStoreFull,
			"general_creations_per_group_per_day":     pinStore.GeneralCreationsPerGroupPerDay,
			"general_refusals_source_group_quota":     pinStore.GeneralRefusalsSourceGroupQuota,
			"endpoint_bindings_skipped_not_canonical": pinStore.EndpointBindingsSkippedNotCanonical,
			"non_canonical_bindings":                  pinStore.NonCanonicalBindings,
			"store_unreadable":                        pinStore.Unreadable,
			"pin_store_unsafe":                        pinStore.LocationUnsafe,
			"clock_jump_guarded":                      pinStore.ClockJumpGuarded,
			"clock_jumps_detected":                    pinStore.ClockJumpsDetected,
			"clock_jump_active":                       pinStore.ClockJumpActive,
			"v2_tls_first_disabled":                   pinStore.TLSFirstDisabled,
			"dials_opened_by_probe":                   pinStore.DialsOpenedByProbe,
			"v1_refusals_after_v2_welcome":            pinStore.V1RefusalsAfterV2Welcome,
		}

		// Sessions by kind (docs/protocol/session_v2.md): cumulative since
		// started_at, never reset by reading, so the share of v2 against
		// legacy and the old peers still met are read as differences between
		// two answers with the same started_at.
		kinds := rp.SessionKindStats()
		sessionKinds := map[string]interface{}{
			"started_at":                    formatOptionalTime(kinds.StartedAt),
			"read_at":                       formatOptionalTime(kinds.ReadAt),
			"inbound_v2":                    kinds.InboundV2,
			"inbound_legacy":                kinds.InboundLegacy,
			"outbound_v2":                   kinds.OutboundV2,
			"outbound_legacy":               kinds.OutboundLegacy,
			"hellos_below_secure_version":   kinds.HellosBelowSecureVersion,
			"welcomes_below_secure_version": kinds.WelcomesBelowSecureVersion,
			"legacy_at_claimed_v2":          kinds.LegacyAtClaimedV2,
			"live":                          liveSessionKindsJSON(kinds.Live),
		}

		// Listener refusals (docs/protocol/session_v2.md): cumulative since
		// started_at, never reset by reading. closed_without_alert is part
		// of the per-bound counts, not in addition to them.
		refusals := rp.ListenerRefusalStats()
		listenerRefusals := map[string]interface{}{
			"started_at":                formatOptionalTime(refusals.StartedAt),
			"read_at":                   formatOptionalTime(refusals.ReadAt),
			"connection_rate":           refusals.ConnectionRate,
			"connections_per_ip":        refusals.ConnectionsPerIP,
			"connection_budget":         refusals.ConnectionBudget,
			"blacklisted":               refusals.Blacklisted,
			"inbound_limit":             refusals.InboundLimit,
			"handshakes_node_limit":     refusals.HandshakesNode,
			"handshakes_ip_limit":       refusals.HandshakesPerIP,
			"handshakes_loopback_limit": refusals.HandshakesLoopback,
			"loopback_connection_rate":  refusals.LoopbackConnectionRate,
			"loopback_active_limit":     refusals.LoopbackConnections,
			"closed_without_alert":      refusals.ClosedWithoutAlert,
		}

		return jsonResponse(map[string]interface{}{
			"snapshot_at":          snapTime.UTC().Format(time.RFC3339),
			"total_entries":        snap.TotalEntries,
			"active_entries":       snap.ActiveEntries,
			"withdrawn_entries":    snap.TotalEntries - snap.ActiveEntries,
			"reachable_identities": len(destinations),
			"direct_peers":         len(directPeers),
			"flap_state":           flapState,
			"cap_admission":        capStats,
			"overload":             overloadStats,
			"digest":               digestStats,
			"journal_churn":        journalChurn,
			"mode_selection":       modeSelectionStats,
			"session_outcomes":     sessionOutcomes,
			"neighbours":           neighbours,
			"transport_traffic":    transportTraffic,
			"secure_sessions":      secureSessions,
			"session_kinds":        sessionKinds,
			"listener_refusals":    listenerRefusals,
			"loopback_inbound":     loopbackInboundJSON(rp.LoopbackInboundStats()),
		})
	}
}

// loopbackInboundClassifiedBy names what the loopback class is read from.
// The node has a single listener, so it is the source address: the local Tor
// daemon and any other local process fall into the class alike.
const loopbackInboundClassifiedBy = "source_address"

// loopbackInboundJSON projects the loopback inbound class
// (docs/protocol/network_security.md, "Loopback inbound class"). The counters
// are cumulative since started_at and never reset by reading.
func loopbackInboundJSON(stats domain.LoopbackInboundStats) map[string]interface{} {
	return map[string]interface{}{
		"started_at":           formatOptionalTime(stats.StartedAt),
		"read_at":              formatOptionalTime(stats.ReadAt),
		"classified_by":        loopbackInboundClassifiedBy,
		"enforced":             stats.Bounds.Enforced,
		"max_active":           stats.Bounds.MaxActive,
		"max_new_per_window":   stats.Bounds.MaxNewPerWindow,
		"window_seconds":       int64(stats.Bounds.Window / time.Second),
		"max_handshakes":       stats.Bounds.MaxHandshakes,
		"active":               stats.Active,
		"handshakes_in_flight": stats.HandshakesInFlight,
		"admitted":             stats.Admitted,
		"identities_scored":    stats.IdentitiesScored,
		"identities_banned":    stats.IdentitiesBanned,
		"refusals": map[string]interface{}{
			"connection_rate":           stats.Refusals.ConnectionRate,
			"active_limit":              stats.Refusals.ActiveLimit,
			"connection_budget":         stats.Refusals.ConnectionBudget,
			"inbound_limit":             stats.Refusals.InboundLimit,
			"handshakes_loopback_limit": stats.Refusals.HandshakesLoopback,
			"handshakes_node_limit":     stats.Refusals.HandshakesNode,
			"violations_closed":         stats.Refusals.ViolationsClosed,
			"identity_banned":           stats.Refusals.IdentityBanned,
		},
	}
}

// liveSessionKindsJSON projects the live-session gauge. ready distinguishes
// "the walk has not run yet" from "it ran and found no sessions".
func liveSessionKindsJSON(live domain.LiveSessionKinds) map[string]interface{} {
	return map[string]interface{}{
		"ready":           live.Ready,
		"updated_at":      formatOptionalTime(live.UpdatedAt),
		"inbound_v2":      liveSessionKindCountJSON(live.InboundV2),
		"inbound_legacy":  liveSessionKindCountJSON(live.InboundLegacy),
		"outbound_v2":     liveSessionKindCountJSON(live.OutboundV2),
		"outbound_legacy": liveSessionKindCountJSON(live.OutboundLegacy),
	}
}

func liveSessionKindCountJSON(count domain.LiveSessionKindCount) map[string]interface{} {
	return map[string]interface{}{
		"sessions":   count.Sessions,
		"identities": count.Identities,
	}
}

// routeLookupHandler returns routes for a specific destination identity,
// ranked by the Phase 2 CompositeScore (the same ranking the relay
// path uses through routing.Table.Lookup). Operators reading this RPC
// see the same CompositeScore tiers the data plane would pick,
// including the HealthDead exclusion (with its Direct exemption) and
// the black-hole cooldown exclusion (NO Direct exemption) — see
// routing/table_lookup.go for the live-Lookup contract. NOTE: when
// multiple routes tie on CompositeScore this
// RPC applies a deterministic origin / next_hop / seq_no tiebreak
// for diff-friendly output, whereas Table.Lookup preserves storage
// iteration order on ties — within a tied set the first entry here
// is not guaranteed to be the one the relay path would pick, but
// both are equivalently selectable per the ranking model. Callers
// needing exact relay-path parity should treat same-score entries
// as equivalent.
//
// Read model: route entries come from the cached atomic RoutingSnapshot
// pointer (rp.RoutingSnapshot() — a single atomic.Pointer Load, no routing
// mutex). The per-(Identity, Uplink) Health TIERS do NOT come from that
// snapshot: Snapshot.Health was narrowed to the routing-relevant (Dead/cooled)
// subset to kill the periodic 2s full-health copy churn, and this
// CompositeScore diagnostic needs the complete Good/Questionable/Bad tiers, so
// it reads them from rp.HealthSnapshot() per request (a brief t.mu.RLock plus
// a copy of the live health set, skipped on a miss via the live-route guard
// below).
//
// Consequences for latency/alloc analysis: fetchRouteLookup is NOT a pure
// cached hot-read — on a hit it briefly takes t.mu.RLock and its route vs
// health view may be skewed by up to one snapshot interval (immaterial for a
// reported ranking). See docs/rpc/routing.md and docs/locking.md.
func routeLookupHandler(rp RoutingProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		identityArg, _ := req.Args["identity"].(string)
		identityArg = strings.TrimSpace(identityArg)
		if identityArg == "" {
			return validationError(fmt.Errorf("identity is required"))
		}
		// Parse at the boundary so a malformed or all-zero identity is
		// rejected with 400 here instead of being coerced to the zero
		// (absent) identity by PeerIdentityFromWire and silently looking
		// up no routes. ParsePeerIdentity accepts the all-zero 40-hex form
		// with nil error, so the explicit IsZero gate is required.
		target, err := domain.ParsePeerIdentity(identityArg)
		if err != nil {
			return validationError(fmt.Errorf("identity must be a valid peer identity: %w", err))
		}
		if target.IsZero() {
			return validationError(fmt.Errorf("identity must not be the zero peer identity"))
		}

		snap := rp.RoutingSnapshot()
		snapTime := snap.TakenAt
		entries := snap.Routes[target]

		// Build a (uplink) → *RouteHealthState index keyed by Uplink
		// only — we are looking at a single Identity, so all entries
		// in the index share that Identity.
		//
		// Source is Table.HealthSnapshot (full per-pair tiers), NOT
		// snap.Health: this diagnostic mirrors the data-plane CompositeScore
		// (line below), which needs every pair's Good/Questionable/Bad tier.
		// Snapshot.Health now carries only the routing-relevant subset
		// (Dead ∪ cooled — see routing.Snapshot.Health doc), so a Questionable
		// or Bad pair would be absent there and CompositeScore would mis-score
		// it as nil-health (by-hops). fetch_route_lookup is an on-demand
		// diagnostic, so the per-request full copy is acceptable; the small
		// route/health skew versus snap is immaterial for a reported ranking.
		//
		// Miss guard: HealthSnapshot is an RLock + deep copy of the entire
		// health set, so it is fetched ONLY when the target has at least one
		// live route. Without this, a burst of lookup-miss requests (unknown /
		// fully-withdrawn / expired target) on a dense node would reintroduce
		// the per-request copy churn this patch removes from the periodic
		// snapshot path. The scoring loop below re-applies the withdrawn/
		// expired skip, so a target with no live route yields an empty result
		// regardless.
		healthByUplink := map[routing.PeerIdentity]*routing.RouteHealthState{}
		hasLiveRoute := false
		for i := range entries {
			if !entries[i].IsWithdrawn() && !entries[i].IsExpired(snapTime) {
				hasLiveRoute = true
				break
			}
		}
		if hasLiveRoute {
			for _, state := range rp.HealthSnapshot() {
				if state.Identity != target {
					continue
				}
				s := state // capture by value, take address of the copy
				healthByUplink[state.Uplink] = &s
			}
		}

		type wireRoute struct {
			Origin     string  `json:"origin"`
			NextHop    string  `json:"next_hop"`
			Hops       int     `json:"hops"`
			SeqNo      uint64  `json:"seq_no"`
			Source     string  `json:"source"`
			TTLSeconds float64 `json:"ttl_seconds"`
		}

		type scoredEntry struct {
			wire  wireRoute
			score float64
		}

		// CompositeScore-based ranking on the same filter contract as
		// routing.Table.Lookup: drop HealthDead claims unless the
		// claim is RouteSourceDirect (Direct stays selectable; see
		// table_lookup.go "Direct exemption" branch). The synthetic
		// self-route (RouteSourceLocal, Hops=0) IS present in the
		// cached snapshot because the publisher's snapshot build injects
		// it for the node's own identity — both Table.Snapshot and the
		// hot path's Table.SnapshotIncremental inject the same synthetic
		// self-route (see internal/core/routing/table_lookup.go). It flows through
		// this filter+score path unchanged — RouteSourceLocal
		// carries the +20 source bonus and Hops=0, so it ranks
		// first when the caller queries the local identity. Matches
		// what Table.Lookup itself returns.
		var scored []scoredEntry
		for _, e := range entries {
			if e.IsWithdrawn() || e.IsExpired(snapTime) {
				continue
			}
			h := healthByUplink[e.NextHop]
			if h != nil && h.Health == routing.HealthDead && e.Source != routing.RouteSourceDirect {
				continue
			}
			// Phase 3 PR 12.4 — black-hole cooldown filter, matching
			// Table.Lookup. A pair inside an armed cooldown window is not
			// selectable by the relay path, so it must be dropped here
			// too. NO Direct exemption (mirrors
			// healthStore.isCooledDownLocked): the cooldown is empirical
			// "cannot deliver" evidence regardless of session liveness.
			if h != nil && !h.CooldownUntil.IsZero() && snapTime.Before(h.CooldownUntil) {
				continue
			}
			// Direct + Dead → substitute Bad for scoring (matches
			// the Lookup-side adjustment in
			// table_lookup.go::sortRoutesByCompositeScoreLocked) so
			// Direct stays selectable but deprioritised.
			if e.Source == routing.RouteSourceDirect && h != nil && h.Health == routing.HealthDead {
				adjusted := *h
				adjusted.Health = routing.HealthBad
				h = &adjusted
			}
			ttl := e.ExpiresAt.Sub(snapTime).Seconds()
			if ttl < 0 {
				ttl = 0
			}
			scored = append(scored, scoredEntry{
				wire: wireRoute{
					Origin:     e.Origin.String(),
					NextHop:    e.NextHop.String(),
					Hops:       e.Hops,
					SeqNo:      e.SeqNo,
					Source:     e.Source.String(),
					TTLSeconds: ttl,
				},
				score: routing.CompositeScore(uint8(e.Hops), e.Source, h, e.AttestedSigVerified),
			})
		}

		// Sort descending by score (higher = better). At equal
		// score this RPC applies a deterministic origin / next_hop /
		// seq_no tiebreak so operators eyeballing diffs across
		// requests see a stable order — useful for monitoring
		// dashboards. NOTE: Table.Lookup's relay-path winner uses
		// an insertion-sort that preserves storage iteration order
		// at equal score, so on a tied pair the relay path may
		// pick a different first entry than this RPC reports. The
		// divergence is bounded to ties (genuinely indistinguishable
		// by the ranking model — a Good 2-hop with the same RTT
		// and the same source as another Good 2-hop), so it does
		// not affect "which CompositeScore tier the relay would
		// pick"; only the within-tier ordering. PR 11.35 P3 —
		// callers needing exact relay-path parity should treat
		// any same-score entry as equivalently selectable.
		sort.SliceStable(scored, func(i, j int) bool {
			if scored[i].score != scored[j].score {
				return scored[i].score > scored[j].score
			}
			if scored[i].wire.Origin != scored[j].wire.Origin {
				return scored[i].wire.Origin < scored[j].wire.Origin
			}
			if scored[i].wire.NextHop != scored[j].wire.NextHop {
				return scored[i].wire.NextHop < scored[j].wire.NextHop
			}
			return scored[i].wire.SeqNo > scored[j].wire.SeqNo
		})

		result := make([]wireRoute, 0, len(scored))
		for _, s := range scored {
			result = append(result, s.wire)
		}

		return jsonResponse(map[string]interface{}{
			"identity":    identityArg,
			"routes":      result,
			"count":       len(result),
			"snapshot_at": snapTime.UTC().Format(time.RFC3339),
		})
	}
}

// sourcePriority was the pre-Phase-2 wire-source ranking helper
// used by fetchRouteLookup before PR 11.26 P2#1 aligned the
// handler with routing.Table.Lookup's CompositeScore ranking.
// Retained as a dead-code stub for one release to keep external
// debug snippets that imported it compiling; remove on next sweep.
//
//nolint:unused
func sourcePriority(source string) int {
	switch source {
	case "local":
		return 3
	case "direct":
		return 2
	case "hop_ack":
		return 1
	case "announcement":
		return 0
	default:
		return -1
	}
}

// routeHealthHandler exposes the Phase 2 RouteHealthState snapshot
// (docs/protocol/route_health.md). Output is a
// flat list keyed by (identity, uplink) so callers that need
// per-identity grouping can do so locally — keeping the wire shape
// simple avoids ambiguity about ordering.
//
// Health string labels match RouteHealth.String:
// "good" / "questionable" / "bad" / "dead". rtt_ms is the EWMA
// estimate in milliseconds (0 = no sample yet). last_hop_ack and
// last_probe are RFC3339 timestamps; the zero-time appears as the
// JSON-empty default for cold state. probe_failures is the
// consecutive-failure counter currently used by the state machine
// (reset on any confirmation). transition_at marks the most recent
// Health state change — useful for "transitioned N seconds ago"
// dashboard widgets.
//
// The handler is a pure read — it does NOT trigger probe sends or
// any other side effect. Probes run on their own ticker
// (HealthProbeInterval).
func routeHealthHandler(rp RoutingProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		snap := rp.HealthSnapshot()

		type wireState struct {
			Identity      string `json:"identity"`
			Uplink        string `json:"uplink"`
			Health        string `json:"health"`
			RTTMs         int64  `json:"rtt_ms"`
			LastHopAck    string `json:"last_hop_ack,omitempty"`
			LastProbe     string `json:"last_probe,omitempty"`
			ProbeFailures int    `json:"probe_failures"`
			TransitionAt  string `json:"transition_at,omitempty"`
		}

		states := make([]wireState, 0, len(snap))
		for _, s := range snap {
			ws := wireState{
				Identity:      s.Identity.String(),
				Uplink:        s.Uplink.String(),
				Health:        s.Health.String(),
				RTTMs:         s.RTT.Milliseconds(),
				ProbeFailures: s.ProbeFailures,
			}
			// PR 11.15 P3 / 11.16: emit last_hop_ack ONLY for pairs
			// that have actually received positive evidence
			// (relay_hop_ack or probe_ack with reachable=true).
			// The RouteHealthState.LastHopAck field is also used
			// internally as the applyIdleTick timeline reference
			// and gets stamped at creation (ensureLocked) for any
			// fresh entry — including announcement-only entries
			// that have never been confirmed. Gating emission on
			// the Confirmed flag preserves the protocol contract
			// in docs/protocol/route_health.md: last_hop_ack is
			// omitted when the pair has never been confirmed.
			if s.Confirmed && !s.LastHopAck.IsZero() {
				ws.LastHopAck = s.LastHopAck.UTC().Format(time.RFC3339)
			}
			if !s.LastProbe.IsZero() {
				ws.LastProbe = s.LastProbe.UTC().Format(time.RFC3339)
			}
			if !s.TransitionAt.IsZero() {
				ws.TransitionAt = s.TransitionAt.UTC().Format(time.RFC3339)
			}
			states = append(states, ws)
		}

		// Stable sort: identity asc, uplink asc. Test fixtures
		// rely on deterministic ordering; production consumers
		// can re-sort as needed.
		sort.Slice(states, func(i, j int) bool {
			if states[i].Identity != states[j].Identity {
				return states[i].Identity < states[j].Identity
			}
			return states[i].Uplink < states[j].Uplink
		})

		return jsonResponse(map[string]interface{}{
			"states":      states,
			"count":       len(states),
			"snapshot_at": time.Now().UTC().Format(time.RFC3339),
		})
	}
}

// routeReputationHandler exposes the Phase 3 PR 12.7 per-
// (Identity, Uplink) reputation snapshot
// (docs/cluster-mesh/phase-3-multipath-reputation.md §4.7).
// Output is a flat list keyed by (identity, uplink) — same
// shape convention as fetchRouteHealth so an operator UI can
// join the two surfaces by (identity, uplink) without
// reshaping. Each state carries the raw counter pair and the
// derived EMA / cooldown fields:
//
//   - hop_ack_attempts / hop_ack_successes — total observations
//     and successful subset. Operators read the ratio
//     (successes / attempts) as the long-run reliability;
//     reliability_score is the EWMA-smoothed instantaneous
//     view that CompositeScore actually consumes.
//   - reliability_score — float in [0, 1].
//   - consecutive_failures — current streak; resets on any
//     success.
//   - cooldown_until — RFC3339 deadline of an armed black-hole
//     cooldown. Emitted ONLY when non-zero so absent pairs and
//     cleared cooldowns produce a clean JSON payload.
//
// Wire-vs-RPC invariant (Phase 3 §2.4): the handler is a pure
// read; it does NOT trigger probe sends, digest emits,
// MarkHopFailure, or any other side effect. Reputation is
// local-only state — the snapshot is for internal observation,
// never gossiped or transferred between nodes. UI aggregation
// (e.g. ranked top-N reputable uplinks, success-rate
// histograms) lives on top of this raw snapshot, not under
// the fetchRouteReputation name — that contract carries the
// exact wire shape documented here on every transport path.
func routeReputationHandler(rp RoutingProvider) CommandHandler {
	return func(req CommandRequest) CommandResponse {
		if r, done := ctxDone(req); done {
			return r
		}
		snap := rp.ReputationSnapshot()

		type wireState struct {
			Identity            string  `json:"identity"`
			Uplink              string  `json:"uplink"`
			HopAckAttempts      uint64  `json:"hop_ack_attempts"`
			HopAckSuccesses     uint64  `json:"hop_ack_successes"`
			ReliabilityScore    float64 `json:"reliability_score"`
			ConsecutiveFailures int     `json:"consecutive_failures"`
			CooldownUntil       string  `json:"cooldown_until,omitempty"`
		}

		states := make([]wireState, 0, len(snap))
		for _, s := range snap {
			ws := wireState{
				Identity:            s.Identity.String(),
				Uplink:              s.Uplink.String(),
				HopAckAttempts:      s.HopAckAttempts,
				HopAckSuccesses:     s.HopAckSuccesses,
				ReliabilityScore:    s.ReliabilityScore,
				ConsecutiveFailures: s.ConsecutiveFailures,
			}
			// Emit CooldownUntil only when armed — the zero
			// time would JSON-encode to a non-trivial RFC3339
			// string ("0001-01-01T00:00:00Z") that operators
			// would have to special-case downstream.
			if !s.CooldownUntil.IsZero() {
				ws.CooldownUntil = s.CooldownUntil.UTC().Format(time.RFC3339)
			}
			states = append(states, ws)
		}

		// Stable sort: identity asc, uplink asc. Matches the
		// fetchRouteHealth contract so UI consumers reading both
		// commands can join by (identity, uplink) without
		// re-sorting.
		sort.Slice(states, func(i, j int) bool {
			if states[i].Identity != states[j].Identity {
				return states[i].Identity < states[j].Identity
			}
			return states[i].Uplink < states[j].Uplink
		})

		return jsonResponse(map[string]interface{}{
			"states":      states,
			"count":       len(states),
			"snapshot_at": time.Now().UTC().Format(time.RFC3339),
		})
	}
}

// capabilityUsageJSON renders one capability census row.
//
// BOTH counts, always. Two sockets to one neighbour are two connections and one
// peer: publishing only connections would let a single reconnecting peer look
// like a rollout wave, and publishing only peers would hide that half our
// sockets still speak the old format.
func capabilityUsageJSON(usage domain.CapabilityUsage) map[string]interface{} {
	return map[string]interface{}{
		"capability":  string(usage.Capability),
		"connections": usage.Connections,
		"peers":       usage.Peers,
	}
}

// formatOptionalTime renders a rollout timestamp, or nil when it was never set.
//
// nil rather than the zero instant: "0001-01-01T00:00:00Z" is a real-looking
// answer to "when did this start", and a dashboard subtracting it produces two
// thousand years of uptime instead of an obvious gap.
//
// RFC3339**Nano**, and that is not a detail. These stamps exist so a reader can
// compute Δcount / Δread_at, and second precision hands that formula a zero
// denominator for every pair of reads inside one second — which is exactly when
// somebody is watching a rollout closely. The whole point of adding read_at was
// that snapshot_at could repeat; truncating it here would reintroduce the
// defect one layer down.
//
// It is used ONLY by the rollout sections. The response's own snapshot_at keeps
// its RFC3339 rendering: it is an existing published field, and dashboards
// parse what they have always parsed.
func formatOptionalTime(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}
