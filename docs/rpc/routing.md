# Routing Commands

## English

### getDHTStats

Run `corsa-cli getDHTStats` or enter `getDHTStats` in the Desktop console.
The command takes no arguments. It reads local state without sending probes or
returning peer identities. Counters start at zero on each service start.

| Fields | Meaning |
|---|---|
| `role` | Full nodes use `xor`. Clients, including Android, use `light` and do not relay DHT traffic or count toward `xor_neighbors`. |
| `started_at`, `read_at` | UTC timestamps. Only compare readings from the same start. |
| `xor_neighbors` | Distinct connected identities with signed responder and `overlay_xor_relay_v1` capabilities. A relay may still be busy or have no path to the target. |
| `lookup_successes`, `lookup_failures` | Completed local FIND_NODE operations, including contact probes and control traffic. A verified target signature counts as success. Both attempts together count once. No eligible neighbor, exhausted budget and timeout count as failures. Forwarded requests are excluded. |
| `average_lookup_ms` | Mean duration across successful and failed local lookups, zero before the first result. |
| `mesh_fallbacks` | Local DM attempts switched to mesh after a FIND_NODE timeout. Excludes key requests, controls and file commands. |
| `delivered_dht`, `delivered_mesh`, `delivered_unknown` | Local outbox messages settled by an accepted delivered or seen receipt, counted once. Mixed paths, uncertain writes and unobserved sends count as unknown. This includes messages that may have left the outbox before restart, even if a later D4 retry succeeds. Mesh includes ordinary sends. |
| `delivered_datagram` | Direct messages settled after a datagram handoff alone. The receipt may use a different transport. Excluded from the D4 versus mesh share. |
| `dht_delivery_share` | `delivered_dht / (delivered_dht + delivered_mesh)`, from 0 to 1. Zero if no deliveries have a known path. |
| `bytes_sent`, `bytes_received` | DHT frame bytes including line endings, discovery, FIND_NODE, encrypted circuits and relay traffic. Counts actual writes and recognized inbound lines before validation on enabled nodes. Excludes outer TLS and socket overhead. |
| `route_entries`, `active_route_entries` | Total and active entries in the latest published mesh routing snapshot, as in `fetchRouteSummary`. XOR neighbors are selected from live sessions. |

For a rate, divide the difference in a byte counter by elapsed seconds.
For an interval delivery share, use the differences in the two delivery counts.
The receipt confirms the message, not the route taken by each retry.

### fetchRouteTable

Full routing table snapshot. Returns every entry (active, withdrawn, expired) with detailed metadata.

```bash
corsa-cli fetchRouteTable
```

Response:
```json
{
  "routes": [
    {
      "identity": "abc123...",
      "origin": "def456...",
      "next_hop": {
        "identity": "abc123...",
        "address": "65.108.204.190:64646",
        "network": "ipv4"
      },
      "hops": 1,
      "seq_no": 5,
      "source": "direct",
      "withdrawn": false,
      "expired": false,
      "ttl_seconds": 98.5
    }
  ],
  "total": 3,
  "active": 2,
  "snapshot_at": "2026-04-01T12:00:00Z"
}
```

| Field | Type | Description |
|---|---|---|
| `routes` | array | All route entries in the table |
| `routes[].identity` | string | Destination peer Ed25519 fingerprint |
| `routes[].origin` | string | Peer that originally advertised this route |
| `routes[].next_hop` | object | Direct neighbor peer to forward through |
| `routes[].next_hop.identity` | string | Ed25519 fingerprint of the next-hop peer |
| `routes[].next_hop.address` | string | Live transport address, best-effort (omitted if peer disconnected) |
| `routes[].next_hop.network` | string | Live network type: `"ipv4"`, `"ipv6"`, `"torv3"`, etc., best-effort (omitted if disconnected) |
| `routes[].hops` | int | Distance to destination (0=local/self, 1=direct, 16=withdrawn) |
| `routes[].seq_no` | int | Monotonic sequence number scoped to origin |
| `routes[].source` | string | How route was learned: `"local"`, `"direct"`, `"hop_ack"`, `"announcement"` |
| `routes[].withdrawn` | bool | True if hops >= 16 |
| `routes[].expired` | bool | True if TTL has elapsed (relative to `snapshot_at`) |
| `routes[].ttl_seconds` | float | Remaining time-to-live in seconds (relative to `snapshot_at`) |
| `total` | int | Total entry count (including withdrawn/expired) |
| `active` | int | Non-withdrawn, non-expired entry count |
| `snapshot_at` | string | ISO 8601 timestamp when snapshot was taken |

All time-dependent fields (`expired`, `ttl_seconds`, reachable counts) are computed relative to `snapshot_at`, not wall clock, ensuring self-consistent responses. Routes are sorted deterministically by (identity, origin, next_hop.identity, source).

**Note on `next_hop.address` / `next_hop.network`:** these fields reflect *live* peer transport state queried after the routing snapshot. They are best-effort metadata — a peer may disconnect between the snapshot and the transport lookup. Routing fields (`identity`, `hops`, `seq_no`, `source`, `withdrawn`, `expired`, `ttl_seconds`) are fully atomic within `snapshot_at`.

### fetchRouteSummary

Compact routing table overview for dashboards and monitoring.

```bash
corsa-cli fetchRouteSummary
```

Response:
```json
{
  "snapshot_at": "2026-04-01T12:00:00Z",
  "total_entries": 5,
  "active_entries": 3,
  "withdrawn_entries": 2,
  "reachable_identities": 3,
  "direct_peers": 2,
  "flap_state": [
    {
      "peer_identity": "abc123...",
      "recent_withdrawals": 4,
      "in_hold_down": true,
      "hold_down_until": "2026-04-01T12:01:30Z"
    }
  ],
  "cap_admission": {
    "accepted": 1247,
    "accepted_replaced": 18,
    "rejected_full": 4,
    "rejected_all_protected": 0,
    "seqno_flap_holdowns": 0,
    "fast_invalidations": 0,
    "bad_hops_holdowns": 0
  },
  "mode_selection": {
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512837401Z",
    "decisions": [
      {"operation": "delta", "mode": "v3", "reason": "negotiated", "count": 812},
      {"operation": "delta", "mode": "v1", "reason": "missing_mesh_routing_v2", "count": 47},
      {"operation": "full_sync", "mode": "v1", "reason": "missing_mesh_routing_v3", "count": 9}
    ]
  },
  "session_outcomes": {
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512837401Z",
    "attempts": 61,
    "succeeded": 54,
    "errors_connect": 5,
    "errors_compat": 2,
    "errors_other": 0
  },
  "neighbours": {
    "ready": true,
    "updated_at": "2026-09-06T09:31:12Z",
    "connections": 9,
    "peers": 8,
    "identity_unproven": 6,
    "identity_unknown": 0,
    "capabilities": [
      {"capability": "mesh_routing_v1", "connections": 9, "peers": 8},
      {"capability": "mesh_routing_v3", "connections": 6, "peers": 5}
    ],
    "routing_v3_triplet": {"capability": "mesh_routing_v3", "connections": 6, "peers": 5}
  },
  "transport_traffic": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512901233Z",
    "bytes_sent": 48211934,
    "bytes_received": 51027716
  },
  "secure_sessions": {
    "read_at": "2026-09-06T09:31:44.512903117Z",
    "pinned_identities": 812,
    "pin_capacity": 20000,
    "pin_store_full": false,
    "pin_refusals_pin_store_full": 0,
    "v1_refusals_identity_pinned": 0,
    "v1_refusals_endpoint_bound": 0,
    "v1_dials_held_by_refusal_backoff": 0,
    "dials_held_by_v2_retry_backoff": 0,
    "protected_bindings_contact": 37,
    "protected_bindings_relation": 0,
    "protected_capacity": 32768,
    "protected_reserve_contact": 8192,
    "protected_per_identity_capacity": 4,
    "general_bindings": 412,
    "general_capacity": 16384,
    "protected_refusals_per_identity": 0,
    "protected_refusals_pool_r_full": 0,
    "protected_refusals_store_full": 0,
    "general_creations_per_group_per_day": 64,
    "general_refusals_source_group_quota": 0,
    "endpoint_bindings_skipped_not_canonical": 0,
    "non_canonical_bindings": 0,
    "store_unreadable": false,
    "pin_store_unsafe": false,
    "clock_jump_guarded": true,
    "clock_jumps_detected": 0,
    "clock_jump_active": false,
    "v2_tls_first_disabled": false,
    "dials_opened_by_probe": 0,
    "v1_refusals_after_v2_welcome": 0
  },
  "session_kinds": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512904002Z",
    "inbound_v2": 31,
    "inbound_legacy": 9,
    "outbound_v2": 27,
    "outbound_legacy": 6,
    "hellos_below_secure_version": 8,
    "welcomes_below_secure_version": 6,
    "legacy_at_claimed_v2": 2,
    "live": {
      "ready": true,
      "updated_at": "2026-09-06T09:31:40.004002001Z",
      "inbound_v2": {"sessions": 5, "identities": 5},
      "inbound_legacy": {"sessions": 2, "identities": 2},
      "outbound_v2": {"sessions": 4, "identities": 4},
      "outbound_legacy": {"sessions": 1, "identities": 1}
    }
  },
  "listener_refusals": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512905117Z",
    "connection_rate": 41,
    "connections_per_ip": 12,
    "connection_budget": 0,
    "blacklisted": 3,
    "inbound_limit": 0,
    "handshakes_node_limit": 0,
    "handshakes_ip_limit": 2,
    "handshakes_loopback_limit": 0,
    "loopback_connection_rate": 0,
    "loopback_active_limit": 1,
    "closed_without_alert": 0
  },
  "loopback_inbound": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512905301Z",
    "classified_by": "source_address",
    "enforced": true,
    "max_active": 64,
    "max_new_per_window": 100,
    "window_seconds": 10,
    "max_handshakes": 16,
    "active": 23,
    "handshakes_in_flight": 1,
    "admitted": 412,
    "identities_scored": 2,
    "identities_banned": 0,
    "refusals": {
      "connection_rate": 0,
      "active_limit": 1,
      "connection_budget": 0,
      "inbound_limit": 0,
      "handshakes_loopback_limit": 0,
      "handshakes_node_limit": 0,
      "violations_closed": 4,
      "identity_banned": 0
    }
  }
}
```

> **`snapshot_at` is NOT the time of the rollout counters.** It is the timestamp of the cached
> routing snapshot and stands still while the routing table is unchanged. The rollout sections carry
> their own `read_at` (counters) and `updated_at` (the census); a rate or a window computed against
> `snapshot_at` is wrong by however long the table stood still.
>
> **Eight snapshots in one response are NOT one atomic snapshot.** `mode_selection`,
> `session_outcomes`, `transport_traffic`, `secure_sessions`, `session_kinds`, `listener_refusals` and `loopback_inbound` are counters read at slightly different
> instants; `neighbours` is a gauge with its own `updated_at`, refreshed in the
> background. Arithmetic across them assumes a simultaneity these timestamps do
> not support.
>
> **A field missing on an older node means "metric unavailable", not zero.** The
> three sections arrived with step 05; a node from the previous release answers
> without them.

| Field | Type | Description |
|---|---|---|
| `snapshot_at` | string | RFC 3339 timestamp of the point-in-time snapshot |
| `total_entries` | int | Total route entries in table |
| `active_entries` | int | Non-withdrawn, non-expired entries |
| `withdrawn_entries` | int | Entries with hops=16 or expired |
| `reachable_identities` | int | Unique destinations with at least one *selectable* route, matching `Table.Lookup`: excludes withdrawn/expired, `HealthDead` transit pairs (Direct exempt), and black-hole cooled-down pairs (no Direct exemption) |
| `direct_peers` | int | Destinations reachable via direct route (hops=1, source=direct) |
| `flap_state` | array | Peers with active flap detection state |
| `flap_state[].peer_identity` | string | Peer Ed25519 fingerprint |
| `flap_state[].recent_withdrawals` | int | Disconnect count within flap window |
| `flap_state[].in_hold_down` | bool | True if peer is in hold-down (penalized TTL) |
| `flap_state[].hold_down_until` | string | ISO 8601 timestamp when hold-down expires (only when in_hold_down=true) |
| `cap_admission` | object | Cumulative counters for FOUR independent admission / invalidation policies that share this JSON envelope (the legacy key name is preserved for operator-facing stability — dashboards, env var `CORSA_MAX_NEXT_HOPS_PER_ORIGIN`): (1) the K-cap (`accepted` / `accepted_replaced` / `rejected_full` / `rejected_all_protected`) bounded by `MaxNextHopsPerOrigin`; (2) the SeqNo flap cap (`seqno_flap_holdowns`) bounded by `MaxSeqAdvancePerWindow` + `SeqAdvanceWindow`; (3) fast invalidation on count-to-infinity hops (`fast_invalidations`) bounded by `MaxSaneHops`; (4) bad-hops hysteresis (`bad_hops_holdowns`) — a recidivism hold-down layered on top of policy 3. Each policy has its OWN kill-switch knob — disabling the K-cap does NOT silence the P2/P3/hysteresis counters; see individual field rows below. Post-A1 storage refactor the K-cap semantically bounds K live `UplinkClaim` entries per Identity (Origin was dropped from the dedup key — see `docs/routing.md` core-types section). |
| `cap_admission.accepted` | int | Entries admitted into a per-Identity `UplinkClaim` bucket with room — no eviction. Sourced from announce / hop_ack ingestion only; direct registration via `AddDirectPeer` deliberately does NOT contribute here on a below-K admission, so the counter stays a clean signal for transit traffic. |
| `cap_admission.accepted_replaced` | int | Entries admitted by displacing the worst evictable candidate. Both announce / hop_ack ingestion AND direct registration on a saturated bucket (direct admission cannot be rejected, so the cap evicts to make room) contribute here. `accepted_replaced / (accepted + accepted_replaced)` is the cap eviction rate; a rising rate signals route churn or an undersized cap. The metric tracks cap pressure on announce / hop_ack primarily — direct reconnects against saturated buckets bump the numerator without the denominator, so on nodes with frequent direct churn the rate slightly over-reads. That over-read is itself a real form of cap pressure (a reconnect that would have appended a K+1 row without the cap). |
| `cap_admission.rejected_full` | int | Entries dropped because the per-Identity bucket was at the cap and the incoming entry was not strictly better than the worst evictable candidate. |
| `cap_admission.rejected_all_protected` | int | Entries dropped because every LIVE row in a specific Identity's `UplinkClaim` bucket was direct/local (cap cannot evict those — direct routes model live sessions). Withdrawn rows (tombstones) live outside the K-counted slots so they are never the "all-protected" reason. A direct claim has `Uplink == Identity` so each Identity's bucket holds at most one direct entry; combined with the synthetic self-route this means non-zero `rejected_all_protected` is essentially a "K=1 was too tight for this destination" marker. Non-zero with K≥2 usually points at synthetic test fixtures or direct-restore edge cases rather than legitimate fan-out sizing problems. |
| `cap_admission.seqno_flap_holdowns` | int | Phase 1 P2 SeqNo flap-cap engagement counter. Bumps once per arm: when a single Identity's outbound-SeqNo advance count crosses `MaxSeqAdvancePerWindow` (default 10) inside `SeqAdvanceWindow` (default 5 min), wire emit for that Identity is suppressed to every peer for `DefaultTTL/2` (300 s default — pinned to the forced-full cadence so a forced full sync cannot re-emit the flapping Identity mid-hold-down; stretched with the 120s→600s TTL change). A non-zero counter means at least one upstream lineage drove our outbound SeqNo namespace forward fast enough to trip the cap — usually a count-to-infinity loop, a hostile retransmission storm, or a buggy peer. Subsequent advances during an active hold-down do NOT re-arm (one engage = one bump). Stays at zero on tables built without `WithMaxSeqAdvancePerWindow` (default `0` for the bare Table; production wires `routing.DefaultMaxSeqAdvancePerWindow` via `CORSA_MAX_SEQNO_ADVANCE_PER_WINDOW`). |
| `cap_admission.fast_invalidations` | int | Phase 1 P3 fast-invalidation counter. Bumps once per accepted invalidation: an ingest with `Hops > MaxSaneHops` (default 8) is stored as a tombstone at the observed SeqNo so the SeqNo-resurrection guard for the `(Identity, Uplink)` pair remains intact, and the live row (if any) is replaced. Stale bad-hops replays (`incoming.SeqNo <= old.SeqNo`) are dropped and do NOT bump. The invalidation is strictly local — `AnnounceProjectionFor` only emits own-direct tombstones (`Source == RouteSourceDirect`), so a fast-invalidated transit claim never leaves the node. Stays at zero on tables built without `WithMaxSaneHops` (default `0` for the bare Table; production wires `routing.MaxSaneHops` via `CORSA_MAX_SANE_HOPS`). Phase 1 ships a single bucket; Phase 2 will split into `by_hop_limit` / `by_hop_ack_timeout` sub-counters when the hop_ack timeout path lands. NOTE: claims dropped by the bad-hops hysteresis hold-down (see `bad_hops_holdowns`) never reach this counter — under an active hold-down `fast_invalidations` for the affected Identity stops growing by design. |
| `cap_admission.bad_hops_holdowns` | int | Bad-hops hysteresis engagement counter (recidivism hold-down on top of fast invalidation). Bumps once per arm: when a single Identity accumulates more than `DefaultMaxBadHopsPerWindow` (3) ACCEPTED fast-invalidations within `DefaultBadHopsWindow` (1 min), the Identity enters hold-down — further `Hops > MaxSaneHops` claims for it are dropped before any storage mutation (no tombstone rewrite, no snapshot rebuild, no per-event log), while sane-hops claims (the loop-free recovery path) pass untouched. Re-arms within the 10-minute recidivism window double the hold-down (base 5 min, capped at 30 min); a quiet Identity resets to base. Paired 1:1 with the `routing_bad_hops_hold_down_engaged` warn log; drops during an active hold-down are silent by design. Kill-switch: stays at zero when `MaxSaneHops <= 0` (the hysteresis is only reachable from the fast-invalidation branch) or when the hysteresis budget/window is set non-positive (`WithMaxBadHopsPerWindow(0)` — test/embedding API; unlike the other policies the hysteresis is ENABLED by default and has no env var). |
| `overload` | object | Phase 0 announce-loop overload-gate counters. Stays at zero when the gate is not wired (`CORSA_OVERLOAD_GOROUTINE_THRESHOLD` unset) or has never engaged. |
| `overload.engaged_cycles` | int | Cumulative number of cycles where the gate ACTUALLY shed work — at least one delta-due peer was skipped specifically because of overload during this cycle. Cycles where the gate engaged but every peer happened to be forced-due (initial sync; periodic forced-full deadline; all peers due for full sync simultaneously) do NOT count, because no delta would have been sent anyway and overload didn't change behaviour. Neither do forced-only wakes where no delta cycle was due to begin with. Forced full sync continues to fire on its TTL/2 schedule under engagement (freshness invariant preserved). Monotonic; reset on process restart. A non-zero counter is the strict operator-visible signal that backpressure is actively shedding CPU — pair with goroutine-count metrics (or whatever proxy is wired) to correlate. |
| `digest` | object | route_sync digest-as-heartbeat counters (see `docs/protocol/route_sync.md`). Lets operators tell, without debug logging, whether the periodic heartbeat is suppressing full syncs or diverging. Monotonic; reset on process restart. |
| `digest.heartbeats_sent` | int | Cumulative `route_sync_digest_v1` frames this node emitted (periodic freshness heartbeats + reconnect digests). |
| `digest.summary_match` | int | Inbound `route_sync_summary_v1` verdicts of `match=true` for a digest WE sent — our announced view is confirmed, so the full sync is suppressed and the peer renewed those routes' TTL. |
| `digest.summary_mismatch` | int | Inbound summaries of `match=false` — the digests diverged, so the next deadline escalates to a full sync. **A high `summary_mismatch / (summary_match + summary_mismatch)` ratio means the heartbeat is inert** (every cycle still full-syncs); `summary_match ≫ summary_mismatch` means it is working. `summary_match + summary_mismatch < heartbeats_sent` is the silent / lost-reply share. |
| `digest.digests_compared` | int | Inbound digests this node compared as the RECEIVER (someone else's heartbeat against our via-peer view). |
| `digest.compare_match` | int | Of `digests_compared`, how many matched our view and therefore refreshed those routes' TTL (`Table.RefreshRoutesVia`). The mismatch share is `digests_compared - compare_match`. |
| `journal_churn` | object | Lifetime per-cause tally of change-journal appends (`docs/routing.md`), keyed by stable cause name. Attributes the steady-state announce-plane alloc: it answers "is the table actually changing, or is the control plane churning itself?" Monotonic; reset on process restart. |
| `journal_churn.announce_upsert` | int | A peer's inbound announce changed the wire projection (new claim, SeqNo bump, hops improvement, sig/Extra upgrade) — legitimate "told us something new". |
| `journal_churn.health_aging` | int | `TickHealth`'s passive Good→…→Dead idle timeline crossed the Dead/cooled projection boundary. **Timer-driven, fires with no inbound traffic.** A dominant share here means quiet routes flap Dead↔Good between forced-fulls — control-plane churn, not topology change — and is the prime suspect for steady-state announce alloc. |
| `journal_churn.health_evidence` | int | A hop-ack / probe result (positive or negative) flipped the Dead/cooled projection. Traffic-driven. |
| `journal_churn.ttl_expiry` | int | `TickTTL.CompactExpired` physically removed a backing claim. |
| `journal_churn.holddown_release` | int | A SeqNo flap-cap hold-down expired and the suppressed route re-appeared. |
| `journal_churn.cooldown_clear` | int | A black-hole cooldown was lifted or expired, un-filtering the pair. |
| `journal_churn.peer_remove` / `.transit_invalidate` / `.direct_admit` / `.withdrawal` / `.poison` / `.bulk_reset` | int | Peer-lifecycle and explicit-mutation causes (disconnect withdrawals, transit tombstones, direct-peer admit, inbound wire withdrawal, route_poison, journal bulk reset). Rare in a settled network; a non-trivial share indicates peer or admission churn. |
| `mode_selection` | object | **Capability-rollout telemetry.** Which announce wire format this node chose for each peer, and why. Cumulative; reset on process restart. |
| `mode_selection.started_at` | string\|null | RFC 3339 start of the accumulation period (process start). `null` before anything was recorded. The counters are in-memory, so a bare total is unreadable without it. |
| `mode_selection.read_at` | string\|null | RFC 3339 **Nano** moment the counters were LOADED — the closing edge of the period they describe. **Use this, not `snapshot_at`, for any rate.** `snapshot_at` belongs to the cached routing snapshot and does not move while the routing table is unchanged, so two answers can carry the same `snapshot_at` and different counts; a rate computed from that pair is wrong by however long the table stood still. |
| `mode_selection.decisions` | array | One row per `(operation, mode, reason)` triple with a non-zero count, ordered deterministically. **One decision increments exactly one row**, so the counts sum to the number of send decisions — not to the number of facts that were true about them. |
| `mode_selection.decisions[].operation` | string | `delta` or `full_sync`. Two ladders, not one: the full-sync ladder has no v2 rung (there is no v2 full frame on the wire), so a `full_sync` row never reports `v2`. |
| `mode_selection.decisions[].mode` | string | `v1` / `v2` / `v3` / `divergence`. `divergence` is not a wire format: it records that the two capability views of one peer disagreed, which falls back to legacy AND marks the peer for re-sync. |
| `mode_selection.decisions[].reason` | string | Why that mode and not a higher one. `negotiated` — no downgrade, the highest this build can emit. `missing_mesh_routing_v1` / `_v2` / `_v3` / `missing_mesh_relay_v1` — the NEIGHBOUR did not advertise it: **the rollout signal**. `local_mesh_routing_v1_disabled` / `_v2` / `_v3` / `local_mesh_relay_v1_disabled` — **THIS node does not advertise it**, so the neighbour was never asked: read your own configuration, not the network. `no_wire_baseline_v2` / `_v3` — the neighbour is capable and OUR session has not put the required baseline on the wire yet: local state, NOT an old peer. `capability_divergence` — our two views of one peer disagreed. `unknown` — no capability snapshot existed at decision time (no live transport); a real code, never treated as benign. A peer missing several capabilities is attributed to ONE deterministic primary reason, checked v1 → generation → relay. |

**Fraction-degraded formula.** The denominator is EVERY decision of that operation in the period,
never the `negotiated` row alone — 80 downgrades against 20 clean decisions is 80%, and with a
total downgrade a `negotiated` denominator would divide by zero exactly when the metric is read:

```
total(O)         = Σ count over ALL rows with operation = O
peer_share(O)    = Σ count where reason ∈ {missing_mesh_routing_v1, _v2, _v3, missing_mesh_relay_v1} / total(O)
local_share(O)   = Σ count where reason ∈ {local_*_disabled, no_wire_baseline_v2, no_wire_baseline_v3} / total(O)
diverg_share(O)  = Σ count where reason = capability_divergence / total(O)
unknown_share(O) = Σ count where reason = unknown / total(O)
negotiated(O)    = Σ count where reason = negotiated / total(O)
```

The five shares sum to exactly 1 — a consequence of "one decision, one increment". `total(O) = 0`
means no such decision happened in the period: the share is **undefined**, and must not be shown as
zero. Each class calls for a different action: `peer_share` is the only one that says "wait for the
fleet"; `local_share` says "read your own configuration"; `diverg_share` is repaired by a re-sync;
a rising `unknown_share` means the telemetry stopped explaining the behaviour and is itself the
finding.

**A rate needs a valid PAIR of reads, and a pair has two admissibility conditions:** the interval
must be strictly positive (`read_at₂ > read_at₁` — the stamps are nanosecond-precise for exactly
this reason; second precision would hand the formula a zero denominator for every pair inside one
second), and both reads must carry the SAME `started_at`. A different `started_at` means the node
restarted between them: the counters reset, so the difference is negative or meaninglessly small and
the pair must be discarded rather than subtracted.

⚠️ **`peer_share` is NOT the fraction of the network that has not upgraded.** It is a fraction of
SEND DECISIONS, accumulated since process start: a neighbour we send to often outweighs a quiet one,
reconnects add decisions, a long-running node has accumulated more, and once every neighbour has
upgraded the old downgrades stay in the numerator forever. It also describes THIS node's neighbours,
never the network — local telemetry cannot prove a network-wide claim. For gates use: **counter
differences over a window** (`Δcount / Δread_at`) for "how much is happening now", the **fresh
`neighbours` census** for "who currently supports what", and neither of them for "what state the
whole network is in".
| `mode_selection.decisions[].count` | int | Decisions with this triple. |
| `session_outcomes` | object | **Capability-rollout telemetry.** How outbound session attempts ended. Cumulative; reset on process restart. One attempt = one outcome, recorded where the attempt ends, so a fallback ladder that connects on its third address is one success, not two failures and a success. |
| `session_outcomes.started_at` | string\|null | RFC 3339 start of the accumulation period. |
| `session_outcomes.read_at` | string\|null | RFC 3339 moment the counters were loaded. Same rule as `mode_selection.read_at`: the period is `started_at → read_at`, never `→ snapshot_at`. |
| `session_outcomes.attempts` | int | Completed outbound attempts. The denominator: without it a rise in failures cannot be told from a rise in traffic. `succeeded + errors_connect + errors_compat + errors_other == attempts`, always. |
| `session_outcomes.succeeded` | int | Attempts that produced a live session. |
| `session_outcomes.errors_connect` | int | Attempts that never established transport (refused, timeout, SOCKS5 failure). |
| `session_outcomes.errors_compat` | int | Attempts that reached the peer and were refused on protocol compatibility. **Split from `errors_connect` deliberately** — "could not reach them" and "reached them and could not agree" call for opposite actions, and one failure counter hides exactly the rollout signal. |
| `session_outcomes.errors_other` | int | Every other failure. Named rather than left implicit, so the four numbers sum to `attempts` and a gap is visible instead of silently absorbed. |
| `neighbours` | object | **Capability-rollout telemetry.** A GAUGE — a point-in-time census of LIVE neighbours by advertised capability, refreshed on the announce cadence. Not cumulative, and not an estimate of the network: a node sees its own neighbours and nothing else. |
| `neighbours.ready` | bool | `false` until the first refresh has completed. **Read this before the counts:** "the census has not run yet" and "the census ran and found nobody" are both all-zero, and they mean opposite things. |
| `neighbours.updated_at` | string\|null | RFC 3339 time the census was taken — the moment the numbers were true, which is not the moment the RPC answered. `null` while `ready=false`. |
| `neighbours.connections` | int | Every live neighbour connection, both directions, BEFORE any capability filter. Neighbours advertising nothing we recognise are counted here: they are what a rollout is waiting for. |
| `neighbours.peers` | int | Distinct identities behind those connections. **Both counts are published because they diverge exactly when it matters:** two sockets of one neighbour are two connections and one peer. |
| `neighbours.identity_unproven` | int | Connections whose remote identity is claimed but not proven to us. Only a secure session v2 proves an identity, in either direction. A legacy (v1) connection proves nothing attributable: on a session this node dialled the welcome address is a name the remote picked, and on an accepted one the `auth_session` signature can be relayed. An advertised capability there is a hint, never authority. |
| `neighbours.identity_unknown` | int | Live connections with no identity yet (handshake incomplete). Counted so the parts add up. |
| `neighbours.capabilities` | array | One row per capability this build knows, INCLUDING zero rows — early in a rollout the zero row is the interesting one. Keys are release constants, never strings taken from the wire. |
| `neighbours.capabilities[].capability` / `.connections` / `.peers` | string / int / int | Capability name, connections advertising it, distinct peers owning at least one such connection. |
| `neighbours.routing_v3_triplet` | object | Connections advertising the COMPLETE v3 triplet on that ONE connection. **Not derivable from three `capabilities` rows:** intersecting them would claim a combination no single connection offered — a peer whose two sockets advertise different halves supports the triplet on neither. |
| `transport_traffic` | object | **Transport bytes (metric 05).** Every byte this process read from or wrote to a peer socket — accepted connections, session dials and the one-shot recovery / notice dials; handshakes, heartbeats, retransmissions and relay/datagram frames included, because they all cross the socket. Measured at exactly one point (`netcore.MeteredConn`), so nothing is counted twice. Cumulative, in memory only, never reset by reading; not the same quantity as the per-peer totals of `fetch_network_stats`, which are attribution and can dip. Lock-free: the counters are atomics. |
| `transport_traffic.started_at` | string\|null | RFC 3339 (nanoseconds) start of the period — the node's start. **A different `started_at` between two answers means the process restarted and the counters began again from zero: discard the pair.** |
| `transport_traffic.read_at` | string\|null | RFC 3339 (nanoseconds) moment the counters were loaded. A rate is `Δbytes / Δread_at` over two readings by ONE sequential poller with the same `started_at` and `read_at₂ > read_at₁`; under that rule neither difference can be negative. |
| `transport_traffic.bytes_sent` | uint64 | Bytes written to peer sockets. |
| `transport_traffic.bytes_received` | uint64 | Bytes read from peer sockets. |
| `secure_sessions` | object | **The v2 downgrade-protection store** ([session_v2.md](../protocol/session_v2.md)). Read under the store's own leaf mutex; no domain mutex. |
| `secure_sessions.read_at` | string\|null | RFC 3339 (nanoseconds) moment the figures were read. |
| `secure_sessions.selected_allocations` | int | N-sel allocations, including unconfirmed metadata and an absent identity's C3 restoration reservation. |
| `secure_sessions.selected_confirmed` | int | Present Eligible N-sel entries whose exact metadata revision has a strict snapshot ACK in this process; ordinary flush/restart never grants ACK. |
| `secure_sessions.selected_capacity` | int | New N-sel allocation limit, 4096. |
| `secure_sessions.selected_over_capacity` | bool | Preserved earlier/preparation metadata exceeds the class bound; no new allocations. This state does not meet the bound or resource/readiness admission. |
| `secure_sessions.selected_accounting_available` | bool | Class accounting, including the pending recovery backup, was verifiable. False is unavailable evidence, not zero occupancy. |
| `secure_sessions.pinned_identities` | int | Identities pinned to v2. |
| `secure_sessions.pin_capacity` | int | The bound on pinned identities. |
| `secure_sessions.pin_store_full` | bool | `true` when no NEW identity can be pinned: a v2 session of an identity not pinned yet is then refused with `pin_store_full` (no v1 fallback in that attempt). Pinned identities keep being served; existing pins are never dropped to make room. |
| `secure_sessions.pin_refusals_pin_store_full` | uint64 | v2 sessions refused with `pin_store_full`, both directions, since the process started (in memory, reset on restart). |
| `secure_sessions.v1_refusals_identity_pinned` | uint64 | v1 sessions refused because the identity they name requires v2 — pinned, or holding a live v2 connection — since the process started (in memory, reset on restart). Counted at every check: on accept at the `hello` and again at `auth_session`, on dial at the `welcome` and again right after an outbound v1 session is registered. The `hello` and `welcome` refusals come before anything is signed for that identity; the two re-checks come after the v1 `auth_session` signature and close the session instead. |
| `secure_sessions.v1_refusals_endpoint_bound` | uint64 | v1 answers refused on dial because the endpoint that gave them is bound to v2 — a downgrade, not followed: the dial fails instead of falling back — since the process started (in memory, reset on restart). |
| `secure_sessions.store_unreadable` | bool | The store's content is not trusted: the file exists but could not be read, or the node refused to start over its pin store ([session_v2.md](../protocol/session_v2.md), "Refusal to start"). Every peer is treated as pinned, v1 is refused and nothing is written over the file. Since such a node does not start, a running node reports `false`; the field stays for the shape of the answer. |
| `secure_sessions.pin_store_unsafe` | bool | The location audit made when the store was loaded failed for the store or its marker: a file is a symlink or not owner-only, or a directory on the way to it may be written by someone other than the node's user or root, or the location could not be inspected ([session_v2.md](../protocol/session_v2.md)). Such a node refuses to start — the refusal names the path, the violation and the fix, to the process that starts the node, never over RPC — so a running node reports `false`; the field stays for the shape of the answer. |
| `secure_sessions.clock_jump_guarded` | bool | The terms of ordinary bindings run on the trusted time: the wall clock at the start plus the time since on a clock that keeps running through sleep (`CLOCK_BOOTTIME` on Linux and Android, `CLOCK_MONOTONIC` on darwin, `GetTickCount64` on Windows; [session_v2.md](../protocol/session_v2.md), "The clock of the terms"). `false` on a platform without such a clock: the wall clock is then taken as it is, and a step forward ends ordinary bindings early. |
| `secure_sessions.clock_jumps_detected` | uint64 | Times the wall clock was found more than one hour ahead of the trusted time — a forged NTP answer or an operator's step — each logged once as a `clock_jump_detected` warning. The excess was not counted toward any term. A wall clock that stays ahead is one jump; one that came back and jumps again is another. Since the process started (in memory, reset on restart); a step made before a restart is not seen. |
| `secure_sessions.clock_jump_active` | bool | The wall clock is more than one hour ahead of the trusted time right now, so the terms run on the trusted time instead. If it stays true long after start-up, the node most likely started on a wrong clock (no battery-backed clock, NTP not yet synchronised): everything it stamps lags by that error and may end early after the next restart — check the clock and restart once it is right ([session_v2.md](../protocol/session_v2.md), "The clock of the terms"). A clock since boot that stopped answering also keeps it true. |
| `secure_sessions.v2_tls_first_disabled` | bool | `false` on this build. |
| `secure_sessions.dials_opened_by_probe` | uint64 | `0` on this build. |
| `secure_sessions.v1_refusals_after_v2_welcome` | uint64 | `0` on this build. |
| `secure_sessions.v1_dials_held_by_refusal_backoff` | uint64 | Fall backs to v1 this node withheld after a v2 attempt answered with a v1 line, because an earlier v1 answer from the same address was refused (the two counters above) and the hold that follows such a refusal had not run out — 5 minutes, doubled per further refusal, at most 6 hours — since the process started (in memory, reset on restart). This hold withholds only the fall back to v1 and never delays a v2 attempt itself; the next v2 attempt is paced only by the address's v2 retry backoff (`dials_held_by_v2_retry_backoff` below). A refusal never lowers the address's score or puts it into the candidate cooldown. |
| `secure_sessions.dials_held_by_v2_retry_backoff` | uint64 | Dials refused before any socket because their address had to wait. Either its v2 retry backoff ran: after a v2 attempt there ended without v2 (the v1 answer was refused or its fall back held, the listener answered with TLS and the handshake then failed, another identity than the dial's proved itself, or the probe was answered by a node that speaks v2), the next dial waits 30 s, doubled per further such end, at most 30 min. Or its last v2 session was refused because this node's pin store is full (`pin_store_full`) and the store still has no room: that wait ends as soon as room frees, after 30 min at the latest, never doubled. The address is not a candidate meanwhile, and only a proven outbound v2 session to that address resets either. Pacing of the next v2 attempt, not the failure cooldown: score, failures and setup failures are untouched. Since the process started (in memory, reset on restart). |
| `secure_sessions.protected_bindings_contact` / `.protected_bindings_relation` | int | Protected endpoint bindings in the contact pool (K) and the relation pool (R). The pool is fixed when a binding is created or raised. |
| `secure_sessions.protected_capacity` | int | Bound on protected bindings of both pools together (32 768). |
| `secure_sessions.protected_reserve_contact` | int | Places of `protected_capacity` only the contact pool may take (8 192): the relation pool holds at most `protected_capacity − protected_reserve_contact`. |
| `secure_sessions.protected_per_identity_capacity` | int | Bound on the protected bindings one identity gives (4). |
| `secure_sessions.general_bindings` / `.general_capacity` | int | Ordinary bindings (30 days from the last v2 session) and their bound (16 384), apart from the protected ones. |
| `secure_sessions.protected_refusals_per_identity` / `.protected_refusals_pool_r_full` / `.protected_refusals_store_full` | uint64 | Protected bindings refused at a bound, by reason, once per binding, since the process started (in memory, reset on restart). A refusal for a new owner of an endpoint (`owner_changed`) is not a bound and is not counted here. Nothing existing is removed or lowered for a refusal; the endpoint may have got an ordinary binding instead. Each refusal is also logged as `protected_binding_limit_reached`. |
| `secure_sessions.general_creations_per_group_per_day` | int | The bound on NEW ordinary bindings one source group may create in any 24 hours (64). A source group is the IPv4 `/16` or IPv6 `/32` of the endpoint's address — for a name, of the address the dial reached — all of loopback as one group, `tor` for onion and `i2p` for i2p endpoints ([protocol/session_v2.md](../protocol/session_v2.md), "Endpoint keys and source groups"). |
| `secure_sessions.general_refusals_source_group_quota` | uint64 | New ordinary bindings refused because their source group created 64 in the last 24 hours, since the process started (in memory, reset on restart; the creations themselves are kept in the store file). The session stands on its identity pin; existing bindings of the group are renewed and change owner as before. The first refusal in a group is logged as `endpoint_binding_refused_source_group_quota`. |
| `secure_sessions.endpoint_bindings_skipped_not_canonical` | uint64 | Proven outbound v2 sessions whose dialled address has no canonical form — a numeric name such as `127.1` or `2130706433`, a non-ASCII name, an onion subdomain or v2 name, a host over 253 bytes — so their endpoint got no binding, since the process started (in memory). The identity was pinned and the session stood. Each is logged as `endpoint_binding_skipped_not_canonical`. |
| `secure_sessions.non_canonical_bindings` | int | Bindings read from the store file under an address with no canonical form — written by an earlier build under the raw address it dialled — kept as they were for comparison with that exact address only: never renewed, raised or created again; protected ones count against the protected bounds and never expire, ordinary ones count against the ordinary bound and expire 30 days after their last v2. |
| `session_kinds` | object | **Sessions by kind** ([session_v2.md](../protocol/session_v2.md), "Measuring the legacy share"). How many sessions this node authenticated as secure sessions v2 and how many as legacy v1, per direction, and how many of them had a peer announcing a protocol version below 31 — the figures the switch-off of the legacy path is decided by. A session is counted once: on accept when the v2 `session_proof` or the v1 `auth_session` verifies; on dial when the ConnectionManager session is published — after its setup succeeded and the pin let it through, so a dialled session whose setup failed, whose slot was evicted during the setup, or that the pin refused is not counted. The dialling side counts its ConnectionManager peer sessions only, not the one-shot recovery and notice dials; a listener cannot tell such a dial from a session and counts it as inbound. Cumulative, in memory only, never reset by reading. Lock-free: the counters are atomics. Each count is this node's own sample, not an estimate of the network. **The cumulative counts count sessions, not peers, and are gameable:** one peer opening many sessions runs them up. The switch-off decision weighs `legacy_at_claimed_v2`, the distinct-identity `live` gauge below, and out-of-band release-adoption data — never the cumulative counts alone. |
| `session_kinds.started_at` | string\|null | RFC 3339 (nanoseconds) start of the period — the node's start. A different `started_at` between two answers means the process restarted: discard the pair. |
| `session_kinds.read_at` | string\|null | RFC 3339 (nanoseconds) moment the counters were loaded. The sessions authenticated between two readings with the same `started_at` are the differences of the counts. |
| `session_kinds.inbound_v2` / `.inbound_legacy` | uint64 | Accepted sessions authenticated over v2 / over v1. |
| `session_kinds.outbound_v2` / `.outbound_legacy` | uint64 | Published dialled peer sessions proven over v2 / authenticated over v1. A v1 session that followed a v2 attempt answered by an old node is one legacy session. |
| `session_kinds.hellos_below_secure_version` | uint64 | Accepted sessions whose `hello` announced a protocol version below 31. |
| `session_kinds.welcomes_below_secure_version` | uint64 | Dialled peer sessions whose `welcome` announced a protocol version below 31. The version in a v1 `hello` or `welcome` is not signed: both counters say what peers claim, and a legacy session with a peer claiming 31 is counted as legacy but not here. |
| `session_kinds.legacy_at_claimed_v2` | uint64 | Legacy sessions, either direction, whose peer ANNOUNCED a version at or above 31 — reached over v1 while claiming v2. A secure handshake was expected and did not happen: DPI stripping the ALPN `corsa/2`, or a man in the middle. These are what raising the minimum would cut off despite the claim. A claim, not proof, so it over-counts rather than under-counts. |
| `session_kinds.live` | object | Point-in-time gauge of the sessions live now, by kind and direction, built by a background walk on the announce cadence and published whole. It resists the inflation the cumulative counts allow: a peer that opens and drops sessions holds no more live sessions than it has connections. |
| `session_kinds.live.ready` | bool | `false` until the first walk; tells "not measured yet" from "measured, no sessions". |
| `session_kinds.live.updated_at` | string\|null | RFC 3339 (nanoseconds) of the last walk. |
| `session_kinds.live.inbound_v2` / `.inbound_legacy` / `.outbound_v2` / `.outbound_legacy` | object | `{"sessions", "identities"}`: live sessions in the bucket and the DISTINCT identities behind them. `identities` never exceeds `sessions` (and so is bounded by the connection count) — two sessions to one peer are two sessions and one identity. This is the reading to weigh for the switch-off. |
| `listener_refusals` | object | **Connections the listener refused before any session existed** ([session_v2.md](../protocol/session_v2.md), "Listener refusals"), by the bound that refused them. Every such refusal is answered with the TLS refusal alert, not a silent close, unless every alert sender was busy. Cumulative, in memory only, never reset by reading. Lock-free: the counters are atomics. Absent on a node from before this section: "metric unavailable", not zero. |
| `listener_refusals.started_at` | string\|null | RFC 3339 (nanoseconds) start of the period — the node's start. A different `started_at` between two answers means the process restarted: discard the pair. |
| `listener_refusals.read_at` | string\|null | RFC 3339 (nanoseconds) moment the counters were loaded. |
| `listener_refusals.connection_rate` | uint64 | Connections from an external source over the per-IP connection rate (10 per 10 s). |
| `listener_refusals.connections_per_ip` | uint64 | Connections from an external source over the per-IP cap on simultaneous connections (8). |
| `listener_refusals.connection_budget` | uint64 | Connections the shared connection budget had no room for at accept: its inbound limit, total ceiling or outbound reserve. |
| `listener_refusals.blacklisted` | uint64 | Connections from a blacklisted external IP. A loopback source is never blacklisted. |
| `listener_refusals.inbound_limit` | uint64 | Connections refused at registration by the inbound limit. The budget above holds the same bound from accept on, so this one stays at zero unless the two disagree. |
| `listener_refusals.handshakes_node_limit` | uint64 | Inbound v2 handshakes refused, once their ClientHello record was whole, because the node already ran 64. |
| `listener_refusals.handshakes_ip_limit` | uint64 | Inbound v2 handshakes refused at their first byte because their external source — an IPv4 address, or the /64 of an IPv6 one — already ran 4. |
| `listener_refusals.handshakes_loopback_limit` | uint64 | Inbound v2 handshakes from a loopback source (the onion entry) refused because loopback sources already held their 16 of the node's 64. |
| `listener_refusals.loopback_connection_rate` | uint64 | Loopback connections over the loopback class's rate of new connections (100 in any 10 s). |
| `listener_refusals.loopback_active_limit` | uint64 | Loopback connections over the loopback class's bound on connections held at once (64, or a quarter of a configured inbound capacity, at least 8). |
| `listener_refusals.closed_without_alert` | uint64 | Refusals closed at once without the alert because all 256 alert senders were busy, or the source's 8 of them were. Part of the counts above, not in addition to them. A steady rise means a flood larger than the pool; the refusals themselves still happen. |
| `loopback_inbound` | object | **The loopback inbound class** ([network_security.md](../protocol/network_security.md), §1a): every loopback source — the onion entry, and any local process — admitted by budgets of the whole class instead of the per-IP bounds, never banned by its IP. Counters cumulative since `started_at`, in memory only, never reset by reading; `active` and `handshakes_in_flight` are gauges. Lock-free: atomics only. The bounds are chosen, not measured: to be checked by measurement before release. Absent on a node from before this section: "metric unavailable", not zero. |
| `loopback_inbound.started_at` | string\|null | RFC 3339 (nanoseconds) start of the period — the node's start. |
| `loopback_inbound.read_at` | string\|null | RFC 3339 (nanoseconds) moment the counters were loaded. |
| `loopback_inbound.classified_by` | string | What the class is read from. Always `source_address`: the node has a single listener, so a local process falls into the class as the Tor daemon does. |
| `loopback_inbound.enforced` | bool | `false` on a node whose per-IP limits are switched off (a test or load-stand node): the class then counts but refuses nothing, and a banned identity is not refused. |
| `loopback_inbound.max_active` | int | Bound on loopback connections held at once, v2 and legacy together. |
| `loopback_inbound.max_new_per_window` | int | Bound on loopback connections admitted within any window (sliding). |
| `loopback_inbound.window_seconds` | int | The window of `max_new_per_window`. |
| `loopback_inbound.max_handshakes` | int | Bound on loopback v2 handshakes in flight past their ClientHello record — the class's share of the node's 64. |
| `loopback_inbound.active` | int | Loopback connections held now. |
| `loopback_inbound.handshakes_in_flight` | int | Loopback v2 handshakes past their ClientHello record now. |
| `loopback_inbound.admitted` | uint64 | Loopback connections admitted. |
| `loopback_inbound.identities_scored` | int | Identities proven by a loopback v2 session with a penalty score now (at most 4 096). |
| `loopback_inbound.identities_banned` | int | How many of them are banned, as of the last charge or sweep. |
| `loopback_inbound.refusals.connection_rate` | uint64 | Loopback connections over `max_new_per_window`. |
| `loopback_inbound.refusals.active_limit` | uint64 | Loopback connections over `max_active`. |
| `loopback_inbound.refusals.connection_budget` | uint64 | Loopback connections the node's shared connection budget had no room for. |
| `loopback_inbound.refusals.inbound_limit` | uint64 | Loopback connections refused at registration by the inbound limit. |
| `loopback_inbound.refusals.handshakes_loopback_limit` | uint64 | Loopback v2 handshakes over `max_handshakes`. |
| `loopback_inbound.refusals.handshakes_node_limit` | uint64 | Loopback v2 handshakes over the node's own bound of 64. |
| `loopback_inbound.refusals.violations_closed` | uint64 | Loopback connections closed for a violation before any v2 proof — legacy connections; the identity they claim is never charged. Also a v2 session whose charge the store, full of banned identities, could not record. |
| `loopback_inbound.refusals.identity_banned` | uint64 | Loopback v2 sessions closed for the identity they proved: any session of a banned identity that committed a violation, and every later one of a banned identity at its proof. |

### fetchRouteLookup

Lookup routes for a specific destination identity. Returns routes ranked by the same Phase 2 `CompositeScore` that the relay path uses through `routing.Table.Lookup` (hops + source-trust bonus + RTT bonus + health penalty). The handler reads route entries from the cached `routing.Snapshot` (lock-free atomic-pointer load), but the per-(Identity, Uplink) `RouteHealthState` tiers come from `RoutingProvider.HealthSnapshot()` per request — a brief `routing.Table.t.mu.RLock` plus a copy, skipped on a lookup miss. The cached `Snapshot.Health` carries only the routing-relevant `{Dead ∪ cooled}` subset (see "Snapshot freshness" below), and CompositeScore needs the full `Good/Questionable/Bad` tiers, so this command is NOT a pure lock-free hot read on a hit. `HealthDead` claims are filtered (matching `Lookup`'s contract); `RouteSourceDirect` claims are exempt from the Dead filter and ranked with a `Bad`-equivalent penalty so they stay selectable as last resort, mirroring local relay-path behaviour. See `docs/protocol/route_health.md` for the full scoring formula.

```bash
corsa-cli fetchRouteLookup <identity>
```

Response:
```json
{
  "identity": "abc123...",
  "routes": [
    {
      "origin": "def456...",
      "next_hop": "abc123...",
      "hops": 1,
      "seq_no": 5,
      "source": "direct",
      "ttl_seconds": 98.5
    },
    {
      "origin": "ghi789...",
      "next_hop": "ghi789...",
      "hops": 2,
      "seq_no": 3,
      "source": "announcement",
      "ttl_seconds": 45.2
    }
  ],
  "count": 2,
  "snapshot_at": "2026-04-01T12:00:00Z"
}
```

| Field | Type | Description |
|---|---|---|
| `identity` | string | Queried destination identity |
| `routes` | array | Routes ranked descending by Phase 2 `CompositeScore` (the same ranking `routing.Table.Lookup` applies on the relay path). `HealthDead` transit claims are filtered out; `RouteSourceDirect` claims are exempt from that filter and ranked with a `Bad`-equivalent penalty. Black-hole cooled-down pairs (`cooldown_until` in the future) are also filtered out, with NO Direct exemption — matching `Table.Lookup`. See `docs/protocol/route_health.md`. Tie-break: `origin` asc, `next_hop` asc, `seq_no` desc — deterministic for diffing across requests. |
| `routes[].origin` | string | Peer that originated this route |
| `routes[].next_hop` | string | Peer to forward through |
| `routes[].hops` | int | Distance to destination |
| `routes[].seq_no` | int | Sequence number |
| `routes[].source` | string | `"local"`, `"direct"`, `"hop_ack"`, or `"announcement"` |
| `routes[].ttl_seconds` | float | Remaining TTL (relative to `snapshot_at`); 0 for local self-route |
| `count` | int | Number of routes found |
| `snapshot_at` | string | ISO 8601 timestamp when snapshot was taken |

When the queried identity matches the node's own identity, a synthetic local route (`source: "local"`, `hops: 0`) is always present. Returns `count: 0` and empty `routes` array if the identity is unknown or has no active routes. Returns 400 if `identity` argument is missing or malformed (must be 40-char lowercase hex).

### fetchRouteHealth

Returns the Phase 2 per-`(Identity, Uplink)` route health snapshot:
health state, RTT EWMA estimate, hop-ack/probe timestamps, and
the probe-failure counter. The handler is a pure read — it does
NOT trigger probe sends or any other side effect. Probes run on
their own ticker (`HealthProbeInterval`, see
`docs/protocol/route_health.md`).

```bash
corsa-cli fetchRouteHealth
```

Response:
```json
{
  "states": [
    {
      "identity":       "abc123...",
      "uplink":         "def456...",
      "health":         "good",
      "rtt_ms":         45,
      "last_hop_ack":   "2026-05-23T11:59:30Z",
      "last_probe":     "2026-05-23T11:59:00Z",
      "probe_failures": 0,
      "transition_at":  "2026-05-23T11:55:00Z"
    }
  ],
  "count":       1,
  "snapshot_at": "2026-05-23T12:00:00Z"
}
```

| Field | Type | Description |
|---|---|---|
| `states` | array | Health states keyed by `(identity, uplink)`. Sorted ascending by `(identity, uplink)`. |
| `states[].identity` | string | Destination identity of the tracked route. |
| `states[].uplink` | string | Direct-peer identity through which the route is tracked. |
| `states[].health` | string | One of `"good"`, `"questionable"`, `"bad"`, `"dead"`. See `docs/protocol/route_health.md` for the state machine. |
| `states[].rtt_ms` | int | EWMA RTT estimate in milliseconds. `0` when no sample has been taken yet. |
| `states[].last_hop_ack` | string | Optional. RFC 3339 timestamp of the last `relay_hop_ack` or `route_probe_ack_v1(reachable=true)` for this pair. Omitted when the pair has never been confirmed. |
| `states[].last_probe` | string | Optional. RFC 3339 timestamp of the last probe OBSERVATION for this pair — either an ack arrival (`applyProbeAck`) or a probe-failure tick (`applyProbeFailure`, fired by the timeout watcher when no ack arrived within `HealthProbeTimeout`). Omitted when no probe has been observed yet. NOTE: the send timestamp is NOT exposed here — it lives only in the in-process outstanding-probe registry (`probeRegistry.outstandingProbe.SentAt`) and never reaches `RouteHealthState`. A probe that is in flight (sent, no ack/timeout yet) therefore appears the same in `last_probe` as a pair that has not been probed at all; operators distinguishing "in-flight" from "cold" need to read `probe_failures` and `last_hop_ack` in conjunction. |
| `states[].probe_failures` | int | Consecutive probe-failure counter. Reset to zero on any successful confirmation; crossing `HealthProbeFailureThreshold` (3) forces `Bad`. |
| `states[].transition_at` | string | Optional RFC 3339 timestamp of the most recent state transition. Useful for "transitioned N seconds ago" dashboards. |
| `count` | int | Number of tracked pairs. |
| `snapshot_at` | string | RFC 3339 timestamp when the snapshot was assembled. |

Returns `count: 0` and an empty `states` array when no health
entries are tracked yet (cold-start, no traffic).

`fetchRouteHealth` is independent of the routing snapshot
discussed in **Snapshot freshness** below — health state has its
own data path through `routing.Table.HealthSnapshot()`, which
takes a read-lock on `t.mu` and returns a deep-copied slice. The
handler is invoked synchronously and the snapshot reflects the
live table state at the moment of the RPC call.

### fetchRouteReputation

```
corsa-cli fetchRouteReputation
```

Phase 3 PR 12.7 — per-`(Identity, Uplink)` hop-ack reputation
snapshot. Returns the same per-pair shape as `fetchRouteHealth`
(by design — a UI can join the two by `(identity, uplink)`
without reshaping), restricted to the reputation fields the
Phase 3 plan adds (`HopAckAttempts`, `HopAckSuccesses`,
`ReliabilityScore`, `ConsecutiveFailures`, `CooldownUntil`).
Wire-protocol contract — `docs/cluster-mesh/phase-3-multipath-reputation.md`
§4.7.

```json
{
  "states": [
    {
      "identity":             "<dest-fp>",
      "uplink":               "<peer-fp>",
      "hop_ack_attempts":     42,
      "hop_ack_successes":    37,
      "reliability_score":    0.88,
      "consecutive_failures": 1,
      "cooldown_until":       "2026-05-23T12:05:00Z"
    },
    ...
  ],
  "count":       N,
  "snapshot_at": "<RFC3339>"
}
```

Field semantics:

- `hop_ack_attempts` / `hop_ack_successes` — raw counters since
  the pair was first observed. Together they yield the long-run
  success ratio; the EWMA-smoothed instantaneous view that
  `CompositeScore` actually consumes is `reliability_score`.
- `reliability_score` — float in `[0, 1]`. Below
  `ReliabilityWarmupSamples=3` attempts the score is reported
  verbatim but `CompositeScore` ignores it.
- `consecutive_failures` — current streak; resets to zero on any
  organic success.
- `cooldown_until` — RFC3339 deadline of an armed black-hole
  cooldown. **Emitted ONLY when armed** (the zero-time
  placeholder is omitted so consumers can rely on "key present"
  ⇔ "cooldown armed"). The arm fires after
  `BlackHoleThreshold=5` consecutive failures; it auto-clears
  once the `BlackHoleCooldown=2min` window elapses via
  `Table.TickHealth.applyCooldownExpiryLocked`, or earlier on an
  organic hop-ack success.
- `count` — total number of tracked pairs (matches `len(states)`).
- `snapshot_at` — RFC3339 timestamp when the handler built the
  response. Same field shape as `fetchRouteHealth`.

States are sorted ascending by `(identity, uplink)` for
deterministic ordering — matches `fetchRouteHealth`'s sort so
joining the two surfaces is just a lockstep iteration.

Returns `count: 0` and an empty `states` array when no
reputation entries are tracked yet (cold-start, no traffic).

**Pure read invariant.** The handler MUST NOT trigger any side
effect — no probe send, no digest emit, no `MarkHopFailure`, no
reputation mutation. Reputation is local-only state (Phase 3
zero-trust budget): observers see a point-in-time view, never a
re-emission. The "force a probe" capability deliberately does
not exist on any transport path; UI aggregation (ranked top-N
reputable uplinks, success-rate histograms) lives on top of this
raw snapshot, never aliased under the `fetchRouteReputation` name.

`fetchRouteReputation` shares the same lock-and-copy contract as
`fetchRouteHealth` — `routing.Table.ReputationSnapshot()` takes
`t.mu.RLock` and returns a deep-copied slice. No
`atomic.Pointer` cache today; promotion is reserved for
telemetry-driven tuning if the read path ever becomes hot enough
to conflict with the writer workload.

### Snapshot freshness

`fetchRouteTable`, `fetchRouteSummary` and `fetchRouteLookup` all read the cached routing snapshot maintained by the node's hot-reads refresher (the same infrastructure that backs `fetch_network_stats`, `fetch_peer_health`, `get_peers` and the ConnectionManager slots view). The snapshot is rebuilt by a background goroutine when the routing table is dirty (i.e. some writer accepted a real mutation since the previous publish); idle ticks skip the rebuild.

One caveat specific to `fetchRouteLookup`: the cached snapshot's `Health` field was narrowed to the routing-relevant `{Dead ∪ cooled}` subset (to stop the publisher deep-copying the whole health set every rebuild), but `fetchRouteLookup`'s CompositeScore ranking needs every pair's `Good/Questionable/Bad` tier. It therefore reads the full health set via `RoutingProvider.HealthSnapshot()` per request — a brief `routing.Table.t.mu.RLock` plus a copy, skipped entirely on a lookup miss (target has no live route). So unlike the other two commands, `fetchRouteLookup` is not a pure lock-free read on a hit, and its route data and health tiers may be skewed by up to one snapshot interval (harmless for a reported ranking).

Two staleness bounds apply:

- **Structural changes** (route accepted, withdrawn, replaced; direct peer added/removed; flap burst arming hold-down; flap-state cleanup after a writer touched the table) are visible to RPC readers within `routingSnapshotMinInterval` (1 s — the coalescing floor that throttles the 500 ms refresher) plus the next refresh tick that crosses that floor (~500 ms) plus the time the publisher needs to acquire `routing.Table.t.mu` (an exclusive `Lock` for the `SnapshotIncremental` build) — on the order of 1–1.5 s. This is the bound that matters for UI dashboards reacting to topology changes.
- **Time-derived state** (`expired`, `ttl_seconds`, `flap_state[].in_hold_down`) is bounded loosely. The dirty-flag publisher only republishes when a writer touches the table, but the wall-clock timestamps that drive these fields advance without writer events:
  - A finite-TTL route quietly elapses — no writer until `TickTTL` (every 10 s) rewrites the entry. `expired` and `ttl_seconds` therefore stay at the snapshot's own `snapshot_at`-based view until `TickTTL` republishes; worst-case lag for "route aged out" equals `TickTTL` interval (≈10 s) plus the structural publish bound (`TickTTL`'s dirty mark still passes the `routingSnapshotMinInterval` floor + a refresh tick, ~1–1.5 s), i.e. ≈11–11.5 s.
  - `flap_state[].in_hold_down` flips from `true` to `false` when `holdDownUntil` elapses — also not a writer event. `TickTTL` clears the deadline and marks the table dirty so the next refresh publishes `in_hold_down=false`. Worst-case lag for hold-down expiry is therefore `TickTTL` interval (≈10 s) + the structural publish bound (~1–1.5 s), i.e. ≈11–11.5 s. Hold-down arming is a writer event (the disconnect that crossed the flap threshold) and is reflected within the structural bound (~1–1.5 s). The snapshot also normalizes `flap_state[].hold_down_until` to absent whenever `in_hold_down=false`, so consumers never observe a past-timestamp deadline paired with `in_hold_down=false`.

  Code that must observe finite-TTL expiry or hold-down expiry promptly should evaluate `ExpiresAt`/`HoldDownUntil` against `time.Now()` directly rather than rely on the cached fields, or call `routing.Table.Lookup(peer)` (per-destination, O(K)) / `routing.Table.Snapshot()` (full table) for a strictly fresh view.

Other consequences:

- The routing read path takes no routing-table mutex — with one exception: `fetchRouteLookup` additionally calls `RoutingProvider.HealthSnapshot()` per request (a brief `t.mu.RLock` + copy, gated on the target having a live route), because the cached `Snapshot.Health` was narrowed to the `{Dead ∪ cooled}` subset and its CompositeScore ranking needs the full tiers. For `fetchRouteTable`/`fetchRouteSummary` (and for `fetchRouteLookup` on a miss) a writer storm on the routing table (announce loop convergence, mass disconnect, hop_ack burst) does not block the RPC; a `fetchRouteLookup` hit can be briefly delayed by a routing-table writer.
- `snapshot_at` is the timestamp at which the cached snapshot was rebuilt, not the timestamp of the RPC call. Two RPCs issued within one refresh interval may report the same `snapshot_at`.
- Time-derived fields stay self-consistent within a single RPC response — every entry in one response is evaluated against the same `snapshot_at`.
- Code that needs strictly fresh state must read the routing table directly inside the node process; this path is not exposed over RPC. File-transfer reachability probes (`file_integration.isPeerReachable`), the locally-originated file send (`filerouter.Router.SendFileCommand` via `RouterConfig.RouteLookup`), and the diagnostic surface (`filerouter.Router.ExplainRoute`, also via `RouteLookup`) all call `routing.Table.Lookup(peer)` for an O(K) per-destination read so a route accepted moments before the call is visible immediately; integration tests that need the full picture call `routing.Table.Snapshot()` directly. The transit forwarding path inside `HandleInbound` keeps using the cached snapshot — an in-flight frame already carries its own metadata and a ~1–1.5 s delay there (the routing snapshot's coalescing floor plus a refresh tick) is harmless.

**Caveat — `fetchRouteTable` next-hop enrichment.** The `next_hop.address` and `next_hop.network` fields are not part of the routing snapshot. They are resolved per unique next-hop identity through `RoutingProvider.PeerTransport`, which currently takes `s.peerMu.RLock`. A peer-domain writer storm can therefore still delay `fetchRouteTable` even though its routing-table snapshot read is lock-free. This `PeerTransport` caveat does not apply to `fetchRouteSummary` or `fetchRouteLookup` — neither emits live transport metadata. (`fetchRouteLookup` does take a routing-table `t.mu.RLock` of its own, but for a different reason — the per-request `HealthSnapshot()` read described under "Snapshot freshness" above, not `PeerTransport`.) Migrating `PeerTransport` onto a cached peer-transport snapshot is tracked separately and is out of scope for the routing-snapshot phase.

### Availability

All routing commands require `RoutingProvider`. When the provider is nil (e.g., node without routing table), commands return 503 and are hidden from `help` output.

---

## Русский

### getDHTStats

Выполните `corsa-cli getDHTStats` или введите `getDHTStats` в консоли Desktop.
Команда без параметров читает локальные данные, не отправляет запросов в сеть
и не раскрывает идентификаторы пиров. Счётчики обнуляются при перезапуске узла.

| Поля | Что показывают |
|---|---|
| `role` | Полный узел использует `xor`. Клиенты, включая Android, используют `light`, не пересылают чужой трафик DHT и не входят в `xor_neighbors`. |
| `started_at`, `read_at` | Время запуска и чтения в UTC. Сравнивайте показания с одинаковым временем запуска. |
| `xor_neighbors` | Число уникальных подключённых пиров с подписанными признаками responder и `overlay_xor_relay_v1`. Сосед может быть занят или не иметь пути до цели. |
| `lookup_successes`, `lookup_failures` | Завершённые локальные поиски FIND_NODE, включая проверки статуса и служебные сообщения. Успех требует проверенной подписи цели. Две попытки считаются одним поиском. Отсутствие соседей, исчерпание лимита и таймаут считаются неудачами. Чужие запросы исключены. |
| `average_lookup_ms` | Среднее время всех завершённых локальных поисков в миллисекундах. До первого результата равно нулю. |
| `mesh_fallbacks` | Число попыток отправки личных сообщений через mesh после тайм-аута FIND_NODE. Запросы ключей, служебные и файловые команды не учитываются. |
| `delivered_dht`, `delivered_mesh`, `delivered_unknown` | Исходящие сообщения, для которых квитанция delivered или seen завершила повторы. Каждое учитывается один раз. Если использованы разные пути, результат записи неопределён или отправка не наблюдалась, путь неизвестен. Сюда входят сообщения, которые могли уйти до перезапуска, даже при успешном повторе через D4. Mesh включает и обычные отправки. |
| `delivered_datagram` | Сообщения, подтверждённые после передачи только датаграммой. Квитанция может прийти другим путём. Счётчик не входит в расчёт доли D4 относительно mesh. |
| `dht_delivery_share` | Доля от 0 до 1 по формуле `delivered_dht / (delivered_dht + delivered_mesh)`. При отсутствии доставок с известным путём равна нулю. |
| `bytes_sent`, `bytes_received` | Байты кадров DHT с переводами строк, включая поиск, обмен соседями, зашифрованные каналы и транзит. Учитываются фактические записи и распознанные входящие строки до проверки на узлах с активной ролью. Накладные расходы внешнего TLS и сокета исключены. |
| `route_entries`, `active_route_entries` | Все и активные записи последнего опубликованного снимка таблицы mesh, как в `fetchRouteSummary`. XOR-соседи выбираются из живых сессий. |

Для расчёта скорости разделите разницу показаний в байтах на число секунд.
Для доли доставок за интервал подставьте в формулу прирост обоих счётчиков.
Квитанция подтверждает сообщение, по ней нельзя установить путь каждого повтора.

### fetchRouteTable

Полный снапшот таблицы маршрутизации. Возвращает каждую запись (активную, отозванную, истёкшую) с подробными метаданными.

```bash
corsa-cli fetchRouteTable
```

Ответ:
```json
{
  "routes": [
    {
      "identity": "abc123...",
      "origin": "def456...",
      "next_hop": {
        "identity": "abc123...",
        "address": "65.108.204.190:64646",
        "network": "ipv4"
      },
      "hops": 1,
      "seq_no": 5,
      "source": "direct",
      "withdrawn": false,
      "expired": false,
      "ttl_seconds": 98.5
    }
  ],
  "total": 3,
  "active": 2,
  "snapshot_at": "2026-04-01T12:00:00Z"
}
```

| Поле | Тип | Описание |
|---|---|---|
| `routes` | array | Все записи маршрутов в таблице |
| `routes[].identity` | string | Ed25519 fingerprint целевого peer'a |
| `routes[].origin` | string | Peer, изначально объявивший этот маршрут |
| `routes[].next_hop` | object | Прямой сосед для пересылки пакетов |
| `routes[].next_hop.identity` | string | Ed25519 fingerprint next-hop peer'a |
| `routes[].next_hop.address` | string | Живой транспортный адрес, best-effort (отсутствует если peer отключён) |
| `routes[].next_hop.network` | string | Живой тип сети: `"ipv4"`, `"ipv6"`, `"torv3"` и т.д., best-effort (отсутствует если отключён) |
| `routes[].hops` | int | Расстояние до цели (1=прямой, 16=отозван) |
| `routes[].seq_no` | int | Монотонный sequence number, привязанный к origin |
| `routes[].source` | string | Как маршрут был получен: `"direct"`, `"hop_ack"`, `"announcement"` |
| `routes[].withdrawn` | bool | True если hops >= 16 |
| `routes[].expired` | bool | True если TTL истёк (относительно `snapshot_at`) |
| `routes[].ttl_seconds` | float | Оставшееся время жизни в секундах (относительно `snapshot_at`) |
| `total` | int | Общее количество записей (включая отозванные/истёкшие) |
| `active` | int | Количество не-отозванных, не-истёкших записей |
| `snapshot_at` | string | ISO 8601 timestamp момента снапшота |

Все зависящие от времени поля (`expired`, `ttl_seconds`, количество доступных) вычисляются относительно `snapshot_at`, а не текущего времени, обеспечивая внутренне согласованные ответы. Маршруты сортируются детерминированно по (identity, origin, next_hop.identity, source).

**Примечание о `next_hop.address` / `next_hop.network`:** эти поля отражают *живое* транспортное состояние peer'a, запрашиваемое после снапшота маршрутизации. Это best-effort метаданные — peer может отключиться между снапшотом и запросом транспорта. Поля маршрутизации (`identity`, `hops`, `seq_no`, `source`, `withdrawn`, `expired`, `ttl_seconds`) полностью атомарны в рамках `snapshot_at`.

### fetchRouteSummary

Компактный обзор таблицы маршрутизации для дашбордов и мониторинга.

```bash
corsa-cli fetchRouteSummary
```

Ответ:
```json
{
  "snapshot_at": "2026-04-01T12:00:00Z",
  "total_entries": 5,
  "active_entries": 3,
  "withdrawn_entries": 2,
  "reachable_identities": 3,
  "direct_peers": 2,
  "flap_state": [
    {
      "peer_identity": "abc123...",
      "recent_withdrawals": 4,
      "in_hold_down": true,
      "hold_down_until": "2026-04-01T12:01:30Z"
    }
  ],
  "cap_admission": {
    "accepted": 1247,
    "accepted_replaced": 18,
    "rejected_full": 4,
    "rejected_all_protected": 0,
    "seqno_flap_holdowns": 0,
    "fast_invalidations": 0,
    "bad_hops_holdowns": 0
  },
  "mode_selection": {
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512837401Z",
    "decisions": [
      {"operation": "delta", "mode": "v3", "reason": "negotiated", "count": 812},
      {"operation": "delta", "mode": "v1", "reason": "missing_mesh_routing_v2", "count": 47},
      {"operation": "full_sync", "mode": "v1", "reason": "missing_mesh_routing_v3", "count": 9}
    ]
  },
  "session_outcomes": {
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512837401Z",
    "attempts": 61,
    "succeeded": 54,
    "errors_connect": 5,
    "errors_compat": 2,
    "errors_other": 0
  },
  "neighbours": {
    "ready": true,
    "updated_at": "2026-09-06T09:31:12Z",
    "connections": 9,
    "peers": 8,
    "identity_unproven": 6,
    "identity_unknown": 0,
    "capabilities": [
      {"capability": "mesh_routing_v1", "connections": 9, "peers": 8},
      {"capability": "mesh_routing_v3", "connections": 6, "peers": 5}
    ],
    "routing_v3_triplet": {"capability": "mesh_routing_v3", "connections": 6, "peers": 5}
  },
  "transport_traffic": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512901233Z",
    "bytes_sent": 48211934,
    "bytes_received": 51027716
  },
  "secure_sessions": {
    "read_at": "2026-09-06T09:31:44.512903117Z",
    "pinned_identities": 812,
    "pin_capacity": 20000,
    "pin_store_full": false,
    "pin_refusals_pin_store_full": 0,
    "v1_refusals_identity_pinned": 0,
    "v1_refusals_endpoint_bound": 0,
    "v1_dials_held_by_refusal_backoff": 0,
    "dials_held_by_v2_retry_backoff": 0,
    "protected_bindings_contact": 37,
    "protected_bindings_relation": 0,
    "protected_capacity": 32768,
    "protected_reserve_contact": 8192,
    "protected_per_identity_capacity": 4,
    "general_bindings": 412,
    "general_capacity": 16384,
    "protected_refusals_per_identity": 0,
    "protected_refusals_pool_r_full": 0,
    "protected_refusals_store_full": 0,
    "general_creations_per_group_per_day": 64,
    "general_refusals_source_group_quota": 0,
    "endpoint_bindings_skipped_not_canonical": 0,
    "non_canonical_bindings": 0,
    "store_unreadable": false,
    "pin_store_unsafe": false,
    "clock_jump_guarded": true,
    "clock_jumps_detected": 0,
    "clock_jump_active": false,
    "v2_tls_first_disabled": false,
    "dials_opened_by_probe": 0,
    "v1_refusals_after_v2_welcome": 0
  },
  "session_kinds": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512904002Z",
    "inbound_v2": 31,
    "inbound_legacy": 9,
    "outbound_v2": 27,
    "outbound_legacy": 6,
    "hellos_below_secure_version": 8,
    "welcomes_below_secure_version": 6,
    "legacy_at_claimed_v2": 2,
    "live": {
      "ready": true,
      "updated_at": "2026-09-06T09:31:40.004002001Z",
      "inbound_v2": {"sessions": 5, "identities": 5},
      "inbound_legacy": {"sessions": 2, "identities": 2},
      "outbound_v2": {"sessions": 4, "identities": 4},
      "outbound_legacy": {"sessions": 1, "identities": 1}
    }
  },
  "listener_refusals": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512905117Z",
    "connection_rate": 41,
    "connections_per_ip": 12,
    "connection_budget": 0,
    "blacklisted": 3,
    "inbound_limit": 0,
    "handshakes_node_limit": 0,
    "handshakes_ip_limit": 2,
    "handshakes_loopback_limit": 0,
    "loopback_connection_rate": 0,
    "loopback_active_limit": 1,
    "closed_without_alert": 0
  },
  "loopback_inbound": {
    "started_at": "2026-09-06T09:00:00.104512Z",
    "read_at": "2026-09-06T09:31:44.512905301Z",
    "classified_by": "source_address",
    "enforced": true,
    "max_active": 64,
    "max_new_per_window": 100,
    "window_seconds": 10,
    "max_handshakes": 16,
    "active": 23,
    "handshakes_in_flight": 1,
    "admitted": 412,
    "identities_scored": 2,
    "identities_banned": 0,
    "refusals": {
      "connection_rate": 0,
      "active_limit": 1,
      "connection_budget": 0,
      "inbound_limit": 0,
      "handshakes_loopback_limit": 0,
      "handshakes_node_limit": 0,
      "violations_closed": 4,
      "identity_banned": 0
    }
  }
}
```

> **`snapshot_at` — НЕ время счётчиков раскатки.** Это отметка кэшированного routing-снимка, и она
> стоит на месте, пока таблица маршрутов не менялась. У разделов раскатки свои отметки: `read_at`
> (счётчики) и `updated_at` (перепись). Скорость или окно, посчитанные против `snapshot_at`, неверны
> ровно на то время, что таблица простояла.
>
> **Восемь снимков в одном ответе — не один атомарный снимок.** `mode_selection`,
> `session_outcomes`, `transport_traffic`, `secure_sessions`, `session_kinds`, `listener_refusals` и `loopback_inbound` — счётчики, прочитанные в чуть разные моменты;
> `neighbours` — гейдж с собственным `updated_at`, обновляемый фоново. Считать
> арифметику между ними так, будто они сняты одновременно, эти отметки времени
> не позволяют.
>
> **Отсутствие поля у старого узла означает «метрика недоступна», а не ноль.**
> Три раздела появились вместе с шагом 05; узел предыдущего выпуска отвечает без
> них.

| Поле | Тип | Описание |
|---|---|---|
| `snapshot_at` | string | RFC 3339 временная метка point-in-time снапшота |
| `total_entries` | int | Всего записей маршрутов в таблице |
| `active_entries` | int | Не-отозванные, не-истёкшие записи |
| `withdrawn_entries` | int | Записи с hops=16 или истёкшие |
| `reachable_identities` | int | Уникальные destinations с хотя бы одним *selectable* маршрутом, как у `Table.Lookup`: исключает withdrawn/expired, `HealthDead` transit-пары (Direct exempt) и black-hole cooled-down пары (без Direct exemption) |
| `direct_peers` | int | Destinations, доступные через direct route (hops=1, source=direct) |
| `flap_state` | array | Peer'ы с активным состоянием flap detection |
| `flap_state[].peer_identity` | string | Ed25519 fingerprint peer'a |
| `flap_state[].recent_withdrawals` | int | Количество отключений в пределах flap window |
| `flap_state[].in_hold_down` | bool | True если peer в hold-down (укороченный TTL) |
| `flap_state[].hold_down_until` | string | ISO 8601 timestamp окончания hold-down (только при in_hold_down=true) |
| `cap_admission` | object | Кумулятивные счётчики ЧЕТЫРЁХ независимых admission / invalidation policies, объединённых в один JSON envelope (legacy ключ сохранён ради operator-facing stability — dashboards, env var `CORSA_MAX_NEXT_HOPS_PER_ORIGIN`): (1) K-cap (`accepted` / `accepted_replaced` / `rejected_full` / `rejected_all_protected`) bounded by `MaxNextHopsPerOrigin`; (2) SeqNo flap cap (`seqno_flap_holdowns`) bounded by `MaxSeqAdvancePerWindow` + `SeqAdvanceWindow`; (3) fast invalidation на count-to-infinity hops (`fast_invalidations`) bounded by `MaxSaneHops`; (4) bad-hops hysteresis (`bad_hops_holdowns`) — recidivism hold-down поверх policy 3. У каждой policy свой kill-switch knob — отключение K-cap НЕ замолкает P2/P3/hysteresis counters; см. описания индивидуальных полей ниже. Post-A1 storage refactor K-cap семантически bounds K live `UplinkClaim` записей per Identity (Origin был dropped из dedup key — см. core-types section в `docs/routing.md`). |
| `cap_admission.accepted` | int | Записи, admitted в per-Identity `UplinkClaim` bucket с местом — без eviction. Источник — только announce / hop_ack ingestion; direct registration через `AddDirectPeer` сознательно НЕ контрибутит сюда на below-K admission, чтобы counter оставался чистым сигналом transit-трафика. |
| `cap_admission.accepted_replaced` | int | Записи, admitted через displacement худшего evictable кандидата. Контрибутят и announce / hop_ack ingestion, и direct registration на saturated bucket'е (direct admission не может быть rejected, cap evict'ит чтобы освободить место). `accepted_replaced / (accepted + accepted_replaced)` — cap eviction rate; растущий rate сигналит route churn или undersized cap. Метрика отслеживает cap pressure на announce / hop_ack в первую очередь — direct reconnect'ы против saturated bucket'ов бампают числитель, но не знаменатель, так что на нодах с частым direct churn rate слегка завышен. Этот over-read — сам по себе вид cap pressure (reconnect, который без cap'а вставил бы K+1 строку). |
| `cap_admission.rejected_full` | int | Записи, отклонённые потому что per-Identity bucket был at-cap и incoming не строго лучше worst evictable кандидата. |
| `cap_admission.rejected_all_protected` | int | Записи, отклонённые потому что каждая LIVE строка в конкретном bucket'е Identity была direct/local (cap не может evict'нуть таких — direct routes модельны live session'ам). Withdrawn строки (tombstones) живут вне K-counted slots, поэтому они никогда не являются причиной "all-protected". Direct claim имеет `Uplink == Identity`, поэтому каждый Identity bucket содержит максимум одну direct entry; вместе с synthetic self-route это означает что ненулевой `rejected_all_protected` — по сути маркер "K=1 оказался слишком жёстким для этого destination". Ненулевое при K≥2 обычно указывает на synthetic test fixtures или direct-restore edge case, а не на legitimate fan-out sizing problem. |
| `cap_admission.seqno_flap_holdowns` | int | Phase 1 P2 SeqNo flap-cap engagement counter. Бампится один раз per arm: когда per-Identity outbound-SeqNo advance count пересекает `MaxSeqAdvancePerWindow` (default 10) внутри `SeqAdvanceWindow` (default 5 min), wire emit для этой Identity подавляется для всех peer'ов на `DefaultTTL/2` (300 s default — pinned к forced-full cadence, чтобы forced full sync не переотправил флапающую Identity посреди hold-down; растянулся вместе с TTL 120s→600s). Ненулевой counter означает что хотя бы один upstream lineage drove наш outbound SeqNo namespace forward достаточно быстро чтобы trip'нуть cap — обычно count-to-infinity loop, hostile retransmission storm или buggy peer. Последующие advances во время активного hold-down НЕ re-arm'ят (один engage = один bump). Остаётся на нуле на таблицах построенных без `WithMaxSeqAdvancePerWindow` (default `0` для bare Table; production wired'ит `routing.DefaultMaxSeqAdvancePerWindow` через `CORSA_MAX_SEQNO_ADVANCE_PER_WINDOW`). |
| `cap_admission.fast_invalidations` | int | Phase 1 P3 fast-invalidation counter. Бампится один раз per accepted invalidation: ingest с `Hops > MaxSaneHops` (default 8) сохраняется как tombstone на observed SeqNo (SeqNo-resurrection guard для пары `(Identity, Uplink)` остаётся intact), и live row (если был) замещается. Stale bad-hops replays (`incoming.SeqNo <= old.SeqNo`) drop'аются и НЕ бампят. Invalidation строго локальная — `AnnounceProjectionFor` emit'ит только own-direct tombstones (`Source == RouteSourceDirect`), поэтому fast-invalidated transit claim никогда не покидает узел. Остаётся на нуле на таблицах построенных без `WithMaxSaneHops` (default `0` для bare Table; production wired'ит `routing.MaxSaneHops` через `CORSA_MAX_SANE_HOPS`). Phase 1 ships один bucket; Phase 2 разделит на `by_hop_limit` / `by_hop_ack_timeout` sub-counters когда hop_ack timeout путь land'нется. ЗАМЕЧАНИЕ: claims, dropped гистерезисным hold-down'ом (см. `bad_hops_holdowns`), до этого counter'а не доходят — при активном hold-down `fast_invalidations` по затронутой Identity перестаёт расти by design. |
| `cap_admission.bad_hops_holdowns` | int | Engagement counter гистерезиса bad-hops (recidivism hold-down поверх fast invalidation). Бампится один раз per arm: когда одна Identity набирает больше `DefaultMaxBadHopsPerWindow` (3) ПРИНЯТЫХ fast-invalidations внутри `DefaultBadHopsWindow` (1 min), Identity входит в hold-down — дальнейшие claims с `Hops > MaxSaneHops` для неё drop'аются ДО любых мутаций storage (без перезаписи tombstone, без snapshot rebuild, без per-event лога), а sane-hops claims (loop-free recovery path) проходят нетронутыми. Re-arm внутри 10-минутного recidivism window удваивает hold-down (base 5 min, кап 30 min); тихая Identity сбрасывается на base. Paired 1:1 с warn-логом `routing_bad_hops_hold_down_engaged`; drops при активном hold-down тихие by design. Kill-switch: остаётся на нуле когда `MaxSaneHops <= 0` (гистерезис достижим только из fast-invalidation branch) или когда budget/window гистерезиса non-positive (`WithMaxBadHopsPerWindow(0)` — test/embedding API; в отличие от остальных policies гистерезис ENABLED by default и env var не имеет). |
| `overload` | object | Счётчики overload-gate announce-loop'а из Phase 0. Остаётся на нуле когда gate не wired (`CORSA_OVERLOAD_GOROUTINE_THRESHOLD` не установлен) или ни разу не engage'ил. |
| `overload.engaged_cycles` | int | Кумулятивное число cycle'ов, где gate ФАКТИЧЕСКИ shed'ит работу — хотя бы один delta-due peer был skip'нут именно из-за overload в этом cycle'е. Cycle'ы где gate engaged, но каждый peer оказался forced-due (initial sync; periodic forced-full deadline; все peer'ы due for full sync одновременно) НЕ считаются, потому что delta всё равно не отправлялась бы и overload не изменил поведение. Forced-only wakes (no delta due) тоже не считаются. Forced full sync продолжает срабатывать по TTL/2 расписанию даже при engagement (freshness invariant preserved). Monotonic, сбрасывается при рестарте процесса. Ненулевой counter — строгий operator-visible сигнал что backpressure активно shed'ит CPU; пара с goroutine-count метрикой (или другим wired'ным proxy) для корреляции. |
| `digest` | object | Счётчики route_sync digest-as-heartbeat (см. `docs/protocol/route_sync.md`). Позволяют без debug-логов понять, подавляет ли периодический heartbeat full sync'и или расходится. Monotonic, сбрасываются при рестарте процесса. |
| `digest.heartbeats_sent` | int | Кумулятивное число `route_sync_digest_v1`-фреймов, отправленных этой нодой (периодические freshness-heartbeat'ы + reconnect-digest'ы). |
| `digest.summary_match` | int | Входящие `route_sync_summary_v1`-вердикты `match=true` на digest, который МЫ отправили — наше анонсируемое представление подтверждено, full sync подавлён, peer продлил TTL этих маршрутов. |
| `digest.summary_mismatch` | int | Входящие summary с `match=false` — digest'ы разошлись, следующий дедлайн эскалирует в full sync. **Высокая доля `summary_mismatch / (summary_match + summary_mismatch)` означает, что heartbeat бесполезен** (каждый цикл всё равно делает full sync); `summary_match ≫ summary_mismatch` — работает. `summary_match + summary_mismatch < heartbeats_sent` — доля молчания / потерянных ответов. |
| `digest.digests_compared` | int | Входящие digest'ы, которые эта нода сравнила как ПОЛУЧАТЕЛЬ (чужой heartbeat против нашего via-peer представления). |
| `digest.compare_match` | int | Сколько из `digests_compared` совпало с нашим представлением и потому продлило TTL этих маршрутов (`Table.RefreshRoutesVia`). Доля mismatch — `digests_compared - compare_match`. |
| `journal_churn` | object | Кумулятивная разбивка append'ов change-журнала по причинам (`docs/routing.md`), ключ — стабильное имя причины. Атрибутирует steady-state alloc announce-плоскости: отвечает на вопрос «таблица реально меняется или control plane churn'ит сам себя?». Monotonic, сбрасывается при рестарте процесса. |
| `journal_churn.announce_upsert` | int | Входящий announce от peer'а изменил wire-проекцию (новый claim, SeqNo bump, улучшение hops, sig/Extra upgrade) — легитимное «нам сообщили новое». |
| `journal_churn.health_aging` | int | Пассивный idle-таймлайн `TickHealth` (Good→…→Dead) пересёк Dead/cooled-проекцию. **Timer-driven, срабатывает без входящего трафика.** Доминирующая доля = тихие маршруты флапают Dead↔Good между forced-full'ами (churn control-плоскости, не смена топологии) — главный подозреваемый по steady-state announce alloc. |
| `journal_churn.health_evidence` | int | hop-ack / probe результат (позитивный или негативный) флипнул Dead/cooled-проекцию. Traffic-driven. |
| `journal_churn.ttl_expiry` | int | `TickTTL.CompactExpired` физически удалил backing claim. |
| `journal_churn.holddown_release` | int | SeqNo flap-cap hold-down истёк, подавленный маршрут вернулся. |
| `journal_churn.cooldown_clear` | int | Black-hole cooldown снят или истёк, пара разфильтрована. |
| `journal_churn.peer_remove` / `.transit_invalidate` / `.direct_admit` / `.withdrawal` / `.poison` / `.bulk_reset` | int | Причины peer-lifecycle и явных мутаций (withdrawal'ы при disconnect, транзитные tombstone'ы, admit прямого peer'а, входящий wire-withdrawal, route_poison, bulk reset журнала). В устаканившейся сети редки; нетривиальная доля = churn peer'ов или admission'а. |
| `mode_selection` | object | **Телеметрия раскатки capability.** Какой формат анонса узел выбрал для каждого пира и почему. Накопительно; сбрасывается при рестарте. |
| `mode_selection.started_at` | string\|null | RFC 3339 начало периода накопления (старт процесса). `null`, пока ничего не записано. Счётчики живут в памяти, поэтому голая сумма без этой метки нечитаема. |
| `mode_selection.read_at` | string\|null | RFC 3339 **Nano** момент, когда счётчики были ПРОЧИТАНЫ, — закрывающая граница периода. **Для любой скорости брать его, а не `snapshot_at`.** `snapshot_at` принадлежит кэшированному routing-снимку и не двигается, пока таблица не менялась: два ответа могут иметь один `snapshot_at` и разные счётчики, и скорость, посчитанная по такой паре, будет неверна ровно на то время, что таблица простояла. |
| `mode_selection.decisions` | array | По строке на каждую тройку `(операция, режим, причина)` с ненулевым счётчиком, порядок детерминирован. **Одно решение увеличивает ровно одну строку**, поэтому сумма равна числу решений об отправке, а не числу фактов, верных про них. |
| `mode_selection.decisions[].operation` | string | `delta` или `full_sync`. Лестницы РАЗНЫЕ: у full-sync нет ступени v2 (v2-full-кадра на проводе не существует), поэтому строка `full_sync` никогда не сообщает `v2`. |
| `mode_selection.decisions[].mode` | string | `v1` / `v2` / `v3` / `divergence`. `divergence` — не формат: так помечается расхождение двух представлений о capability одного пира, которое уводит цикл на legacy И помечает пира на ре-синк. |
| `mode_selection.decisions[].reason` | string | Почему выбран этот режим, а не старший. `negotiated` — отката нет, выбран максимум этой сборки. `missing_mesh_routing_v1` / `_v2` / `_v3` / `missing_mesh_relay_v1` — СОСЕД этого не объявил: **сигнал раскатки**. `local_mesh_routing_v1_disabled` / `_v2` / `_v3` / `local_mesh_relay_v1_disabled` — **ЭТОТ узел этого не объявляет**, соседа даже не спрашивали: читать свой конфиг, а не сеть. `no_wire_baseline_v2` / `_v3` — сосед способен, а НАША сессия ещё не выложила нужный baseline: локальное состояние, НЕ старый пир. `capability_divergence` — разошлись два наших представления об одном пире. `unknown` — на момент решения не было снимка capability (нет живого транспорта); полноценный код, а не «прочее, наверное безобидное». Если не хватает нескольких capability, атрибуция — ОДНА детерминированная основная причина в порядке v1 → поколение → relay. |

**Формула доли деградаций.** Знаменатель — ВСЕ решения этой операции за период, а не строка
`negotiated`: 80 откатов против 20 чистых решений — это 80 %, а при полном откате знаменатель
`negotiated` дал бы деление на ноль ровно тогда, когда метрику читают:

```
total(O)         = Σ count по ВСЕМ строкам с operation = O
peer_share(O)    = Σ count где reason ∈ {missing_mesh_routing_v1, _v2, _v3, missing_mesh_relay_v1} / total(O)
local_share(O)   = Σ count где reason ∈ {local_*_disabled, no_wire_baseline_v2, no_wire_baseline_v3} / total(O)
diverg_share(O)  = Σ count где reason = capability_divergence / total(O)
unknown_share(O) = Σ count где reason = unknown / total(O)
negotiated(O)    = Σ count где reason = negotiated / total(O)
```

Пять долей в сумме дают ровно 1 — следствие правила «одно решение — один инкремент». `total(O) = 0`
означает, что таких решений за период не было: доля **не определена**, показывать её нулём нельзя.
Классы требуют разных действий: `peer_share` — про откаты по вине соседей; `local_share` — «читать
свой конфиг»; `diverg_share` чинится ре-синком; рост `unknown_share` означает, что телеметрия
перестала объяснять поведение, и сам по себе является находкой.

**Скорость требует допустимой ПАРЫ чтений, а у пары два условия:** интервал строго положителен
(`read_at₂ > read_at₁` — отметки наносекундные ровно поэтому: при секундной точности любая пара
внутри одной секунды дала бы нулевой знаменатель), и у обоих чтений ОДИНАКОВЫЙ `started_at`. Разный
`started_at` означает перезапуск узла между чтениями: счётчики обнулились, разность отрицательна или
бессмысленно мала, и такую пару надо отбрасывать, а не вычитать.

⚠️ **`peer_share` — НЕ доля необновлённой сети.** Это доля РЕШЕНИЙ ОБ ОТПРАВКЕ, накопленная с
запуска процесса: часто опрашиваемый сосед весит больше тихого, переподключения добавляют решений, у
давно работающего узла их накоплено больше, а после обновления всех соседей старые откаты навсегда
остаются в числителе. И она про соседей ЭТОГО узла, а не про сеть — локальная телеметрия сетевого
утверждения не обосновывает. Для гейтов: **разность счётчиков за окно** (`Δcount / Δread_at`) —
«сколько происходит сейчас»; **свежая перепись `neighbours`** — «кто сейчас что поддерживает»; и ни
то, ни другое — «в каком состоянии вся сеть».
| `mode_selection.decisions[].count` | int | Число решений с этой тройкой. |
| `session_outcomes` | object | **Телеметрия раскатки.** Чем закончились исходящие попытки установить сессию. Накопительно; сбрасывается при рестарте. Одна попытка = один исход, записывается там, где попытка заканчивается: лестница фолбэков, соединившаяся с третьего адреса, — это один успех, а не два отказа и успех. |
| `session_outcomes.started_at` | string\|null | RFC 3339 начало периода накопления. |
| `session_outcomes.read_at` | string\|null | RFC 3339 момент чтения счётчиков. Правило то же: период — `started_at → read_at`, а не `→ snapshot_at`. |
| `session_outcomes.attempts` | int | Завершённые исходящие попытки. Знаменатель: без него рост отказов неотличим от роста трафика. `succeeded + errors_connect + errors_compat + errors_other == attempts` всегда. |
| `session_outcomes.succeeded` | int | Попытки, давшие живую сессию. |
| `session_outcomes.errors_connect` | int | Попытки, не установившие транспорт (отказ, таймаут, ошибка SOCKS5). |
| `session_outcomes.errors_compat` | int | Попытки, дошедшие до пира и отвергнутые по совместимости протокола. **Разведено с `errors_connect` намеренно** — «не смог соединиться» и «соединился, но не договорились» требуют противоположных действий, и один счётчик отказов прячет ровно сигнал раскатки. |
| `session_outcomes.errors_other` | int | Все прочие отказы. Назван явно, чтобы четыре числа складывались в `attempts`, а пробел был виден, а не поглощён молча. |
| `neighbours` | object | **Телеметрия раскатки.** ГЕЙДЖ — снимок ЖИВЫХ соседей по объявленным capability, обновляется на каденции анонсов. Не накопительный и не оценка всей сети: узел видит своих соседей и больше ничего. |
| `neighbours.ready` | bool | `false`, пока первое обновление не завершилось. **Читать до чисел:** «перепись ещё не запускалась» и «перепись прошла, соседей нет» — оба нулевые и означают противоположное. |
| `neighbours.updated_at` | string\|null | RFC 3339 момент снятия переписи — момент, когда числа были верны, а не когда ответил RPC. `null`, пока `ready=false`. |
| `neighbours.connections` | int | Все живые соединения с соседями, в обе стороны, ДО любой фильтрации по capability. Соседи, не объявившие ничего знакомого, считаются здесь: именно их раскатка и ждёт. |
| `neighbours.peers` | int | Различные identity за этими соединениями. **Публикуются оба числа, потому что расходятся они ровно тогда, когда это важно:** два сокета одного соседа — это два соединения и один сосед. |
| `neighbours.identity_unproven` | int | Соединения, где identity удалённого заявлена, но нам не доказана. identity доказывает только защищённая сессия v2, в любом направлении. Legacy-соединение (v1) не доказывает ничего, что можно на неё записать: на сессии, которую набрали мы, адрес из welcome — имя, выбранное удалённым, а на принятом подпись `auth_session` можно переслать. Объявленная там capability — подсказка, но не полномочие. |
| `neighbours.identity_unknown` | int | Живые соединения без identity (рукопожатие не завершено). Считаются, чтобы части складывались. |
| `neighbours.capabilities` | array | По строке на каждую известную сборке capability, ВКЛЮЧАЯ нулевые — в начале раскатки нулевая строка и есть интересная. Ключи — константы выпуска, а не строки с провода. |
| `neighbours.capabilities[].capability` / `.connections` / `.peers` | string / int / int | Имя capability, число соединений, её объявивших, и число различных соседей, владеющих хотя бы одним таким соединением. |
| `neighbours.routing_v3_triplet` | object | Соединения, объявившие ПОЛНУЮ v3-тройку на ОДНОМ этом соединении. **Не выводится пересечением трёх строк `capabilities`:** пересечение утверждало бы комбинацию, которой не предлагало ни одно соединение, — сосед, чьи два сокета объявляют разные половины, не поддерживает тройку ни на одном. |
| `transport_traffic` | object | **Транспортные байты (метрика 05).** Каждый байт, прочитанный этим процессом из peer-сокета или записанный в него, — принятые соединения, дозвоны под сессию и одноразовые recovery/notice-дозвоны; рукопожатия, heartbeat-ы, повторные отправки и relay-/датаграммные кадры включены, потому что все они проходят через сокет. Учитывается ровно в одной точке (`netcore.MeteredConn`), поэтому ничего не считается дважды. Накопительно, только в памяти, чтением не сбрасывается; это не та же величина, что итоги по пирам в `fetch_network_stats` — те являются атрибуцией и могут проседать. Без блокировок: счётчики atomic. |
| `transport_traffic.started_at` | string\|null | RFC 3339 (наносекунды) начало периода — старт узла. **Другой `started_at` между двумя ответами означает рестарт процесса, счётчики начались с нуля: такую пару отбрасывать.** |
| `transport_traffic.read_at` | string\|null | RFC 3339 (наносекунды) момент загрузки счётчиков. Скорость — `Δбайт / Δread_at` по двум чтениям ОДНОГО последовательного опрашивающего с одинаковым `started_at` и `read_at₂ > read_at₁`; при этом правиле ни одна разность не бывает отрицательной. |
| `transport_traffic.bytes_sent` | uint64 | Байты, записанные в peer-сокеты. |
| `transport_traffic.bytes_received` | uint64 | Байты, прочитанные из peer-сокетов. |
| `secure_sessions` | object | **Хранилище защиты от понижения v2** ([session_v2.md](../protocol/session_v2.md)). Читается под собственным листовым мьютексом хранилища, без доменных мьютексов. |
| `secure_sessions.read_at` | string\|null | RFC 3339 (наносекунды) момент чтения. |
| `secure_sessions.selected_allocations` | int | N-sel allocations, включая неподтверждённые metadata и C3 reservation отсутствующей identity. |
| `secure_sessions.selected_confirmed` | int | Существующие Eligible N-sel entries со strict snapshot ACK точной metadata revision в этом процессе; обычный flush/restart не выдаёт ACK. |
| `secure_sessions.selected_capacity` | int | Предел новых N-sel allocations: 4096. |
| `secure_sessions.selected_over_capacity` | bool | Сохранённые прежние/подготовительные metadata превышают классовый предел; новые allocations запрещены. Это не соответствие пределу или resource/readiness admission. |
| `secure_sessions.selected_accounting_available` | bool | Классовый учёт вместе с pending recovery backup проверяем. False означает отсутствие доказательства, а не нулевую занятость. |
| `secure_sessions.pinned_identities` | int | Identity, закреплённые за v2. |
| `secure_sessions.pin_capacity` | int | Предел закреплённых identity. |
| `secure_sessions.pin_store_full` | bool | `true`, когда НОВУЮ identity закрепить нельзя: сессия v2 ещё не закреплённой identity тогда отклоняется с `pin_store_full` (без отката на v1 в этой попытке). Закреплённые identity продолжают обслуживаться; существующие pin ради места не удаляются. |
| `secure_sessions.pin_refusals_pin_store_full` | uint64 | Сессии v2, отклонённые с `pin_store_full`, в обоих направлениях, с запуска процесса (в памяти, сбрасывается при перезапуске). |
| `secure_sessions.v1_refusals_identity_pinned` | uint64 | Сессии v1, отклонённые потому, что названная в них identity требует v2 — закреплена или держит живое v2-соединение, — с запуска процесса (в памяти, сбрасывается при перезапуске). Учитывается каждая проверка: на приёме — на `hello` и повторно на `auth_session`, при дозвоне — на `welcome` и повторно сразу после регистрации исходящей v1-сессии. Отказы на `hello` и `welcome` происходят до того, как для этой identity что-либо подписано; две повторные проверки идут после подписи v1 `auth_session` и вместо этого закрывают сессию. |
| `secure_sessions.v1_refusals_endpoint_bound` | uint64 | Ответы v1, отклонённые при дозвоне потому, что давший их адрес привязан к v2, — понижение, за которым не следуют: дозвон завершается неудачей вместо отката, — с запуска процесса (в памяти, сбрасывается при перезапуске). |
| `secure_sessions.store_unreadable` | bool | Содержимому хранилища нет доверия: файл есть, но не читается, или узел отказался стартовать из-за хранилища pin ([session_v2.md](../protocol/session_v2.md), «Отказ старта»). Все пиры считаются закреплёнными, v1 отвергается, поверх файла ничего не пишется. Такой узел не стартует, поэтому работающий узел показывает `false`; поле сохранено ради формы ответа. |
| `secure_sessions.pin_store_unsafe` | bool | Проверка места при загрузке хранилища не пройдена для хранилища или его маркера: файл — symlink или доступен не только владельцу, либо каталог на пути к нему может писать кто-то кроме пользователя узла и root, либо место не удалось проверить ([session_v2.md](../protocol/session_v2.md)). Такой узел отказывается стартовать — отказ называет путь, нарушение и способ исправления процессу, запускающему узел, и никогда не уходит в RPC, — поэтому работающий узел показывает `false`; поле сохранено ради формы ответа. |
| `secure_sessions.clock_jump_guarded` | bool | Сроки обычных привязок идут по доверенному времени: стеночное время на старте плюс прошедшее с тех пор по часам, идущим во время сна (`CLOCK_BOOTTIME` на Linux и Android, `CLOCK_MONOTONIC` на darwin, `GetTickCount64` на Windows; [session_v2.md](../protocol/session_v2.md), «Часы сроков»). `false` на платформе без таких часов: тогда стеночные часы берутся как есть, и перевод вперёд досрочно заканчивает обычные привязки. |
| `secure_sessions.clock_jumps_detected` | uint64 | Сколько раз стеночные часы оказались больше чем на час впереди доверенного времени — подделанный ответ NTP или перевод оператором; каждый раз один раз пишется предупреждение `clock_jump_detected`. Избыток ни в какой срок не засчитан. Часы, которые остаются впереди, — один скачок; вернувшиеся и прыгнувшие снова — ещё один. С запуска процесса (в памяти, сбрасывается при перезапуске); перевод до рестарта не виден. |
| `secure_sessions.clock_jump_active` | bool | Стеночные часы прямо сейчас больше чем на час впереди доверенного времени, и сроки идут по доверенному времени. Если он долго остаётся истинным после старта, узел, скорее всего, стартовал на неверных часах (нет часов с батарейкой, NTP ещё не синхронизирован): всё, что он отмечает, отстаёт на эту ошибку и после следующего рестарта может кончиться раньше, — проверьте часы и перезапустите узел, когда они верны ([session_v2.md](../protocol/session_v2.md), «Часы сроков»). Истинным его держат и часы с момента загрузки, переставшие отвечать. |
| `secure_sessions.v2_tls_first_disabled` | bool | `false` в этой сборке. |
| `secure_sessions.dials_opened_by_probe` | uint64 | `0` в этой сборке. |
| `secure_sessions.v1_refusals_after_v2_welcome` | uint64 | `0` в этой сборке. |
| `secure_sessions.v1_dials_held_by_refusal_backoff` | uint64 | Откаты на v1 после попытки v2, получившей ответ строкой v1, которые этот узел задержал, потому что прежний ответ v1 с того же адреса был отвергнут (два счётчика выше), а задержка после такого отказа ещё не истекла — 5 минут, удвоение на каждый следующий отказ, не больше 6 часов, — с запуска процесса (в памяти, сбрасывается при перезапуске). Эта задержка удерживает только откат на v1 и саму попытку v2 не задерживает; следующую попытку v2 откладывает только отступ повторов v2 этого адреса (`dials_held_by_v2_retry_backoff` ниже). Отказ не снижает рейтинг адреса и не ставит его в охлаждение кандидатов. |
| `secure_sessions.dials_held_by_v2_retry_backoff` | uint64 | Дозвоны, отвергнутые до открытия сокета, потому что их адрес должен был подождать. Либо действовал отступ повторов v2: после попытки v2, закончившейся там без v2 (ответ v1 отвергнут или откат задержан, слушатель ответил TLS и рукопожатие затем не удалось, доказала себя другая identity, чем ждал дозвон, или на пробу ответил узел, говорящий на v2), следующий дозвон ждёт 30 с, удвоение на каждый следующий такой исход, не больше 30 мин. Либо последняя сессия v2 с адресом отвергнута, потому что хранилище pin этого узла заполнено (`pin_store_full`), и места в нём всё ещё нет: такое ожидание кончается, как только место освободилось, не позже чем через 30 мин, без удвоения. Адрес на это время не кандидат, и сбрасывает то и другое только доказанная исходящая сессия v2 к этому адресу. Темп следующей попытки v2, а не охлаждение за неудачи: рейтинг, неудачи и неудачи установки сессии не меняются. С запуска процесса (в памяти, сбрасывается при перезапуске). |
| `secure_sessions.protected_bindings_contact` / `.protected_bindings_relation` | int | Защищённые привязки адресов в пуле контактов (K) и в пуле отношений (R). Пул фиксируется при создании или повышении привязки. |
| `secure_sessions.protected_capacity` | int | Предел защищённых привязок обоих пулов вместе (32 768). |
| `secure_sessions.protected_reserve_contact` | int | Места из `protected_capacity`, которые может занять только пул контактов (8 192): у пула отношений не больше `protected_capacity − protected_reserve_contact`. |
| `secure_sessions.protected_per_identity_capacity` | int | Предел защищённых привязок, которые даёт одна identity (4). |
| `secure_sessions.general_bindings` / `.general_capacity` | int | Обычные привязки (30 суток с последней сессии v2) и их предел (16 384), отдельно от защищённых. |
| `secure_sessions.protected_refusals_per_identity` / `.protected_refusals_pool_r_full` / `.protected_refusals_store_full` | uint64 | Защищённые привязки, в которых отказано на пределе, по причинам, один раз на привязку, с запуска процесса (в памяти, сбрасывается при перезапуске). Отказ новому владельцу адреса (`owner_changed`) — не предел и здесь не считается. Ради отказа ничего существующего не удаляется и не понижается; адрес мог вместо этого получить обычную привязку. Каждый отказ также пишется в журнал как `protected_binding_limit_reached`. |
| `secure_sessions.general_creations_per_group_per_day` | int | Предел НОВЫХ обычных привязок, которые одна группа источника может создать за любые 24 часа (64). Группа источника — `/16` IPv4 или `/32` IPv6 адреса привязки (у имени — адреса, до которого дошёл дозвон), весь loopback — одна группа, `tor` для onion и `i2p` для адресов i2p ([protocol/session_v2.md](../protocol/session_v2.md), «Ключи адресов и группы источника»). |
| `secure_sessions.general_refusals_source_group_quota` | uint64 | Новые обычные привязки, в которых отказано, потому что их группа источника уже создала 64 за последние 24 часа, с запуска процесса (в памяти, сбрасывается при перезапуске; сами создания хранятся в файле хранилища). Сессия держится на pin своей identity; существующие привязки группы продлеваются и меняют владельца как прежде. Первый отказ в группе пишется в журнал как `endpoint_binding_refused_source_group_quota`. |
| `secure_sessions.endpoint_bindings_skipped_not_canonical` | uint64 | Исходящие сессии v2, чей набранный адрес не имеет канонической формы — числовое имя вроде `127.1` или `2130706433`, не-ASCII имя, поддомен onion или имя onion v2, хост длиннее 253 байт, — поэтому их адрес не получил привязки, с запуска процесса (в памяти). Identity закреплена, сессия установлена. Каждый случай пишется в журнал как `endpoint_binding_skipped_not_canonical`. |
| `secure_sessions.non_canonical_bindings` | int | Привязки из файла хранилища под адресом без канонической формы — записанные прежней сборкой под сырым набранным адресом, — сохранённые как были только для сравнения с этим точным адресом: не продлеваются, не повышаются и не создаются заново; защищённые учитываются в пределах защищённых и не истекают, обычные учитываются в пределе обычных и истекают через 30 суток после последней сессии v2. |
| `session_kinds` | object | **Сессии по видам** ([session_v2.md](../protocol/session_v2.md), «Измерение доли legacy»). Сколько сессий этот узел аутентифицировал как защищённые сессии v2 и сколько как legacy v1, по направлениям, и у скольких из них пир объявил версию протокола ниже 31, — величины, по которым решается отключение legacy-пути. Сессия учитывается один раз: на приёме — когда проходит проверку v2 `session_proof` или v1 `auth_session`; при дозвоне — когда сессия менеджера соединений публикуется, то есть после успешной настройки и пропуска pin-ом, поэтому исходящая сессия, чья настройка упала, чей слот вытеснен во время настройки или которую отверг pin, не учитывается. Дозванивающаяся сторона считает только свои сессии менеджера соединений с пирами, без одноразовых recovery- и notice-дозвонов; слушатель не отличает такой дозвон от сессии и считает его входящим. Накопительно, только в памяти, чтением не сбрасывается. Без блокировок: счётчики atomic. Каждое число — собственная выборка этого узла, а не оценка сети. **Накопительные счётчики считают сессии, а не пиров, и накручиваются:** один пир, открывающий много сессий, их поднимает. Решение об отключении взвешивает `legacy_at_claimed_v2`, срез различных identity `live` ниже и внешние данные о принятии релизов — но не накопительные счётчики сами по себе. |
| `session_kinds.started_at` | string\|null | RFC 3339 (наносекунды) начало периода — старт узла. Другой `started_at` между двумя ответами означает рестарт процесса: такую пару отбрасывать. |
| `session_kinds.read_at` | string\|null | RFC 3339 (наносекунды) момент загрузки счётчиков. Сессии, аутентифицированные между двумя чтениями с одинаковым `started_at`, — разности счётчиков. |
| `session_kinds.inbound_v2` / `.inbound_legacy` | uint64 | Принятые сессии, аутентифицированные по v2 / по v1. |
| `session_kinds.outbound_v2` / `.outbound_legacy` | uint64 | Опубликованные исходящие сессии с пирами, доказанные по v2 / аутентифицированные по v1. Сессия v1 после попытки v2, на которую ответил старый узел, — одна legacy-сессия. |
| `session_kinds.hellos_below_secure_version` | uint64 | Принятые сессии, чей `hello` объявил версию протокола ниже 31. |
| `session_kinds.welcomes_below_secure_version` | uint64 | Исходящие сессии с пирами, чей `welcome` объявил версию протокола ниже 31. Версия в v1 `hello` и `welcome` не подписана: оба счётчика говорят о том, что пиры заявляют, а legacy-сессия с пиром, заявившим 31, учитывается как legacy, но не здесь. |
| `session_kinds.legacy_at_claimed_v2` | uint64 | Legacy-сессии в любом направлении, чей пир ОБЪЯВИЛ версию 31 и выше, — достигнут по v1, заявляя v2. Ожидалось защищённое рукопожатие, но его не было: DPI, срезавший ALPN `corsa/2`, или посредник. Именно их отрежет подъём минимума, несмотря на заявление. Это заявление, а не доказательство, поэтому счётчик скорее завышает, чем занижает. |
| `session_kinds.live` | object | Мгновенный срез сессий, живых сейчас, по виду и направлению; строится фоновым обходом на такте анонса и публикуется целиком. Устойчив к накрутке накопительных счётчиков: пир, открывающий и бросающий сессии, держит живыми не больше, чем у него соединений. |
| `session_kinds.live.ready` | bool | `false` до первого обхода; отличает «ещё не измерено» от «измерено, сессий нет». |
| `session_kinds.live.updated_at` | string\|null | RFC 3339 (наносекунды) последнего обхода. |
| `session_kinds.live.inbound_v2` / `.inbound_legacy` / `.outbound_v2` / `.outbound_legacy` | object | `{"sessions", "identities"}`: живые сессии в корзине и РАЗЛИЧНЫЕ identity за ними. `identities` не превышает `sessions` (и потому ограничено числом соединений) — две сессии к одному пиру это две сессии и одна identity. Это и есть величина, которую взвешивают для отключения. |
| `listener_refusals` | object | **Соединения, отвергнутые слушателем до появления сессии** ([session_v2.md](../protocol/session_v2.md), «Отказы слушателя»), по ограничению, которое их отвергло. Каждый такой отказ отвечает TLS-alert отказа, а не молчаливым закрытием, если только не заняты все отправители alert. Накопительно, только в памяти, чтением не сбрасывается. Без блокировок: счётчики atomic. У узла, выпущенного до этого раздела, его нет: «метрика недоступна», а не ноль. |
| `listener_refusals.started_at` | string\|null | RFC 3339 (наносекунды) начало периода — старт узла. Другой `started_at` между двумя ответами означает рестарт процесса: такую пару отбрасывать. |
| `listener_refusals.read_at` | string\|null | RFC 3339 (наносекунды) момент загрузки счётчиков. |
| `listener_refusals.connection_rate` | uint64 | Соединения с внешнего источника сверх частоты соединений на IP (10 за 10 с). |
| `listener_refusals.connections_per_ip` | uint64 | Соединения с внешнего источника сверх предела одновременных соединений на IP (8). |
| `listener_refusals.connection_budget` | uint64 | Соединения, которым при `accept` не хватило общего бюджета соединений: его входящего лимита, общего потолка или резерва исходящих. |
| `listener_refusals.blacklisted` | uint64 | Соединения с внешнего IP из чёрного списка. Источник на loopback в чёрный список не попадает. |
| `listener_refusals.inbound_limit` | uint64 | Соединения, отвергнутые при регистрации по входящему лимиту. Бюджет выше держит тот же предел начиная с `accept`, поэтому этот счётчик остаётся нулём, пока они не разойдутся. |
| `listener_refusals.handshakes_node_limit` | uint64 | Входящие рукопожатия v2, отвергнутые после получения целой записи ClientHello, потому что узел уже вёл 64. |
| `listener_refusals.handshakes_ip_limit` | uint64 | Входящие рукопожатия v2, отвергнутые на первом байте, потому что с их внешнего источника — адреса IPv4 или /64 IPv6 — уже шло 4. |
| `listener_refusals.handshakes_loopback_limit` | uint64 | Входящие рукопожатия v2 с источника на loopback (onion-вход), отвергнутые потому, что источники на loopback уже держали свои 16 из 64 узла. |
| `listener_refusals.loopback_connection_rate` | uint64 | Соединения с loopback сверх частоты новых соединений класса loopback (100 за любые 10 с). |
| `listener_refusals.loopback_active_limit` | uint64 | Соединения с loopback сверх предела одновременно удерживаемых соединений класса loopback (64 или четверть заданной входящей ёмкости, не меньше 8). |
| `listener_refusals.closed_without_alert` | uint64 | Отказы, закрытые сразу без alert, потому что все 256 отправителей alert были заняты или были заняты 8 из них, доступные источнику. Входят в счётчики выше, а не прибавляются к ним. Устойчивый рост означает наплыв больше пула; сами отказы при этом происходят. |
| `loopback_inbound` | object | **Класс loopback-входа** ([network_security.md](../protocol/network_security.md), §1a): все источники на loopback — onion-вход и любой локальный процесс — допускаются бюджетами всего класса вместо пределов на IP и никогда не банятся по IP. Счётчики накопительные с `started_at`, только в памяти, чтением не сбрасываются; `active` и `handshakes_in_flight` — гейджи. Без блокировок: только atomic. Пределы выбраны, но не измерены: их нужно проверить замерами перед выпуском. У узла, выпущенного до этого раздела, его нет: «метрика недоступна», а не ноль. |
| `loopback_inbound.started_at` | string\|null | RFC 3339 (наносекунды) начало периода — старт узла. |
| `loopback_inbound.read_at` | string\|null | RFC 3339 (наносекунды) момент загрузки счётчиков. |
| `loopback_inbound.classified_by` | string | По чему определяется класс. Всегда `source_address`: у узла один слушатель, поэтому локальный процесс попадает в класс так же, как демон Tor. |
| `loopback_inbound.enforced` | bool | `false` на узле с выключенными ограничениями по IP (тестовый узел или узел стенда): класс тогда считает, но ничего не отвергает, а забаненная identity не отвергается. |
| `loopback_inbound.max_active` | int | Предел одновременно удерживаемых соединений с loopback, v2 и legacy вместе. |
| `loopback_inbound.max_new_per_window` | int | Предел соединений с loopback, допущенных за любое окно (скользящее). |
| `loopback_inbound.window_seconds` | int | Окно `max_new_per_window`. |
| `loopback_inbound.max_handshakes` | int | Предел рукопожатий v2 с loopback в работе после целой записи ClientHello — доля класса от 64 узла. |
| `loopback_inbound.active` | int | Соединения с loopback, удерживаемые сейчас. |
| `loopback_inbound.handshakes_in_flight` | int | Рукопожатия v2 с loopback после целой записи ClientHello сейчас. |
| `loopback_inbound.admitted` | uint64 | Допущенные соединения с loopback. |
| `loopback_inbound.identities_scored` | int | Identity, доказанные v2-сессией через loopback и имеющие сейчас счёт штрафа (не больше 4 096). |
| `loopback_inbound.identities_banned` | int | Сколько из них забанено, по состоянию на последнее начисление или очистку. |
| `loopback_inbound.refusals.connection_rate` | uint64 | Соединения с loopback сверх `max_new_per_window`. |
| `loopback_inbound.refusals.active_limit` | uint64 | Соединения с loopback сверх `max_active`. |
| `loopback_inbound.refusals.connection_budget` | uint64 | Соединения с loopback, которым не хватило общего бюджета соединений узла. |
| `loopback_inbound.refusals.inbound_limit` | uint64 | Соединения с loopback, отвергнутые при регистрации входящим лимитом. |
| `loopback_inbound.refusals.handshakes_loopback_limit` | uint64 | Рукопожатия v2 с loopback сверх `max_handshakes`. |
| `loopback_inbound.refusals.handshakes_node_limit` | uint64 | Рукопожатия v2 с loopback сверх собственного предела узла в 64. |
| `loopback_inbound.refusals.violations_closed` | uint64 | Соединения с loopback, закрытые за нарушение до любого v2-доказательства, — legacy-соединения; заявленная ими identity штрафа не получает. А также v2-сессия, чьё начисление хранилище, заполненное забаненными identity, не смогло записать. |
| `loopback_inbound.refusals.identity_banned` | uint64 | v2-сессии через loopback, закрытые из-за доказанной ими identity: любая сессия забаненной identity, совершившая нарушение, и каждая следующая сессия забаненной identity при доказательстве. |

### fetchRouteLookup

Поиск маршрутов для конкретного destination identity. Маршруты ранжируются по Phase 2 `CompositeScore` — тот же ranking, который relay path применяет в `routing.Table.Lookup` (hops + source-trust bonus + RTT bonus + health penalty). Handler читает route entries из кешированного `routing.Snapshot` (lock-free atomic-pointer load), но per-(Identity, Uplink) `RouteHealthState`-тиры берёт из `RoutingProvider.HealthSnapshot()` на каждый запрос — короткий `routing.Table.t.mu.RLock` плюс копия, пропускается на lookup-miss. Кешированный `Snapshot.Health` несёт только routing-relevant подмножество `{Dead ∪ cooled}` (см. «Свежесть снапшота» ниже), а CompositeScore нужны полные тиры `Good/Questionable/Bad`, поэтому на hit'е эта команда — НЕ чистый lock-free hot read. `HealthDead` claims фильтруются (контракт совпадает с `Lookup`); `RouteSourceDirect` claims exempt от Dead-фильтра и ранжируются с `Bad`-equivalent penalty, оставаясь selectable как last resort — отражает локальное relay-path поведение. Black-hole cooled-down пары (`cooldown_until` в будущем) тоже фильтруются, БЕЗ Direct exemption — как в `Table.Lookup`. Полная формула — в `docs/protocol/route_health.md`.

```bash
corsa-cli fetchRouteLookup <identity>
```

Ответ:
```json
{
  "identity": "abc123...",
  "routes": [
    {
      "origin": "def456...",
      "next_hop": "abc123...",
      "hops": 1,
      "seq_no": 5,
      "source": "direct",
      "ttl_seconds": 98.5
    },
    {
      "origin": "ghi789...",
      "next_hop": "ghi789...",
      "hops": 2,
      "seq_no": 3,
      "source": "announcement",
      "ttl_seconds": 45.2
    }
  ],
  "count": 2,
  "snapshot_at": "2026-04-01T12:00:00Z"
}
```

| Поле | Тип | Описание |
|---|---|---|
| `identity` | string | Запрошенный destination identity |
| `routes` | array | Маршруты ранжируются по убыванию Phase 2 `CompositeScore` (тот же ranking, что `routing.Table.Lookup` применяет на relay path). `HealthDead` transit claims фильтруются; `RouteSourceDirect` claims exempt от этого фильтра и ранжируются с `Bad`-equivalent penalty. См. `docs/protocol/route_health.md`. Tie-break: `origin` asc, `next_hop` asc, `seq_no` desc — детерминизм для diff'ов между запросами. |
| `routes[].origin` | string | Peer, породивший этот маршрут |
| `routes[].next_hop` | string | Peer для пересылки |
| `routes[].hops` | int | Расстояние до цели |
| `routes[].seq_no` | int | Sequence number |
| `routes[].source` | string | `"local"`, `"direct"`, `"hop_ack"` или `"announcement"` |
| `routes[].ttl_seconds` | float | Оставшийся TTL (относительно `snapshot_at`); 0 для локального собственного маршрута |
| `count` | int | Количество найденных маршрутов |
| `snapshot_at` | string | ISO 8601 timestamp момента снапшота |

Когда запрашиваемый identity совпадает с собственным identity ноды, синтетический локальный маршрут (`source: "local"`, `hops: 0`) всегда присутствует. Возвращает `count: 0` и пустой массив `routes`, если identity неизвестен или не имеет активных маршрутов. Возвращает 400, если аргумент `identity` отсутствует или имеет неверный формат (должен быть 40-символьный hex в нижнем регистре).

### fetchRouteHealth

Возвращает Phase 2 snapshot per-`(Identity, Uplink)` health: состояние, RTT EWMA, timestamps hop-ack/probe и счётчик probe-failures. Handler — pure read и НЕ триггерит probe-send'ы или другие side effects. Probe'ы запускаются на собственном ticker'е (`HealthProbeInterval`, см. `docs/protocol/route_health.md`).

```bash
corsa-cli fetchRouteHealth
```

Ответ:
```json
{
  "states": [
    {
      "identity":       "abc123...",
      "uplink":         "def456...",
      "health":         "good",
      "rtt_ms":         45,
      "last_hop_ack":   "2026-05-23T11:59:30Z",
      "last_probe":     "2026-05-23T11:59:00Z",
      "probe_failures": 0,
      "transition_at":  "2026-05-23T11:55:00Z"
    }
  ],
  "count":       1,
  "snapshot_at": "2026-05-23T12:00:00Z"
}
```

| Поле | Тип | Описание |
|---|---|---|
| `states` | array | Health-state'ы по ключу `(identity, uplink)`. Отсортированы по возрастанию `(identity, uplink)`. |
| `states[].identity` | string | Destination identity отслеживаемого маршрута. |
| `states[].uplink` | string | Direct-peer identity, через который маршрут отслеживается. |
| `states[].health` | string | Одно из `"good"`, `"questionable"`, `"bad"`, `"dead"`. State machine описана в `docs/protocol/route_health.md`. |
| `states[].rtt_ms` | int | EWMA-оценка RTT в миллисекундах. `0` когда samples ещё не было. |
| `states[].last_hop_ack` | string | Optional. RFC 3339 timestamp последнего `relay_hop_ack` или `route_probe_ack_v1(reachable=true)`. Отсутствует когда пара ни разу не подтверждалась. |
| `states[].last_probe` | string | Optional. RFC 3339 timestamp последнего НАБЛЮДЕНИЯ probe для пары — либо приход ack'а (`applyProbeAck`), либо probe-failure tick (`applyProbeFailure`, срабатывает в timeout watcher'е когда ack не пришёл за `HealthProbeTimeout`). Отсутствует когда наблюдений ещё не было. NB: send timestamp здесь НЕ выставляется — он живёт только в in-process outstanding-probe registry (`probeRegistry.outstandingProbe.SentAt`) и в `RouteHealthState` не попадает. In-flight probe (отправлен, ack/timeout ещё не пришли) выглядит в `last_probe` так же как пара, которую ни разу не пробовали; операторы, отличающие "in-flight" от "cold", смотрят `probe_failures` и `last_hop_ack` в комбинации. |
| `states[].probe_failures` | int | Счётчик подряд probe-failures. Сбрасывается на любое успешное подтверждение; пересечение `HealthProbeFailureThreshold` (3) форсит `Bad`. |
| `states[].transition_at` | string | Optional RFC 3339 timestamp последнего state-transition'а. Используется для «transitioned N seconds ago» дашбордов. |
| `count` | int | Количество отслеживаемых пар. |
| `snapshot_at` | string | RFC 3339 timestamp когда snapshot собран. |

Возвращает `count: 0` и пустой `states`, когда health-entries ещё не отслеживаются (cold-start, нет трафика).

`fetchRouteHealth` независим от snapshot маршрутизации, обсуждаемого в **Свежесть снапшота** ниже — health state имеет собственный data path через `routing.Table.HealthSnapshot()`, который берёт read-lock на `t.mu` и возвращает deep-copied slice. Handler инвокается синхронно, snapshot отражает live состояние таблицы на момент RPC-вызова.

### fetchRouteReputation

```
corsa-cli fetchRouteReputation
```

Phase 3 PR 12.7 — per-`(Identity, Uplink)` snapshot hop-ack
репутации. Возвращает ту же per-pair форму, что и
`fetchRouteHealth` (намеренно — UI может join'ить два по
`(identity, uplink)` без reshape'а), ограниченную полями
репутации, которые добавил Phase 3 plan (`HopAckAttempts`,
`HopAckSuccesses`, `ReliabilityScore`, `ConsecutiveFailures`,
`CooldownUntil`). Wire-protocol контракт —
`docs/cluster-mesh/phase-3-multipath-reputation.md` §4.7.

```json
{
  "states": [
    {
      "identity":             "<dest-fp>",
      "uplink":               "<peer-fp>",
      "hop_ack_attempts":     42,
      "hop_ack_successes":    37,
      "reliability_score":    0.88,
      "consecutive_failures": 1,
      "cooldown_until":       "2026-05-23T12:05:00Z"
    },
    ...
  ],
  "count":       N,
  "snapshot_at": "<RFC3339>"
}
```

Семантика полей:

- `hop_ack_attempts` / `hop_ack_successes` — сырые счётчики с
  момента первого наблюдения пары. Вместе дают long-run success
  ratio; EWMA-smoothed instant view, который реально потребляет
  `CompositeScore`, — это `reliability_score`.
- `reliability_score` — float в `[0, 1]`. Ниже
  `ReliabilityWarmupSamples=3` attempts score выводится
  verbatim, но `CompositeScore` его игнорирует.
- `consecutive_failures` — текущий streak; сбрасывается на
  любой organic success.
- `cooldown_until` — RFC3339 deadline armed black-hole
  cooldown'а. **Emit'ится ТОЛЬКО при armed** (zero-time
  placeholder опускается, чтобы консумеры могли полагаться на
  «key present» ⇔ «cooldown armed»). Arm срабатывает после
  `BlackHoleThreshold=5` подряд failures; auto-clear'ится когда
  `BlackHoleCooldown=2мин` окно elaps'ится через
  `Table.TickHealth.applyCooldownExpiryLocked`, или раньше —
  на organic hop-ack success'е.
- `count` — общее число tracked pairs (matches `len(states)`).
- `snapshot_at` — RFC3339 timestamp когда handler собрал
  response. Та же field shape, что и у `fetchRouteHealth`.

States сортируются по возрастанию `(identity, uplink)` для
детерминированного ордера — matches sort `fetchRouteHealth`'а,
так что join двух surface'ов — это просто lockstep iteration.

Возвращает `count: 0` и пустой `states`, когда reputation-
entries ещё не отслеживаются (cold-start, нет трафика).

**Pure read invariant.** Handler НЕ ДОЛЖЕН triggers'ить ни
один side effect — никакого probe send, digest emit,
`MarkHopFailure`, reputation mutation. Reputation — local-only
state (Phase 3 zero-trust budget): observers видят point-in-time
view, никогда re-emission. «Force a probe» capability
deliberately не существует ни на одном transport path; UI
aggregation (ranked top-N reputable uplinks, success-rate
histograms) живёт поверх этого raw snapshot'а, никогда не
alias'нутый под именем `fetchRouteReputation`.

`fetchRouteReputation` разделяет тот же lock-and-copy контракт
что и `fetchRouteHealth` — `routing.Table.ReputationSnapshot()`
берёт `t.mu.RLock` и возвращает deep-copied slice. Никакого
`atomic.Pointer` cache на сегодня; promotion зарезервирован для
telemetry-driven tuning'а, если read path когда-нибудь станет
hot'ным enough для конфликта с writer workload.

### Свежесть снапшота

`fetchRouteTable`, `fetchRouteSummary` и `fetchRouteLookup` читают кэшированный снапшот маршрутизации, поддерживаемый фоновым refresher'ом ноды (та же инфраструктура, что обслуживает `fetch_network_stats`, `fetch_peer_health`, `get_peers` и view ConnectionManager). Снапшот перестраивается фоновой горутиной только когда таблица стала dirty (то есть какой-то writer принял реальную мутацию с момента предыдущего publish'а); idle-тики rebuild не делают.

Отдельная оговорка про `fetchRouteLookup`: поле `Health` кэшированного снапшота сужено до routing-relevant подмножества `{Dead ∪ cooled}` (чтобы publisher не копировал весь health-набор в каждый rebuild), но CompositeScore-ранжированию `fetchRouteLookup` нужны все тиры пар `Good/Questionable/Bad`. Поэтому он читает полный health-набор через `RoutingProvider.HealthSnapshot()` на каждый запрос — короткий `routing.Table.t.mu.RLock` плюс копия, полностью пропускается на lookup-miss (у target нет живого маршрута). Так что в отличие от двух других команд `fetchRouteLookup` на hit'е не является чистым lock-free чтением, и его route-данные и health-тиры могут разъехаться на величину до одного snapshot-интервала (безвредно для отчётного ранжирования).

Действуют две разные границы свежести:

- **Структурные изменения** (маршрут принят, отозван, заменён; добавлен/удалён direct peer; flap-burst, армирующий hold-down; flap-state cleanup после writer-touch'а) видны RPC-читателям не позже чем через `routingSnapshotMinInterval` (1 s — порог coalescing'а, троттлящий 500 ms refresher) плюс ближайший refresh-тик, пересекающий этот порог (~500 ms), плюс время, нужное publisher'у на захват `routing.Table.t.mu` (эксклюзивный `Lock` для сборки `SnapshotIncremental`) — порядка 1–1.5 s. Это та граница, что важна для UI-дашбордов, реагирующих на изменения топологии.
- **Time-производные поля** (`expired`, `ttl_seconds`, `flap_state[].in_hold_down`) ограничены мягче. Dirty-флаг publisher срабатывает только когда writer трогает таблицу, но wall-clock timestamps, которые двигают эти поля, идут вперёд без writer-событий:
  - Маршрут с конечным TTL тихо протухает — никакого writer'а до тех пор, пока `TickTTL` (каждые 10 s) не перепишет запись. `expired` и `ttl_seconds` поэтому остаются на представлении относительно собственного `snapshot_at` снапшота, пока `TickTTL` не сделает republish; worst-case lag «маршрут протух» равен интервалу `TickTTL` (≈10 s) плюс структурная граница публикации (dirty-пометка `TickTTL` всё равно проходит через порог `routingSnapshotMinInterval` + refresh-тик, ~1–1.5 s), т.е. ≈11–11.5 s.
  - `flap_state[].in_hold_down` переключается с `true` на `false` когда `holdDownUntil` истекает — тоже не writer-событие. `TickTTL` обнуляет deadline и помечает таблицу dirty, чтобы следующий refresh опубликовал `in_hold_down=false`. Worst-case lag для истечения hold-down поэтому равен `TickTTL` interval (≈10 s) + структурная граница публикации (~1–1.5 s), т.е. ≈11–11.5 s. Армирование hold-down — это writer-событие (disconnect, который пересёк flap threshold), и оно отражается в пределах структурной границы (~1–1.5 s). Снапшот также нормализует `flap_state[].hold_down_until` до отсутствующего, когда `in_hold_down=false`, поэтому консумеры никогда не наблюдают past-timestamp deadline в паре с `in_hold_down=false`.

  Код, который обязан промптно отрабатывать TTL-протухание или истечение hold-down, должен сравнивать `ExpiresAt`/`HoldDownUntil` с `time.Now()` напрямую, а не полагаться на кэшированные поля, либо звать `routing.Table.Lookup(peer)` (per-destination, O(K)) / `routing.Table.Snapshot()` (вся таблица) для строго свежего вида.

Прочие следствия:

- Routing-чтение RPC не берёт мьютекс таблицы маршрутизации — с одним исключением: `fetchRouteLookup` дополнительно зовёт `RoutingProvider.HealthSnapshot()` на каждый запрос (короткий `t.mu.RLock` плюс копия, гейтится наличием живого маршрута у target), потому что кешированный `Snapshot.Health` сужен до подмножества `{Dead ∪ cooled}`, а его CompositeScore-ранжированию нужны полные тиры. Для `fetchRouteTable`/`fetchRouteSummary` (и для `fetchRouteLookup` на miss) writer-шторм на таблице (конвергенция announce-цикла, массовый disconnect, всплеск hop_ack) RPC не блокирует; `fetchRouteLookup` на hit может быть кратко задержан writer'ом таблицы.
- `snapshot_at` — это момент, когда кэшированный снапшот был перестроен, а не момент RPC-вызова. Два RPC внутри одного refresh-интервала могут вернуть один и тот же `snapshot_at`.
- Time-производные поля остаются самосогласованными в пределах одного ответа — каждая запись вычисляется относительно одного и того же `snapshot_at`.
- Коду, которому нужно строго свежее состояние, следует читать таблицу напрямую внутри процесса ноды; этот путь не экспонируется по RPC. File-transfer probe-ы (`file_integration.isPeerReachable`), locally-originated отправка файлов (`filerouter.Router.SendFileCommand` через `RouterConfig.RouteLookup`) и диагностический surface (`filerouter.Router.ExplainRoute`, тоже через `RouteLookup`) — все зовут `routing.Table.Lookup(peer)` для O(K) per-destination чтения, чтобы маршрут, принятый за моменты до вызова, был виден немедленно; интеграционные тесты, которым нужна полная картина, зовут `routing.Table.Snapshot()` напрямую. Transit-форвард внутри `HandleInbound` продолжает использовать кэшированный snapshot — in-flight frame уже несёт собственные metadata и ~1–1.5 с задержка там (порог coalescing'а снапшота плюс refresh-тик) безвредна.

**Оговорка — обогащение `next_hop` в `fetchRouteTable`.** Поля `next_hop.address` и `next_hop.network` не входят в снапшот маршрутизации. Они резолвятся per уникальный next-hop identity через `RoutingProvider.PeerTransport`, который в текущей реализации берёт `s.peerMu.RLock`. Writer-шторм в peer-домене поэтому всё ещё может задержать `fetchRouteTable`, хотя его чтение routing-снапшота уже lock-free. Эта `PeerTransport`-оговорка не относится к `fetchRouteSummary` и `fetchRouteLookup` — ни один из них не отдаёт live transport metadata. (`fetchRouteLookup` всё же берёт собственный `t.mu.RLock` таблицы маршрутизации, но по другой причине — per-request `HealthSnapshot()`, описанный в «Свежесть снапшота» выше, а не `PeerTransport`.) Миграция `PeerTransport` на кэшированный peer-transport снапшот отслеживается отдельно и выходит за рамки этапа routing-снапшота.

### Доступность

Все routing-команды требуют `RoutingProvider`. Когда провайдер nil (например, нода без таблицы маршрутизации), команды возвращают 503 и скрыты из вывода `help`.
