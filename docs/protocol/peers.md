# Peer Discovery & Health Protocol

## Overview

The peers protocol manages peer discovery, network connectivity, and health monitoring. It supports dynamic peer announcement, manual peer addition, and continuous health metrics collection for network diagnostics.

## Commands

### get_peers

Retrieves the list of known peers filtered by reachable network groups.

**Request Format:**
```json
{
  "type": "get_peers"
}
```

**Response Format:**
```json
{
  "type": "peers",
  "count": 3,
  "peers": [
    "192.168.1.100:9000",
    "10.0.0.50:9001",
    "203.0.113.42:9002"
  ]
}
```

**Response Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"peers"` |
| `count` | integer | Number of peer addresses returned |
| `peers` | array | List of reachable peer addresses in "ip:port" format |

**Filtering Rules:**
- Peers are filtered by reachable network groups relative to the requester
- Local/private addresses (127.0.0.1, 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16) are NEVER relayed to remote requesters
- Global/public addresses may be returned to any requester
- Link-local and loopback addresses are excluded

### announce_peer

Announces one or more peer addresses to the network, optionally promoting them in the peer list.

**Request Format:**
```json
{
  "type": "announce_peer",
  "peers": [
    "203.0.113.42:9002",
    "198.51.100.100:9003"
  ],
  "node_type": "full"
}
```

**Request Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"announce_peer"` |
| `peers` | array | List of peer addresses to announce |
| `node_type` | enum | Type of node: `"full"`, `"client"` |

**Valid Node Types:**
- `full`: Full node that relays mesh traffic
- `client`: Client node that does not relay third-party traffic

**Response Format:**
```json
{
  "type": "announce_peer_ack"
}
```

**Behavior:**
- Only known `node_type` values (`"full"`, `"client"`) are processed. Unknown types are silently ignored for forward compatibility: on inbound TCP, an `announce_peer_ack` is still sent but no peers are learned; on peer sessions, the frame is silently dropped with no ack
- **Authenticated requesters**: Can add new peer addresses. Third-party `node_type` is treated as advisory only and does not override an already known peer type. Ban/cooldown state is not cleared by `announce_peer`; dial policy remains in candidate selection
- **Unauthenticated requesters** (inbound TCP only): Cannot use `announce_peer` — the P2P auth gate rejects the command before processing
- The `peers` list is capped at 64 entries (`maxAnnouncePeers`). Excess entries beyond the cap are silently dropped
- Local addresses in the peer list are skipped/filtered out
- Newly learned addresses receive a short-lived candidate preference so the next dial selection can try them early without bypassing normal ban/cooldown filters
- On inbound TCP, `announce_peer_ack` is sent immediately after processing

### add_peer

Manually adds one or more peer addresses to the local peer list (LOCAL ONLY).

**Request Format:**
```json
{
  "type": "add_peer",
  "peers": [
    "203.0.113.42:9002"
  ]
}
```

**Request Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"add_peer"` |
| `peers` | array | List of peer addresses to add |

**Success Response Format:**
```json
{
  "type": "ok",
  "peers": [
    "203.0.113.42:9002"
  ],
  "status": "peer 203.0.113.42:9002 added (network: ipv4)"
}
```

**Error Response Format:**
```json
{
  "type": "error",
  "error": "cannot add self as peer"
}
```

**Validation Rules:**
- Not self: Cannot add the node's own address as a peer
- Not forbidden IP: Rejects reserved/invalid IP ranges
- Reachable network group: Only allows peers in reachable network groups for the node
- Port validity: Port must be 1-65535

**Post-Addition Behavior:**
- Source marked as `"manual"` in peer metadata
- Cooldown timer is reset
- Peer is flushed immediately to persistent storage (survives node crash/restart)

**Scope:**
- This is a **LOCAL ONLY** command (not network-accessible)

### fetch_peer_health

**Scope:** LOCAL ONLY — available through RPC HTTP and `handleLocalFrameDispatch`. Not available on the TCP data port; a remote peer sending this command receives `unknown_command`.

Retrieves detailed health and connectivity information for all known peers.

**Request Format:**
```json
{
  "type": "fetch_peer_health"
}
```

**Response Format:**
```json
{
  "type": "peer_health",
  "count": 2,
  "peer_health": [
    {
      "address": "203.0.113.42:64646",
      "network": "ipv4",
      "direction": "outbound",
      "state": "healthy",
      "connected": true,
      "client_version": "0.0.43",
      "client_build": 43,
      "pending_count": 0,
      "score": 80,
      "last_connected_at": "2026-03-19T12:00:00Z",
      "last_ping_at": "2026-03-19T12:00:45Z",
      "last_pong_at": "2026-03-19T12:00:46Z",
      "last_useful_send_at": "2026-03-19T12:00:30Z",
      "last_useful_receive_at": "2026-03-19T12:00:35Z",
      "consecutive_failures": 0,
      "bytes_sent": 1024000,
      "bytes_received": 2048000,
      "total_traffic": 3072000
    },
    {
      "address": "198.51.100.100:64646",
      "network": "ipv4",
      "direction": "inbound",
      "state": "degraded",
      "connected": true,
      "client_version": "0.0.42",
      "client_build": 42,
      "pending_count": 5,
      "score": 45,
      "last_connected_at": "2026-03-19T11:45:00Z",
      "last_ping_at": "2026-03-19T12:00:15Z",
      "last_pong_at": "2026-03-19T12:00:20Z",
      "last_useful_send_at": "2026-03-19T11:59:00Z",
      "last_useful_receive_at": "2026-03-19T11:58:30Z",
      "consecutive_failures": 2,
      "last_error": "timeout",
      "bytes_sent": 512000,
      "bytes_received": 256000,
      "total_traffic": 768000
    }
  ]
}
```

**Response Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"peer_health"` |
| `count` | integer | Number of peers with health data |
| `peer_health[].address` | string | Peer IP:port address |
| `peer_health[].network` | string | Network group: `ipv4`, `ipv6`, `torv3`, `torv2`, `i2p`, `cjdns`, `local`, `unknown` |
| `peer_health[].direction` | enum | `"outbound"` (initiated by us) or `"inbound"` (peer initiated) |
| `peer_health[].state` | enum | `"healthy"`, `"degraded"`, `"stalled"`, `"reconnecting"` |
| `peer_health[].connected` | boolean | Currently connected state |
| `peer_health[].client_version` | string | Remote node software version |
| `peer_health[].client_build` | integer | Monotonic build number; compare with own build to detect newer releases |
| `peer_health[].pending_count` | integer | Number of pending outbound frames for this peer |
| `peer_health[].score` | integer | Reputation score, clamped to [-50, +100] |
| `peer_health[].last_connected_at` | RFC3339 | Last successful connection timestamp |
| `peer_health[].last_disconnected_at` | RFC3339 | Last disconnection timestamp |
| `peer_health[].last_ping_at` | RFC3339 | Last ping sent timestamp |
| `peer_health[].last_pong_at` | RFC3339 | Last pong received timestamp |
| `peer_health[].last_useful_send_at` | RFC3339 | Last non-heartbeat outbound frame |
| `peer_health[].last_useful_receive_at` | RFC3339 | Last non-heartbeat inbound frame |
| `peer_health[].consecutive_failures` | integer | Count of consecutive connection failures |
| `peer_health[].last_error` | string | Most recent session error |
| `peer_health[].bytes_sent` | integer | Total bytes sent to this peer across all sessions |
| `peer_health[].bytes_received` | integer | Total bytes received from this peer across all sessions |
| `peer_health[].total_traffic` | integer | Sum of bytes_sent and bytes_received |

**Health State Definitions:**
- `healthy`: Connected, recent successful pings/messages, no errors
- `degraded`: Connected but with elevated latency or occasional failures
- `stalled`: Connected but no useful messages recently
- `reconnecting`: Attempting to re-establish connection after failure

### fetch_network_stats

**Scope:** LOCAL ONLY — available through RPC HTTP and `handleLocalFrameDispatch`. Not available on the TCP data port.

Retrieves aggregated network traffic statistics for the entire node.

**Request Format:**
```json
{
  "type": "fetch_network_stats"
}
```

**Response Format:**
```json
{
  "type": "network_stats",
  "total_bytes_sent": 10485760,
  "total_bytes_received": 20971520,
  "total_traffic": 31457280,
  "connected_peers": 5,
  "known_peers": 12,
  "peer_traffic": [
    {
      "address": "203.0.113.42:9002",
      "bytes_sent": 1024000,
      "bytes_received": 2048000,
      "total_traffic": 3072000,
      "connected": true
    },
    {
      "address": "198.51.100.100:9003",
      "bytes_sent": 512000,
      "bytes_received": 256000,
      "total_traffic": 768000,
      "connected": true
    }
  ]
}
```

**Response Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"network_stats"` |
| `total_bytes_sent` | integer | Total bytes sent across all peers (lifetime) |
| `total_bytes_received` | integer | Total bytes received across all peers (lifetime) |
| `total_traffic` | integer | Sum of sent and received bytes |
| `connected_peers` | integer | Count of currently connected peers |
| `known_peers` | integer | Count of all known peers (connected or not) |
| `peer_traffic[].address` | string | Individual peer IP:port |
| `peer_traffic[].bytes_sent` | integer | Bytes sent to this peer |
| `peer_traffic[].bytes_received` | integer | Bytes received from this peer |
| `peer_traffic[].total_traffic` | integer | Total traffic with this peer |
| `peer_traffic[].connected` | boolean | Current connection state |
| `key_hygiene` | object | Key material the node refused to use. Every one of these refusals is silent on the wire, so this block is the operator's only view of them. Absent from builds that predate it and from the lightweight `fetch_traffic_totals` reply |
| `key_hygiene.refused_trusted_contacts` | integer | Trusted contacts whose signing key was refused at startup (small-order, non-canonical, or not certifying the address); the contact stays in the trust file, its keys are not used |
| `key_hygiene.dropped_trusted_box_pairs` | integer | Trusted contacts whose signing key is good but whose stored box pair is not bound by it; the signing key is used, the box pair is not |
| `key_hygiene.unattributed_non_dm_drops` | integer | Non-DM pushes refused because the author's key is unknown (no ban to the forwarder) |
| `key_hygiene.non_dm_key_sync_passes` | integer | Key-sync passes those refusals started |
| `key_hygiene.non_dm_key_sync_skipped` | integer | Key-sync triggers the non-DM budget turned away (see `realtime.md`) |
| `key_hygiene.refused_layered_envelopes` | integer | Authentic direct messages to this node refused for good because of what their author signed under a layer profile. Counts distinct envelopes: a repeat of one already refused within 24 hours is not counted again. The author is sent a `layer_rejected` notice, within a budget (see `layered-encryption.md` §15–§16) |

The totals above are per-peer attribution (persisted health plus live verified connections) and can dip within one process — a session leaving the registry before its bytes reach health, an evicted health row. This answer carries **no** `transport` block: the monotonic socket-level byte counters are served by the in-process `fetch_traffic_totals` frame and, for other processes, by `fetchRouteSummary` → `transport_traffic` (see `docs/metrics.md`, "Transport totals").

### fetch_traffic_history

Retrieves rolling per-second traffic history collected by the metrics layer. The ring buffer holds up to 3600 samples (1 hour). Samples are returned in chronological order (oldest first).

**Request Format:**
```json
{
  "type": "fetch_traffic_history"
}
```

**Response Format:**
```json
{
  "type": "traffic_history",
  "traffic_history": {
    "interval_seconds": 1,
    "capacity": 3600,
    "count": 120,
    "samples": [
      {
        "timestamp": "2026-03-28T14:30:00Z",
        "bytes_sent_ps": 1024,
        "bytes_recv_ps": 2048,
        "total_sent": 102400,
        "total_received": 204800
      }
    ]
  }
}
```

**Response Field Descriptions:**
| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Fixed value: `"traffic_history"` |
| `traffic_history.interval_seconds` | integer | Sampling interval (always 1) |
| `traffic_history.capacity` | integer | Maximum number of samples (3600) |
| `traffic_history.count` | integer | Current number of recorded samples |
| `traffic_history.samples[].timestamp` | RFC3339 | ISO 8601 timestamp (UTC) |
| `traffic_history.samples[].bytes_sent_ps` | integer | Bytes sent delta since previous sample |
| `traffic_history.samples[].bytes_recv_ps` | integer | Bytes received delta since previous sample |
| `traffic_history.samples[].total_sent` | integer | Cumulative bytes sent at this moment |
| `traffic_history.samples[].total_received` | integer | Cumulative bytes received at this moment |

## Peer address persistence

Peer addresses discovered via `get_peers` exchange and bootstrap are persisted locally in `peers-{port}.json` (default path: `<data directory>/peers-{port}.json`, override: `CORSA_PEERS_PATH`; the data directory is the platform one listed in [privacy.md](../privacy.md#where-corsa-keeps-its-data) — under `go test` it is `.corsa` in the package's working directory, so every test that runs a node gives it its own `t.TempDir()`). The file follows a reputation-based scoring model:

- each entry stores the peer address, node type, last connection/disconnection timestamps, consecutive failure count, source tag (`bootstrap`, `peer_exchange`, `persisted`), first-seen time (`added_at`), and a numeric score
- score increases on successful TCP handshake (+10) and decreases on failure (-5) or clean disconnect (-2), clamped to [-50, +100]
- stable metadata (`node_type`, `source`, `added_at`) loaded from the file is preserved across restart+flush cycles; only newly discovered peers derive these fields from runtime state
- the file is flushed every 5 minutes during the bootstrap loop and once on graceful shutdown; `Run` waits for the flush to complete before returning
- on restart, persisted peers are merged with bootstrap peers: bootstrap entries appear first, then persisted entries in address-aging rank order; duplicates are skipped but their metadata is still used for health seeding
- the automatically learned address table has the same 500-address budget in memory and on disk; manual and bootstrap addresses are outside that budget. Admission replaces only an eligible stale automatic address, or rejects the newcomer. Saved discovery source survives restart; promoting a source never rewrites first discovery time
- on migration of an oversized older file, persisted ban/version-refusal rows are retained even if they exceed 500 automatic entries; the same restored set is kept in memory and on disk. New automatic addresses require an eligible stale replacement and cannot increase that restored count; security refusals are not discarded to meet the budget

## Peer dial prioritisation

Outgoing connection candidates are selected using score-based ordering instead of insertion order:

- `peerDialCandidates` sorts all eligible peers by score descending so that the healthiest peers are dialled first and degraded peers sink to the bottom
- a single connection failure does NOT trigger cooldown — the peer gets an immediate retry on the next bootstrap tick; starting from the second consecutive failure, exponential cooldown applies: `min(30s × 2^(failures−2), 30min)`; while the cooldown window is active (measured from `LastDisconnectedAt`), the peer is skipped
- a successful connection (`markPeerConnected`) resets `ConsecutiveFailures` to zero, immediately clearing any cooldown
- when a peer session ends (error or clean disconnect), the upstream slot is released immediately; the next `ensurePeerSessions` cycle (≤2 s) picks the best available candidate by score
- cooldown and score are evaluated against the primary peer address (the one stored in `s.peers`); fallback dial variants (e.g. same host with default port) inherit the primary's reputation so that cooldown cannot be bypassed by dialling an alternative port
- the pending outbound queue is also keyed by primary peer address, so frames queued while connected via a fallback variant are correctly flushed when any variant reconnects
- dial candidates are ordered by stale status (stale last), `min(dial_attempts, 3)` ascending, score descending, `added_at` ascending, then address ascending; the `added_at` and address tie-breakers (not raw insertion order) decide the winner when scores are equal — this also determines which peer claims a shared subnet group (/24 for public IPv4, /64 for public IPv6) under the subnet-diversity filter
- **host deduplication**: if any active connection (outbound or inbound) already exists to a given host IP, all dial candidates with the same host are skipped; this maximises fault tolerance by spreading connections across distinct hosts rather than accumulating multiple connections to the same IP
- **v2 retry backoff**: an address whose v2 attempts ended without v2 — its v1 answer refused because the peer requires v2, the fall back to v1 held after such a refusal, a TLS attempt over an opened TCP connection that ended before the identity proof verified, or a probe whose answer admitted nothing — is skipped until its v2 retry backoff runs out: 30 s, doubled per further such end, at most 30 min ([session_v2.md](session_v2.md), "A refusal on dial is not a failure of the address", "A failure before authentication is not a failure of the address either"). Unlike the failure cooldown above, it reads no failure count and changes neither score nor failures: such an end is this node's decision or one nothing authenticated, and a man in the middle can provoke it
- **subnet diversity**: at most one automatic outbound connection per subnet group — /24 for public IPv4, /64 for public IPv6. A candidate is skipped when its subnet group is already occupied by one of this node's own outbound choices — an outbound session, a dial slot in any state — or by a better-ranked candidate in the same selection pass. Inbound connections never occupy a group: the remote side chooses them, so counting them would let a remote that authenticates one inbound session from an address in a group close that whole group to this node's outbound dials. Skipped peers are reported by `list_peers` with the `same_subnet` exclude reason. There are exactly two deliberate exemptions:
  - **operator `add_peer`** bypasses candidate filtering entirely (immediate dial via `ManualPeerRequested`), so an operator can deliberately connect to several nodes inside one subnet. Startup bootstrap priming does **not** get this bypass — compiled/default bootstrap peers are registered through the same add-peer bookkeeping but dialled through the regular candidate path, so a bootstrap list with several nodes in one /24 still opens only one connection;
  - **non-routable addresses** (loopback, RFC 1918, ULA, CGNAT, link-local) and non-IP hosts (`.onion`, `.i2p`, hostnames) carry no subnet group. This matters only in `AllowPrivatePeers` (dev/LAN) mode — without it private addresses never become automatic candidates at all — and in that mode stacking several same-subnet private connections is intended: LAN/dev clusters legitimately co-locate many nodes inside one private subnet.

## Address aging and admission

`peers-{port}.json` v5 stores `dial_attempts` (failures since the last admissible outbound session, saturated at 255), `last_dial_attempt_at`, and `last_session_at` in the existing address entry. `added_at` is first discovery and is unchanged by announcements, source promotion, and operator retries. On migration from v4, the old `last_connected_at` is conservatively reused as historical success: that field did not record direction and is **not** evidence of an outbound session. Absent discovery time is set on load.

One connection-manager dial, including its address ladder, can add at most one failure to the primary address. A remote busy refusal, failed TCP/TLS/proof or probe, refusal of a v1 answer, wrong endpoint identity, self identity, and incompatible version count when the dial actually reached the endpoint. Score policy is separate: a busy or unauthenticated refusal does not lower score. Cancellation, shutdown, local preparation errors, exhausted local budget or pin capacity, missing/unreachable proxy, and waits for backoff or pin room do not add failures. An earlier real failed branch still counts when a later branch is refused locally. If the same ladder succeeds, its result is successful; a later remote setup failure adds one failure, whereas local disposal does not.

Only a fully set up, admissible, published **outbound** session resets `dial_attempts` and writes `last_session_at` for the exact endpoint dialled, after pin and expected-identity checks. TCP connect, transport handshake, and inbound sessions (including proven v2) cannot reset it. Success at B does not reset A even if health aliases or identity group them together; an untracked synthetic fallback has no address history to reset. A successful fallback still records the primary ladder's attempt time, so stale A cannot bypass pacing. An explicit operator `add_peer` authorizes one immediate retry without changing discovery or success history; announcements and automatic bootstrap priming do not authorize it.

Initial **operational parameters**, not proven security boundaries:

- Never worked: at least 3 failures and at least 6 hours since first discovery.
- Worked before: at least 10 failures since success and at least 7 days since that success.
- Stale addresses are ranked last and retried at most once per 6 hours plus a stable per-address/per-attempt jitter of 0–36 minutes. The gate applies at the common CM dial entry, including retries of an existing slot. Each fourth candidate-selection pass reserves one due previously working address, rotating by endpoint, so a stream of new addresses cannot starve their rechecks.

Addresses are evicted **only when admitting a new automatic address into a full table**. There is no periodic deletion by score or after 30 days. Only stale automatic entries qualify; active sessions, in-flight dials, manual/bootstrap/connect-only targets and active version lockouts or bans are protected. A just-attempted address has a one-minute eviction grace. Victims are chosen by never-worked first, more failures first, oldest discovery/success first, then endpoint. If none qualifies, admission is rejected. Eviction removes address bookkeeping and undeliverable pending frames, but retains security-store pins, endpoint bindings, and downgrade marks. Aging attempts use the periodic five-minute save; session success and eviction mark state dirty for the existing debounced save.

## Stale inbound connection cleanup

When internet drops, TCP sockets may linger for minutes due to OS-level retransmission timeouts — even after the heartbeat has declared the peer `stalled`. These zombie connections occupy a slot in `inboundConns` and block outbound dial attempts to the same host (because `connectedHostsLocked` would see the host as already connected).

The `evictStaleInboundConns` sweep runs on every bootstrap tick (~2 s) and force-closes inbound TCP connections on which no frame has arrived for `inboundSessionIdleTimeout` (2 min 45 s, per-connection `lastActivity`; the read loop's own deadline for a session's next frame is the same bound). This frees the host slot so the remote peer's retry loop can re-establish the connection. Additionally, `connectedHostsLocked` excludes stalled inbound connections when computing the set of connected hosts — allowing `peerDialCandidates` to attempt a fresh outbound connection to the same host without waiting for the zombie socket to time out.

Only an authenticated peer connection reserves its host: `connectedHostsLocked` counts an inbound connection once it is tracked, i.e. it completed authentication (v1 `auth_session` or v2 `session_proof`). A silent socket (a probe, a scanner), a hello without auth and an unfinished handshake do not block outbound dials to the host, because only the closing of a tracked connection emits the `InboundClosed` hint and the exclusion would otherwise last until the next periodic fill (30 s). See [routing.md](../routing.md), "Which connections reserve a host".

Recovery timeline after internet outage:

1. Heartbeat detects unresponsive peer within ~2 min 14 s on the dialler's side (75 s + 14 s jitter + 45 s pong timeout); the listener closes the session after 2 min 45 s without a frame (`inboundSessionIdleTimeout`)
2. Peer health transitions to `stalled`
3. Next bootstrap tick force-closes the zombie TCP socket and unblocks the host slot
4. Remote peer's retry loop (or local outbound retry) re-establishes the connection

## Mesh learning (peer sync on session establishment)

`syncPeerSession` runs once per outbound session, immediately after the handshake completes and before `servePeerSession` enters its event-driven main loop.  Whether this one-shot sync includes `get_peers` is decided by the caller from the node's `AggregateStatusSnapshot`: `shouldRequestPeers()` returns `false` once the node is `Healthy`, so steady-state reconnects do not re-issue `get_peers` against every peer.  `fetch_contacts` and pending-frame flush run regardless — only the peer-exchange step is conditional.  See [peer-discovery-conditional-get-peers.ru.md](../peer-discovery-conditional-get-peers.ru.md) for the full policy and design rationale.

## Onion address support

Peer addresses may be `.onion` hostnames (Tor hidden services). When `CORSA_PROXY` is set to a SOCKS5 proxy address (e.g. `127.0.0.1:9050`), the node routes all `.onion` peer connections through the proxy:

- only valid `.onion` addresses are accepted: Tor v3 (56 base32 characters) and v2 (16 base32 characters, deprecated); malformed `.onion` hostnames are rejected during `normalizePeerAddress`
- `.onion` addresses are accepted as-is in the advertised address field; standard IP-based validation and forbidden-IP checks are bypassed for `.onion` hosts
- the SOCKS5 handshake uses `ATYP=0x03` (domain name) so the proxy resolves the `.onion` address, not the local node
- if no `CORSA_PROXY` is configured, `.onion` peer addresses are stored but excluded from dial candidates to avoid constant failed connection attempts
- non-`.onion` addresses continue to use direct TCP connections regardless of proxy configuration
- every outbound socket goes through this one rule — the connection manager's sessions, the `syncPeer` recovery dial and the `push_notice` fallback alike
- whether a name is an overlay name is decided by its top-level domain alone (`.onion`, `.i2p`; any case; the trailing dot of a fully qualified name ignored), not by the validator above: such a name is never dialled or resolved locally. A valid one goes to the proxy in its canonical form; one the validator rejects (`www.<v3>.onion`, an onion name of the wrong length, `foo.i2p` that is not `.b32.i2p`) is refused before any socket. Such names reach a node from other peers, so this holds for addresses the node did not choose
- the proxy is mandatory for an overlay address: when it cannot be reached the attempt ends with an error, never with a direct connection; an overlay address with no `CORSA_PROXY` is refused before any socket is opened
- the dial's context bounds the SOCKS5 handshake too: a cancelled dial closes its socket at once instead of waiting for the proxy's answer until the timeout

**Inbound onion connections.** The node's onion service forwards to its single listener, so every inbound onion connection arrives from loopback. Loopback sources are admitted by the loopback inbound class instead of the per-IP bounds: at most 64 connections held at once and 100 new ones in any 10 s for every loopback source together, 16 of the node's 64 v2 handshakes, and no IP ban — a violation closes the connection, or on a v2 session scores the identity it proved ([network_security.md](network_security.md), §1a; the numbers are to be checked by measurement before release). A local process on the same machine falls into the same class.

## Peer State Lifecycle Diagram

```mermaid
stateDiagram-v2
  [*] --> Unknown: Peer discovered
  Unknown --> Connecting: Initiate connection
  Connecting --> Connected: Connection established
  Connected --> Healthy: Normal operation
  Healthy --> Degraded: Latency/failures detected
  Degraded --> Stalled: No useful traffic
  Stalled --> Reconnecting: Attempt reconnection
  Reconnecting --> Connected: Reconnection successful
  Healthy --> Reconnecting: Unexpected disconnect
  Degraded --> [*]: Peer removed
  Reconnecting --> [*]: Connection timeout
```

**Diagram: Peer Connection State Lifecycle**

## Network Architecture Diagram

```mermaid
graph TB
  LocalNode["Local Node<br/>Port 9000"]

  Peer1["Full Node<br/>203.0.113.42:9002<br/>Healthy"]
  Peer2["Light Client<br/>198.51.100.100:9003<br/>Degraded"]
  Peer3["Archive Node<br/>192.0.2.10:9004<br/>Stalled"]

  LocalNode -->|Outbound| Peer1
  LocalNode -->|Outbound| Peer2
  Peer3 -->|Inbound| LocalNode

  style LocalNode fill:#99ccff
  style Peer1 fill:#99ff99
  style Peer2 fill:#ffcc99
  style Peer3 fill:#ff9999
```

**Diagram: Peer Network Topology**

## Implementation Notes

1. **Network Group Filtering**: When responding to remote `get_peers` requests, filter addresses by network reachability (don't leak private IPs)

2. **Authenticated Promotion**: Peers announced by authenticated requesters are learned as addresses only; third-party `node_type` stays advisory, bans/cooldowns stay untouched, and truly new addresses only get a short-lived candidate preference

3. **Persistent Manual Peers**: Peers added via `add_peer` are marked with source `"manual"` and flushed to disk immediately, surviving restarts

4. **Health Decay**: States transition from `healthy` → `degraded` → `stalled` based on timing thresholds for last successful messages/pings

5. **Error Accumulation**: `consecutive_failures` increments on each failed request and resets on successful message exchange

6. **Traffic Accounting**: `bytes_sent/received` are cumulative and never reset during a node lifetime (for session stats, subtract previous snapshots)

## Reserved overlay capability names

`overlay_find_node_v1` and `overlay_responder_v1` are reserved typed capability names, accepted by the capability parser but **inactive**. This build does not advertise them in legacy or v2 hello/welcome or in its signed self record. No overlay dtype or frame is enabled by reserving these names; the released dtype set remains unchanged.


---

# Протокол Открытия Одноранговых Узлов и Здоровья

## Обзор

Протокол одноранговых узлов управляет открытием одноранговых узлов, сетевой подключаемостью и мониторингом здоровья. Он поддерживает динамическое объявление одноранговых узлов, ручное добавление одноранговых узлов и непрерывный сбор метрик здоровья для диагностики сети.

## Команды

### get_peers

Получает список известных одноранговых узлов, отфильтрованный по достижимым группам сетей.

**Формат запроса:**
```json
{
  "type": "get_peers"
}
```

**Формат ответа:**
```json
{
  "type": "peers",
  "count": 3,
  "peers": [
    "192.168.1.100:9000",
    "10.0.0.50:9001",
    "203.0.113.42:9002"
  ]
}
```

**Описание полей ответа:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"peers"` |
| `count` | целое число | Количество возвращаемых адресов одноранговых узлов |
| `peers` | массив | Список достижимых адресов одноранговых узлов в формате "ip:port" |

**Правила фильтрации:**
- Одноранговые узлы фильтруются по достижимым группам сетей относительно запрашивающего
- Локальные/частные адреса (127.0.0.1, 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16) НИКОГДА не передаются удаленным запрашивающим
- Глобальные/общедоступные адреса могут быть возвращены любому запрашивающему
- Адреса канального уровня и замыкания на себя исключены

### announce_peer

Объявляет один или несколько адресов одноранговых узлов сети, опционально повышая их в списке одноранговых узлов.

**Формат запроса:**
```json
{
  "type": "announce_peer",
  "peers": [
    "203.0.113.42:9002",
    "198.51.100.100:9003"
  ],
  "node_type": "full"
}
```

**Описание полей запроса:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"announce_peer"` |
| `peers` | массив | Список адресов одноранговых узлов для объявления |
| `node_type` | перечисление | Тип узла: `"full"`, `"client"` |

**Допустимые типы узлов:**
- `full`: Полный узел, ретранслирующий mesh-трафик
- `client`: Клиентский узел, не ретранслирующий чужой трафик

**Формат ответа:**
```json
{
  "type": "announce_peer_ack"
}
```

**Поведение:**
- Обрабатываются только известные значения `node_type` (`"full"`, `"client"`). Неизвестные типы молча игнорируются для прямой совместимости: на inbound TCP отправляется `announce_peer_ack`, но пиры не запоминаются; на peer-сессиях фрейм молча отбрасывается без ack
- **Аутентифицированные запрашивающие**: Могут добавлять новые peer-адреса. Сторонний `node_type` считается только подсказкой и не переопределяет уже известный тип пира. `announce_peer` не снимает ban/cooldown; политика дозвона остаётся в выборе кандидатов
- **Неаутентифицированные запрашивающие** (только inbound TCP): Не могут использовать `announce_peer` — auth gate P2P отклоняет команду до обработки
- Список `peers` ограничен 64 записями (`maxAnnouncePeers`). Записи сверх лимита молча отбрасываются
- Локальные адреса в списке пиров пропускаются/фильтруются
- Новые адреса получают краткоживущий приоритет в списке кандидатов, чтобы следующий выбор для дозвона мог попробовать их раньше, не обходя обычные ban/cooldown-фильтры
- На inbound TCP `announce_peer_ack` отправляется немедленно после обработки

### add_peer

Вручную добавляет один или несколько адресов одноранговых узлов в локальный список одноранговых узлов (ТОЛЬКО ЛОКАЛЬНО).

**Формат запроса:**
```json
{
  "type": "add_peer",
  "peers": [
    "203.0.113.42:9002"
  ]
}
```

**Описание полей запроса:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"add_peer"` |
| `peers` | массив | Список адресов одноранговых узлов для добавления |

**Формат успешного ответа:**
```json
{
  "type": "ok",
  "peers": [
    "203.0.113.42:9002"
  ],
  "status": "peer 203.0.113.42:9002 added (network: ipv4)"
}
```

**Формат ошибки ответа:**
```json
{
  "type": "error",
  "error": "cannot add self as peer"
}
```

**Правила валидации:**
- Не сам: Не может добавить собственный адрес узла как одноранговый узел
- Не запрещенный IP: Отклоняет зарезервированные/недопустимые диапазоны IP
- Достижимая группа сетей: Позволяет только одноранговые узлы в достижимых группах сетей для узла
- Допустимость портов: Порт должен быть 1-65535

**Поведение после добавления:**
- Источник отмечен как `"manual"` в метаданных одноранговых узлов
- Таймер cooldown сброшен
- Одноранговый узел немедленно загружен в постоянное хранилище (сохраняется при сбое/перезагрузке узла)

**Область:**
- Это команда **ТОЛЬКО ЛОКАЛЬНОГО** использования (не доступна через сеть)

### fetch_peer_health

**Область:** ТОЛЬКО ЛОКАЛЬНО — доступна через RPC HTTP и `handleLocalFrameDispatch`. Недоступна на TCP data port; удалённый пир получит `unknown_command`.

Получает подробную информацию о здоровье и подключаемости для всех известных одноранговых узлов.

**Формат запроса:**
```json
{
  "type": "fetch_peer_health"
}
```

**Формат ответа:**
```json
{
  "type": "peer_health",
  "count": 2,
  "peer_health": [
    {
      "address": "203.0.113.42:64646",
      "network": "ipv4",
      "direction": "outbound",
      "state": "healthy",
      "connected": true,
      "client_version": "0.0.43",
      "client_build": 43,
      "pending_count": 0,
      "score": 80,
      "last_connected_at": "2026-03-19T12:00:00Z",
      "last_ping_at": "2026-03-19T12:00:45Z",
      "last_pong_at": "2026-03-19T12:00:46Z",
      "last_useful_send_at": "2026-03-19T12:00:30Z",
      "last_useful_receive_at": "2026-03-19T12:00:35Z",
      "consecutive_failures": 0,
      "bytes_sent": 1024000,
      "bytes_received": 2048000,
      "total_traffic": 3072000
    },
    {
      "address": "198.51.100.100:64646",
      "network": "ipv4",
      "direction": "inbound",
      "state": "degraded",
      "connected": true,
      "client_version": "0.0.42",
      "client_build": 42,
      "pending_count": 5,
      "score": 45,
      "last_connected_at": "2026-03-19T11:45:00Z",
      "last_ping_at": "2026-03-19T12:00:15Z",
      "last_pong_at": "2026-03-19T12:00:20Z",
      "last_useful_send_at": "2026-03-19T11:59:00Z",
      "last_useful_receive_at": "2026-03-19T11:58:30Z",
      "consecutive_failures": 2,
      "last_error": "timeout",
      "bytes_sent": 512000,
      "bytes_received": 256000,
      "total_traffic": 768000
    }
  ]
}
```

**Описание полей ответа:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"peer_health"` |
| `count` | целое число | Количество одноранговых узлов с данными о здоровье |
| `peer_health[].address` | строка | Адрес однорангового узла IP:port |
| `peer_health[].network` | строка | Группа сети: `ipv4`, `ipv6`, `torv3`, `torv2`, `i2p`, `cjdns`, `local`, `unknown` |
| `peer_health[].direction` | перечисление | `"outbound"` (инициирован нами) или `"inbound"` (инициирован одноранговым узлом) |
| `peer_health[].state` | перечисление | `"healthy"`, `"degraded"`, `"stalled"`, `"reconnecting"` |
| `peer_health[].connected` | логическое значение | Текущее состояние подключения |
| `peer_health[].client_version` | строка | Версия программного обеспечения удалённого узла |
| `peer_health[].client_build` | целое число | Монотонный номер сборки; сравнение с собственным определяет наличие обновлений |
| `peer_health[].pending_count` | целое число | Количество ожидающих исходящих фреймов для этого узла |
| `peer_health[].score` | целое число | Оценка репутации, ограничена диапазоном [-50, +100] |
| `peer_health[].last_connected_at` | RFC3339 | Последняя успешная временная метка подключения |
| `peer_health[].last_disconnected_at` | RFC3339 | Последняя временная метка отключения |
| `peer_health[].last_ping_at` | RFC3339 | Последняя временная метка отправки пинга |
| `peer_health[].last_pong_at` | RFC3339 | Последняя временная метка получения понга |
| `peer_health[].last_useful_send_at` | RFC3339 | Последний не-heartbeat исходящий фрейм |
| `peer_health[].last_useful_receive_at` | RFC3339 | Последний не-heartbeat входящий фрейм |
| `peer_health[].consecutive_failures` | целое число | Количество последовательных неудачных подключений |
| `peer_health[].last_error` | строка | Последняя ошибка сессии |
| `peer_health[].bytes_sent` | целое число | Всего отправлено байт этому узлу за все сессии |
| `peer_health[].bytes_received` | целое число | Всего получено байт от этого узла за все сессии |
| `peer_health[].total_traffic` | целое число | Сумма bytes_sent и bytes_received |

**Определения состояния здоровья:**
- `healthy`: Подключено, недавние успешные пинги/сообщения, нет ошибок
- `degraded`: Подключено, но с повышенной латентностью или периодическими сбоями
- `stalled`: Подключено, но нет полезных сообщений в последнее время
- `reconnecting`: Попытка восстановления подключения после сбоя

### fetch_network_stats

**Область:** ТОЛЬКО ЛОКАЛЬНО — доступна через RPC HTTP и `handleLocalFrameDispatch`. Недоступна на TCP data port.

Получает совокупную статистику сетевого трафика для всего узла.

**Формат запроса:**
```json
{
  "type": "fetch_network_stats"
}
```

**Формат ответа:**
```json
{
  "type": "network_stats",
  "total_bytes_sent": 10485760,
  "total_bytes_received": 20971520,
  "total_traffic": 31457280,
  "connected_peers": 5,
  "known_peers": 12,
  "peer_traffic": [
    {
      "address": "203.0.113.42:9002",
      "bytes_sent": 1024000,
      "bytes_received": 2048000,
      "total_traffic": 3072000,
      "connected": true
    },
    {
      "address": "198.51.100.100:9003",
      "bytes_sent": 512000,
      "bytes_received": 256000,
      "total_traffic": 768000,
      "connected": true
    }
  ]
}
```

**Описание полей ответа:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"network_stats"` |
| `total_bytes_sent` | целое число | Всего отправлено байт через все одноранговые узлы (за жизненный цикл) |
| `total_bytes_received` | целое число | Всего получено байт через все одноранговые узлы (за жизненный цикл) |
| `total_traffic` | целое число | Сумма отправленных и полученных байт |
| `connected_peers` | целое число | Количество в данный момент подключенных одноранговых узлов |
| `known_peers` | целое число | Количество всех известных одноранговых узлов (подключено или нет) |
| `peer_traffic[].address` | строка | Индивидуальный адрес одноранговой узла IP:port |
| `peer_traffic[].bytes_sent` | целое число | Отправлено байт этому одноранговому узлу |
| `peer_traffic[].bytes_received` | целое число | Получено байт от этого одноранговой узла |
| `peer_traffic[].total_traffic` | целое число | Общий трафик с этим одноранговым узлом |
| `peer_traffic[].connected` | логическое значение | Текущее состояние подключения |
| `key_hygiene` | объект | Ключевой материал, который узел отказался использовать. Все эти отказы на проводе молчаливы, поэтому этот блок — единственный способ оператору их увидеть. Отсутствует у сборок, которые его не знают, и в облегчённом ответе `fetch_traffic_totals` |
| `key_hygiene.refused_trusted_contacts` | целое число | Доверенные контакты, чей ключ подписи отвергнут при старте (малого порядка, неканонический или не удостоверяющий адрес); контакт остаётся в trust-файле, его ключи не используются |
| `key_hygiene.dropped_trusted_box_pairs` | целое число | Доверенные контакты с годным ключом подписи, но с сохранённой box-парой, которую он не привязал; ключ подписи используется, box-пара — нет |
| `key_hygiene.unattributed_non_dm_drops` | целое число | Не-DM-пуши, отвергнутые из-за неизвестного ключа автора (пересылающему бан не начисляется) |
| `key_hygiene.non_dm_key_sync_passes` | целое число | Проходы синхронизации ключей, запущенные этими отказами |
| `key_hygiene.non_dm_key_sync_skipped` | целое число | Поводы для синхронизации, отклонённые бюджетом не-DM (см. `realtime.md`) |
| `key_hygiene.refused_layered_envelopes` | целое число | Подлинные личные сообщения этому узлу, окончательно отвергнутые из-за того, что автор подписал под профилем слоя. Считаются различные конверты: повтор уже отвергнутого в течение 24 часов не считается снова. Автору отправляется уведомление `layer_rejected` в пределах бюджета (см. `layered-encryption.md` §15–§16) |

Итоги выше — атрибуция по пирам (persisted health плюс живые проверенные соединения), и внутри одного процесса они могут проседать: сессия покидает реестр раньше, чем её байты попадают в health; вытесняется health-запись. Блока `transport` в этом ответе **нет**: монотонные счётчики байтов уровня сокета отдаёт кадр `fetch_traffic_totals` внутри процесса, а другим процессам — `fetchRouteSummary` → `transport_traffic` (см. `docs/metrics.md`, «Транспортные итоги»).

### fetch_traffic_history

Возвращает посекундную историю трафика, собираемую слоем метрик. Кольцевой буфер вмещает до 3600 семплов (1 час). Семплы возвращаются в хронологическом порядке (от старых к новым).

**Формат запроса:**
```json
{
  "type": "fetch_traffic_history"
}
```

**Формат ответа:**
```json
{
  "type": "traffic_history",
  "traffic_history": {
    "interval_seconds": 1,
    "capacity": 3600,
    "count": 120,
    "samples": [
      {
        "timestamp": "2026-03-28T14:30:00Z",
        "bytes_sent_ps": 1024,
        "bytes_recv_ps": 2048,
        "total_sent": 102400,
        "total_received": 204800
      }
    ]
  }
}
```

**Описание полей ответа:**
| Поле | Тип | Описание |
|------|-----|---------|
| `type` | строка | Фиксированное значение: `"traffic_history"` |
| `traffic_history.interval_seconds` | целое число | Интервал сбора (всегда 1) |
| `traffic_history.capacity` | целое число | Максимальное количество семплов (3600) |
| `traffic_history.count` | целое число | Текущее количество записанных семплов |
| `traffic_history.samples[].timestamp` | RFC3339 | Временная метка ISO 8601 (UTC) |
| `traffic_history.samples[].bytes_sent_ps` | целое число | Дельта байт отправленных с предыдущего семпла |
| `traffic_history.samples[].bytes_recv_ps` | целое число | Дельта байт полученных с предыдущего семпла |
| `traffic_history.samples[].total_sent` | целое число | Кумулятивные байты отправленные на этот момент |
| `traffic_history.samples[].total_received` | целое число | Кумулятивные байты полученные на этот момент |

## Персистенция адресов пиров

Адреса пиров, обнаруженные через обмен `get_peers` и bootstrap, сохраняются локально в `peers-{port}.json` (путь по умолчанию: `<каталог данных>/peers-{port}.json`, переопределение: `CORSA_PEERS_PATH`; каталог данных — платформенный, см. [privacy.md](../privacy.md#где-corsa-хранит-данные); под `go test` это `.corsa` в рабочем каталоге пакета, поэтому каждый тест, запускающий ноду, задаёт ей собственный `t.TempDir()`). Файл использует репутационную модель scoring:

- каждая запись хранит адрес пира, тип ноды, временные метки последнего подключения/отключения, число последовательных ошибок, тег источника (`bootstrap`, `peer_exchange`, `persisted`), время первого обнаружения (`added_at`) и числовой score
- score увеличивается при успешном TCP-рукопожатии (+10) и уменьшается при ошибке (-5) или чистом отключении (-2), зажат в диапазоне [-50, +100]
- стабильные метаданные (`node_type`, `source`, `added_at`) загруженные из файла сохраняются через циклы restart+flush; только для вновь обнаруженных пиров эти поля вычисляются из runtime-состояния
- файл сбрасывается на диск каждые 5 минут в bootstrap loop и один раз при graceful shutdown; `Run` дожидается завершения flush перед возвратом
- при перезапуске персистированные пиры мержатся с bootstrap: записи bootstrap идут первыми, затем персистированные по приоритету старения адресов; дубликаты пропускаются, но их метаданные используются для инициализации health
- автоматически полученные адреса имеют одинаковый лимит 500 в памяти и файле; операторские/bootstrap в него не входят; замена возможна только для допустимого устаревшего адреса, иначе новый адрес отклоняется
- при миграции переполненного старого файла записи бана/version-refusal сохраняются даже сверх 500 автоматических адресов; восстановленный набор одинаков в памяти и файле. Новые автоматические адреса требуют допустимой устаревшей замены и не увеличивают восстановленный размер; защитные отказы ради лимита не удаляются

## Приоритизация пиров при подключении

Кандидаты для исходящих соединений выбираются с score-based сортировкой вместо порядка вставки:

- `peerDialCandidates` сортирует всех доступных пиров по score по убыванию, чтобы самые здоровые пиры подключались первыми, а проблемные опускались вниз
- одна ошибка подключения НЕ включает cooldown — пир получает немедленную повторную попытку на следующем тике bootstrap; начиная со второй подряд ошибки действует экспоненциальный cooldown: `min(30с × 2^(failures−2), 30мин)`; пока окно cooldown активно (от момента `LastDisconnectedAt`), пир пропускается
- успешное подключение (`markPeerConnected`) сбрасывает `ConsecutiveFailures` в ноль, немедленно снимая cooldown
- при завершении пир-сессии (ошибка или чистое отключение) upstream-слот освобождается немедленно; следующий цикл `ensurePeerSessions` (≤2 с) выбирает лучшего кандидата по score
- cooldown и score вычисляются по основному адресу пира (тому, что хранится в `s.peers`); fallback-варианты (тот же хост с портом по умолчанию) наследуют репутацию основного, чтобы cooldown нельзя было обойти попыткой подключения на альтернативный порт
- очередь исходящих pending-фреймов также привязана к основному адресу пира, поэтому фреймы, поставленные в очередь через fallback-вариант, корректно отправляются при переподключении через любой вариант
- кандидаты упорядочены по устареванию (устаревшие последними), `min(dial_attempts, 3)` по возрастанию, score по убыванию, `added_at` по возрастанию и адресу; при равных score победителя определяют тай-брейки по `added_at` и адресу (а не сырой порядок вставки) — это же правило решает, какой пир займёт общую группу подсети (/24 для публичного IPv4, /64 для публичного IPv6) под фильтром разнообразия подсетей
- **дедупликация по хосту**: если к данному IP-хосту уже есть активное соединение (исходящее или входящее), все кандидаты с тем же хостом пропускаются; это максимизирует отказоустойчивость за счёт распределения соединений по разным хостам, а не накопления нескольких соединений к одному IP
- **отступ повторов v2**: адрес, попытки v2 к которому закончились без v2 — его ответ v1 отвергнут, потому что собеседнику нужен v2, после такого отказа задержан откат на v1, попытка TLS по открытому TCP-соединению закончилась до проверки доказательства identity или ответ на пробу ничего не допустил, — пропускается, пока не истечёт его отступ повторов v2: 30 с, удвоение на каждый следующий такой исход, не больше 30 мин ([session_v2.md](session_v2.md), «Отказ на дозвоне — не неудача адреса», «Неудача до аутентификации — тоже не неудача адреса»). В отличие от охлаждения за неудачи выше он не читает счётчик неудач и не меняет ни рейтинг, ни неудачи: такой исход — решение этого узла или то, что никто не аутентифицировал, и посредник может вызвать его когда угодно
- **разнообразие подсетей**: не более одного автоматического исходящего соединения на группу подсети — /24 для публичного IPv4, /64 для публичного IPv6. Кандидат пропускается, если его группа уже занята собственным исходящим выбором ноды — исходящей сессией, слотом дозвона в любом состоянии — или кандидатом с лучшим рангом в том же проходе отбора. Входящие соединения группу не занимают никогда: их выбирает удалённая сторона, и их учёт позволил бы удалённой стороне, аутентифицировавшей одну входящую сессию с адреса в группе, закрыть всю эту группу для исходящих дозвонов ноды. Пропущенные пиры видны в `list_peers` с причиной исключения `same_subnet`. Существует ровно два намеренных исключения:
  - **операторский `add_peer`** полностью обходит фильтрацию кандидатов (немедленный dial через `ManualPeerRequested`), так что оператор может намеренно подключиться к нескольким нодам внутри одной подсети. Стартовый bootstrap-прайминг этот обход **не** получает: вшитые/дефолтные bootstrap-пиры регистрируются через ту же add-peer-логику, но dial идёт по обычному кандидатскому пути, поэтому bootstrap-список с несколькими нодами в одном /24 всё равно открывает только одно соединение;
  - **немаршрутизируемые адреса** (loopback, RFC 1918, ULA, CGNAT, link-local) и не-IP хосты (`.onion`, `.i2p`, hostname) не получают группу подсети. Это имеет значение только в режиме `AllowPrivatePeers` (dev/LAN) — без него приватные адреса вообще не становятся автоматическими кандидатами — и в этом режиме накопление нескольких соединений в одной приватной подсети намеренно: LAN/dev-кластеры легитимно размещают много нод в одной подсети.

## Старение адресов и допуск в таблицу

Файл `peers-{port}.json` v5 хранит в существующей записи адреса `dial_attempts` (неудачи после последней допустимой исходящей сессии, максимум 255), `last_dial_attempt_at` и `last_session_at`. `added_at` — первое обнаружение: анонсы, Promote и повтор оператора его не меняют. При миграции v4 прежний `last_connected_at` консервативно принимается за исторический успех; направление там не записывалось, поэтому это **не** доказательство исходящей сессии. Отсутствующее время обнаружения задаётся при загрузке. Источник Manual/Bootstrap сохраняется после рестарта.

Один дозвон CM вместе с лестницей адресов добавляет не более одной неудачи основному адресу. Считаются реально выполненные сетевые попытки: отказ занятого слушателя, неудачи TCP/TLS/proof/пробы, отказ v1-ответа, другая или собственная identity, несовместимая версия. Старение независимо от score: busy и неаутентифицированный отказ score не снижают. Отмена/остановка, локальная ошибка подготовки, нехватка бюджета или pin store, отсутствие/недоступность прокси, ожидание backoff или места для pin не увеличивают счётчик. Реальная неудача ранней ветви учитывается, даже если последняя ветвь отклонена локально. Успешная лестница имеет успешный итог; последующая удалённая неудача setup даёт одну неудачу, локальное вытеснение — нет.

Сбрасывает счётчик и обновляет `last_session_at` только полностью подготовленная допустимая опубликованная **исходящая** сессия, после pin и проверки ожидаемой identity, по точно набранному endpoint. TCP-connect, транспортное рукопожатие и входящая сессия (включая доказанную v2) не сбрасывают историю. Успех на B не сбрасывает A той же identity или health-alias; у синтетического fallback без записи нет отдельной истории для сброса. Успешный fallback всё равно фиксирует время дозвона основной лестницы, сохраняя ограничение частоты A. Явный операторский `add_peer` разрешает один немедленный повтор, сохраняя историю обнаружения и успеха; анонсы и автоматический bootstrap-прайминг такого разрешения не дают.

Начальные **эксплуатационные параметры**, а не доказанные границы безопасности:

- Никогда не работавший адрес: не менее 3 неудач и возраст не менее 6 ч.
- Ранее работавший: не менее 10 неудач после успеха и не менее 7 суток без успеха.
- Устаревшие идут последними; повтор — не чаще раза в 6 ч плюс стабильный разброс 0–36 мин по адресу и времени попытки. Общий вход дозвона CM проверяет это и при повторе существующего слота. Каждый четвёртый отбор резервирует один подошедший по времени ранее работавший адрес с ротацией endpoint: поток новых адресов не вытесняет их из повторных проверок навсегда.

Вытеснение происходит **только при приёме нового автоматического адреса в полную таблицу**. Периодического удаления по score или через 30 суток нет. Подходят лишь устаревшие автоматические адреса; активные сессии, выполняемые дозвоны, операторские/bootstrap/connect-only адреса, действующие баны и version lockout защищены. После попытки действует минута защиты от вытеснения. Порядок жертв: никогда не работавшие, больше неудач, более старое обнаружение/успех, endpoint. Нет допустимой жертвы — новый адрес отклоняется. Чистятся адресные метаданные и недоставляемые pending-фреймы; pin, привязки endpoint и запреты downgrade сохраняются. Попытки сохраняет периодическая запись раз в 5 мин; успех сессии и вытеснение помечают состояние dirty для существующей отложенной записи.

## Очистка зависших inbound-соединений

При потере интернета TCP-сокеты могут оставаться «живыми» минуты из-за тайм-аутов ретрансмиссии на уровне ОС — даже после того, как heartbeat объявил пир `stalled`. Эти зомби-соединения занимают слот в `inboundConns` и блокируют исходящие попытки подключения к тому же хосту (потому что `connectedHostsLocked` видит хост как уже подключённый).

Очистка `evictStaleInboundConns` выполняется на каждом тике bootstrap (~2 с) и принудительно закрывает inbound TCP-соединения, на которые не приходило ни одного фрейма `inboundSessionIdleTimeout` (2 мин 45 с, per-connection `lastActivity`; собственный дедлайн цикла чтения на следующий фрейм сессии — та же граница). Это освобождает слот хоста, чтобы retry-цикл удалённого пира мог восстановить соединение. Кроме того, `connectedHostsLocked` исключает зависшие inbound-соединения при вычислении набора подключённых хостов — позволяя `peerDialCandidates` попытаться установить новое исходящее соединение к тому же хосту, не дожидаясь тайм-аута зомби-сокета.

Хост резервирует только аутентифицированное peer-соединение: `connectedHostsLocked` учитывает inbound-соединение, когда оно стало tracked, т.е. завершило аутентификацию (v1 `auth_session` или v2 `session_proof`). Молчащий сокет (проба, сканер), hello без auth и незавершённое рукопожатие не блокируют исходящие дозвоны к хосту: hint `InboundClosed` эмитит только закрытие tracked-соединения, и иначе исключение длилось бы до следующего периодического fill (30 с). См. [routing.md](../routing.md), «Какие соединения резервируют хост».

Таймлайн восстановления после обрыва интернета:

1. Heartbeat обнаруживает неотвечающий пир в течение ~2 мин 14 с на стороне инициатора (75 с + 14 с jitter + 45 с тайм-аут pong); принимающая сторона закрывает сессию после 2 мин 45 с без фрейма (`inboundSessionIdleTimeout`)
2. Состояние здоровья пира переходит в `stalled`
3. Следующий тик bootstrap принудительно закрывает зомби TCP-сокет и освобождает слот хоста
4. Retry-цикл удалённого пира (или локальный исходящий retry) восстанавливает соединение

## Обучение mesh-сети (синхронизация при установлении сессии)

`syncPeerSession` выполняется один раз на исходящую сессию — сразу после handshake и до того, как `servePeerSession` войдёт в event-driven основной цикл. Содержит ли этот однократный sync команду `get_peers`, решает caller на основе `AggregateStatusSnapshot` ноды: `shouldRequestPeers()` возвращает `false`, когда нода уже `Healthy`, поэтому reconnect в steady-state не повторяет `get_peers` к каждому пиру. `fetch_contacts` и flush pending-фреймов выполняются безусловно — условен только peer exchange. Политика и дизайн описаны в [peer-discovery-conditional-get-peers.ru.md](../peer-discovery-conditional-get-peers.ru.md).

## Поддержка onion-адресов

Адреса пиров могут быть `.onion` хостнеймами (Tor hidden services). При установке `CORSA_PROXY` в адрес SOCKS5 прокси (например `127.0.0.1:9050`) нода маршрутизирует все `.onion` соединения через прокси:

- принимаются только валидные `.onion` адреса: Tor v3 (56 символов base32) и v2 (16 символов base32, deprecated); некорректные `.onion` хостнеймы отклоняются при `normalizePeerAddress`
- `.onion` адреса принимаются как есть в advertised address; стандартная IP-валидация и проверки forbidden-IP не применяются к `.onion` хостам
- SOCKS5 рукопожатие использует `ATYP=0x03` (доменное имя), чтобы прокси разрешал `.onion` адрес, а не локальная нода
- если `CORSA_PROXY` не настроен, `.onion` адреса пиров сохраняются, но исключаются из кандидатов на подключение, чтобы избежать постоянных неудачных попыток
- non-`.onion` адреса продолжают использовать прямые TCP-соединения вне зависимости от настройки прокси
- это правило одно для всех исходящих сокетов — сессий менеджера соединений, дозвона восстановления `syncPeer` и запасного пути `push_notice`
- является ли имя overlay-именем, решает только домен верхнего уровня (`.onion`, `.i2p`; без учёта регистра; завершающая точка полного имени отбрасывается), а не валидатор выше: такое имя никогда не набирается и не разрешается локально. Корректное уходит прокси в каноническом виде; отвергнутое валидатором (`www.<v3>.onion`, onion-имя неверной длины, `foo.i2p`, не являющееся `.b32.i2p`) отвергается до открытия сокета. Такие имена приходят к узлу от других пиров, поэтому это верно и для адресов, которые узел не выбирал
- для overlay-адреса прокси обязателен: если он недоступен, попытка завершается ошибкой, а не прямым подключением; overlay-адрес без `CORSA_PROXY` отвергается до открытия сокета
- контекст дозвона ограничивает и рукопожатие SOCKS5: отменённый дозвон сразу закрывает свой сокет, а не ждёт ответа прокси до таймаута

**Входящие onion-соединения.** Onion-сервис узла пересылает на его единственный слушатель, поэтому каждое входящее onion-соединение приходит с loopback. Источники на loopback допускаются классом loopback-входа вместо пределов на IP: не больше 64 одновременно удерживаемых соединений и 100 новых за любые 10 с на все источники loopback вместе, 16 из 64 рукопожатий v2 узла и никакого бана по IP — нарушение закрывает соединение, а на v2-сессии идёт в счёт доказанной ею identity ([network_security.md](network_security.md), §1a; числа нужно проверить замерами перед выпуском). Локальный процесс на той же машине попадает в тот же класс.

## Диаграмма жизненного цикла состояния одноранговых узлов

```mermaid
stateDiagram-v2
  [*] --> Unknown: Peer discovered
  Unknown --> Connecting: Initiate connection
  Connecting --> Connected: Connection established
  Connected --> Healthy: Normal operation
  Healthy --> Degraded: Latency/failures detected
  Degraded --> Stalled: No useful traffic
  Stalled --> Reconnecting: Attempt reconnection
  Reconnecting --> Connected: Reconnection successful
  Healthy --> Reconnecting: Unexpected disconnect
  Degraded --> [*]: Peer removed
  Reconnecting --> [*]: Connection timeout
```

**Диаграмма: Жизненный цикл состояния подключения одноранговых узлов**

## Диаграмма архитектуры сети

```mermaid
graph TB
  LocalNode["Local Node<br/>Port 9000"]

  Peer1["Full Node<br/>203.0.113.42:9002<br/>Healthy"]
  Peer2["Light Client<br/>198.51.100.100:9003<br/>Degraded"]
  Peer3["Archive Node<br/>192.0.2.10:9004<br/>Stalled"]

  LocalNode -->|Outbound| Peer1
  LocalNode -->|Outbound| Peer2
  Peer3 -->|Inbound| LocalNode

  style LocalNode fill:#99ccff
  style Peer1 fill:#99ff99
  style Peer2 fill:#ffcc99
  style Peer3 fill:#ff9999
```

**Диаграмма: Топология сети одноранговых узлов**

## Примечания реализации

1. **Фильтрация группы сетей**: При ответе на удаленные запросы `get_peers`, фильтруйте адреса по достижимости сети (не раскрывайте частные IP-адреса)

2. **Аутентифицированное повышение**: Одноранговые узлы, объявленные аутентифицированными (сеанс v2) запрашивающими, могут переместиться на фронт списка одноранговых узлов и иметь сброс их cooldown; неаутентифицированные одноранговые узлы не могут быть повышены

3. **Постоянные ручные одноранговые узлы**: Одноранговые узлы, добавленные через `add_peer`, отмечаются источником `"manual"` и немедленно загружаются на диск, пережившие перезагрузки

4. **Снижение здоровья**: Состояния переходят от `healthy` → `degraded` → `stalled` на основе временных пороговых значений для последних успешных сообщений/пингов

5. **Накопление ошибок**: `consecutive_failures` увеличивает с каждым неудачным запросом и сбрасывается при успешном обмене сообщениями

6. **Учет трафика**: `bytes_sent/received` кумулятивны и никогда не сбрасываются во время жизненного цикла узла (для статистики сеанса вычтите предыдущие снимки)

## Зарезервированные имена overlay capability

`overlay_find_node_v1` и `overlay_responder_v1` зарезервированы как типизированные имена и распознаются парсером, но **неактивны**. Эта сборка не объявляет их в legacy/v2 hello/welcome или подписанной self-record. Резервирование не включает overlay dtype или кадры; выпущенный набор dtype не меняется.
