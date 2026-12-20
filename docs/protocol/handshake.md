# CORSA Protocol Handshake

## English

Current peer sessions require [TLS, protocol 33 or later and `corsa-mainnet`](session_v2.md).
Both directions require `overlay_find_node_v1` and `overlay_dm_v1` in the signed introduction.
`overlay_responder_v1` and `overlay_xor_relay_v1` must both be present (`xor`) or both absent
(`light`). This check applies to peer admission before registration, not to the nested D4 stream.
The plaintext handshake examples below document the retired transport. Current listeners close plaintext connections.

### Overview

The handshake commands establish peer connections, negotiate protocol version compatibility, authenticate peers, and maintain liveness. All frames are plain JSON-over-TCP. Authentication confirms peer identity but does not change the transport layer.

> ⚠️ **The `auth_session` proof can be relayed.** It signs `corsa-session-auth-v1|<challenge>|<own address>`, which names neither the verifier nor the connection: a man in the middle that holds a connection to each of two peers can carry one peer's signature to the other and be taken for it. The fix is the secure session v2 — TLS 1.3 with an identity proof over the connection's exporter, [session_v2.md](session_v2.md).

**Commands:**
- `hello` — initiator announces capabilities and requests connection
- `welcome` — responder confirms compatibility and provides challenge (on mutual v2+)
- `auth_session` — initiator authenticates using challenge signature
- `auth_ok` — responder confirms authentication success
- `ping` / `pong` — heartbeat for liveness detection

### hello (initiator → responder)

#### Client request (desktop/CLI)

```json
{
  "type": "hello",
  "version": 31,
  "client": "desktop",
  "client_version": "<corsa-version>",
  "client_build": 43
}
```

#### Node-to-node request (full relay or client node)

```json
{
  "type": "hello",
  "version": 31,
  "client": "node",
  "listener": "1",
  "advertise_port": 64646,
  "node_type": "full",
  "client_version": "<corsa-version>",
  "client_build": 43,
  "services": ["identity", "contacts", "messages", "gazeta", "relay"],
  "networks": ["ipv4", "ipv6", "torv3"],
  "capabilities": ["mesh_relay_v1"],
  "address": "<fingerprint>",
  "pubkey": "<base64-ed25519>",
  "boxkey": "<base64-x25519>",
  "boxsig": "<base64url-ed25519>"
}
```

#### Field reference

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `type` | string | yes | Always `"hello"` |
| `version` | integer | yes | Sender's protocol version (e.g., 31). Responder rejects if `version < responder.minimum_protocol_version` |
| `minimum_protocol_version` | integer | no | Minimum protocol version sender accepts. Informational; nodes do not currently send or check this field in incoming `hello` frames |
| `client` | string | yes | Type: `"desktop"` (UI/CLI) or `"node"` (relay peer) |
| `listener` | string | required for `client="node"` peer hello; omitted by `client="desktop"`, local RPC subscribers, and probe `hello` frames | `"1"` if accepting inbound peers; `"0"` if not. This is the only signal that distinguishes a peer from a local subscriber: receivers gate the self-loopback identity guard on `Listener=="1"`. Local clients (desktop UI / RPC subscriber / `LocalRPCClient` probes) deliberately omit the field so an absent value does NOT trigger that guard. `listenerEnabledFromFrame` treats absent/empty as "not a listener" and only `"1"` flips the gate |
| `advertise_port` | integer | optional | Self-reported listening port. JSON integer in the inclusive range `1..65535`. On the receive side this is the only authoritative source of the peer's listening port; absent / out-of-range / non-integer wire values collapse to `config.DefaultPeerPort` (`64646`). The inbound TCP source port MUST NEVER be reused as a listening port |
| `node_type` | string | optional | `"full"` (relays mesh traffic) or `"client"` (no relay). Only for `client="node"` |
| `client_version` | string | optional | Version string (e.g., `"0.1.0"` or `"1.2.3"`) for logging and diagnostics. Single source of truth — no separate "wire" form |
| `client_build` | integer | optional | Monotonic build number for version tracking. Incremented on each release |
| `services` | array | optional | Capability list: `["identity", "contacts", "messages", "gazeta", "relay", ...]`. `"messages"` is advertised only by nodes that accept direct messages addressed to their own identity; a relay-only node (headless `corsa-node` without `CORSA_ACCEPT_DM=1`) omits it |
| `networks` | array | optional | Reachable networks: `["ipv4", "ipv6", "torv3", "torv2", "i2p", "cjdns", "local"]`. Validated against the peer's overlay address as observed by the receiver (`pc.Address()` — built from the verified TCP IP plus `advertise_port`); the hello carries no host of its own |
| `capabilities` | array | optional | Extended capability tokens for feature negotiation (e.g., `["mesh_relay_v1", "mesh_routing_v1", "mesh_routing_v2", "mesh_routing_v3", "file_transfer_v1"]` — `mesh_routing_v3` is advertised by default). Both peers advertise capabilities during handshake; the session uses the intersection. A hello without this field (a client session that declares none) is treated as having an empty capability set. See [Capability Negotiation](#capability-negotiation) |
| `address` | string | optional | Peer fingerprint (identity public key hash in hex). Required for mutual authentication on v2+ |
| `pubkey` | string | optional | Ed25519 public key in base64. Used for message signature verification |
| `boxkey` | string | optional | X25519 public key in base64. Used for message encryption. Node-to-node hellos always include it even on a relay-only node (headless `corsa-node` without `CORSA_ACCEPT_DM=1`): responders issue the session-auth challenge only when all four identity fields (`address`, `pubkey`, `boxkey`, `boxsig`) are present. A relay-only node limits the key to this handshake plane — it never redistributes it via `fetch_contacts` — and drops any DM addressed to itself (see `docs/protocol/messaging.md` "DM Opt-Out") |
| `boxsig` | string | optional | Ed25519 signature (base64url) of boxkey binding. Signature payload: `corsa-boxkey-v1|<address>|<boxkey-base64>` |
| `dtypes` | array | optional | Datagram types this node handles as an endpoint (`docs/protocol/datagram.md` §6.1). The field IS the set: a non-empty array means exactly those names, an explicitly empty array `[]` means the envelope is understood and no type is handled, and an absent field names no type at all — nothing is implied on a silent peer's behalf. Order is insignificant, duplicates collapse, bounds are ≤ 64 names of `[a-z0-9_]{1,64}`, and a bounds breach drops the whole field back to the absent form WITHOUT tearing the handshake down. Fixed for the lifetime of the session. See [dtypes (datagram type set)](#dtypes-datagram-type-set) |

### welcome (responder → initiator)

```json
{
  "type": "welcome",
  "version": 31,
  "minimum_protocol_version": 28,
  "node": "corsa",
  "network": "corsa-mainnet",
  "challenge": "<random-string>",
  "listener": "1",
  "advertise_port": 64646,
  "node_type": "full",
  "client_version": "<corsa-version>",
  "client_build": 43,
  "services": ["identity", "contacts", "messages", "gazeta", "relay"],
  "capabilities": ["mesh_relay_v1"],
  "address": "<fingerprint>",
  "pubkey": "<base64-ed25519>",
  "boxkey": "<base64-x25519>",
  "boxsig": "<base64url-ed25519>",
  "observed_address": "203.0.113.50"
}
```

#### Field reference

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Always `"welcome"` |
| `version` | integer | Responder's protocol version |
| `minimum_protocol_version` | integer | Minimum version responder accepts |
| `node` | string | Server implementation name (e.g., `"corsa"`, `"gossip"`) |
| `network` | string | Logical network identifier (e.g., `"corsa-mainnet"`, `"mainnet"`) |
| `challenge` | string | Random opaque string for authentication. **Included whenever the `hello` carries all four identity fields** (`address`, `pubkey`, `boxkey`, `boxsig`) and they verify — every node-to-node `hello` does. A dialling node therefore treats a `welcome` without a `challenge` as a refusal: see [Authentication](#authentication-node-and-desktop-connections) |
| `listener` | string | Same as in `hello` |
| `advertise_port` | integer | Same as in `hello`. The responder's self-reported listening port; receivers fall back to `config.DefaultPeerPort` on absent / out-of-range / non-integer values |
| `node_type` | string | Same as in `hello` |
| `client_version` | string | Same as in `hello` |
| `client_build` | integer | Same as in `hello` |
| `services` | array | Responder's capability list |
| `capabilities` | array | Responder's extended capability tokens. The session uses the intersection of initiator and responder capabilities. See [Capability Negotiation](#capability-negotiation) |
| `address` | string | Responder's fingerprint |
| `pubkey` | string | Responder's Ed25519 public key |
| `boxkey` | string | Responder's X25519 public key. Always included, same as in `hello` — required for the four-field identity check on session auth; a relay-only responder still sends it but never redistributes it via `fetch_contacts` |
| `boxsig` | string | Signature of responder's boxkey binding |
| `dtypes` | array | Same as in `hello` — the responder's datagram type set, with the identical closed contract |
| `observed_address` | string | Initiator's IP address (no port) as seen by responder. Used by the dialer's `recordObservedAddress` as **NAT-detection telemetry only**: votes per peer identity feed a single "NAT detected" warning when the consensus IP disagrees with the local bind host (`cfg.ListenAddress`). It is NOT consumed for peer discovery, address learning, or any authoritative self-advertise decision |

### auth_session (initiator → responder)

Sent only when responder included a `challenge` in `welcome`. A dialling node never continues without one: a `welcome` that carries no `challenge` ends its dial before anything else is written.

```json
{
  "type": "auth_session",
  "address": "<fingerprint>",
  "signature": "<base64url-ed25519>"
}
```

#### Field reference

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Always `"auth_session"` |
| `address` | string | Initiator's fingerprint |
| `signature` | string | Ed25519 signature (base64url) over payload: `corsa-session-auth-v1|<challenge>|<address>` where `<challenge>` is the value from `welcome` and `<address>` is the initiator's fingerprint |

#### Validation

- Signature is verified using initiator's public key from `hello`
- Invalid signature results in **100 ban points** (configurable)
- **1000 accumulated points = 24-hour blacklist** (prevents connection)
- On signature verification failure, connection is terminated immediately

### auth_ok (responder → initiator)

Sent after successful `auth_session` validation.

```json
{
  "type": "auth_ok",
  "address": "<fingerprint>",
  "status": "ok"
}
```

#### Field reference

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Always `"auth_ok"` |
| `address` | string | Responder's fingerprint |
| `status` | string | Status code: `"ok"` = authenticated, ready for protocol commands |

After `auth_ok`, the peer is authenticated and normal protocol commands can begin. The transport remains plain JSON-over-TCP; message content is encrypted end-to-end at the application layer (see encryption.md).

### ping / pong (either direction)

Heartbeat command. Each side pings on its own schedule: the side that dialled the session every 75 s plus a jitter of up to 14 s, the side that accepted it every 2 min plus up to 14 s; a ping unanswered for 45 s ends the session. The listener waits up to 165 s for the next frame of a session, which covers the 2 min 14 s schedule of every released dialler (v28–v30); the dialler pings more often so that a released listener, which closes an inbound connection after 120 s without a whole frame, always has one. See network_security.md §2 for the read bounds.

#### ping request

```json
{
  "type": "ping"
}
```

#### pong response

```json
{
  "type": "pong",
  "node": "corsa",
  "network": "corsa-mainnet"
}
```

#### Field reference

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | `"ping"` or `"pong"` |
| `node` | string (pong only) | Responder implementation name |
| `network` | string (pong only) | Logical network identifier |

Pong is used for liveness detection and network diagnostics. No authentication required.

---

## Handshake Sequence Diagram

```mermaid
sequenceDiagram
    participant C as Client/Initiator
    participant S as Server/Responder

    C->>S: hello (version, capabilities, keys)
    Note over C,S: Initiator sends protocol version,<br/>optional keys, and peer info

    S->>C: welcome (version, challenge)
    Note over C,S: Responder checks version compatibility.<br/>If the hello carries identity fields,<br/>includes challenge for auth.<br/>A node initiator refuses a welcome below its<br/>minimum version or without a challenge.

    C->>S: auth_session (signature over challenge)
    Note over C: Signs: corsa-session-auth-v1|<challenge>|<address>

    alt Signature valid
        S->>C: auth_ok
        Note over C,S: Connection authenticated.<br/>Protocol commands enabled.
    else Signature invalid
        S-X C: close (100 ban points)
        Note over C,S: Connection rejected.<br/>Initiator blacklisted.
    end

    C<<->>S: (protocol frames: ping/pong, send_message, etc.)
```

*Handshake sequence: version negotiation, authentication, transition to protocol commands*

---

## Compatibility & Validation Rules

### Version Negotiation

- **Initiator sends** `version` in `hello`
- **Responder checks**: if `initiator.version < responder.minimum_protocol_version`, respond with `error` (code: `incompatible-protocol-version`) and close
- **Initiator checks**: if `welcome.version < initiator.minimum_protocol_version`, the dial ends before `auth_session` and before any other command, and what the responder's record takes depends on what stands behind the version. A v1 `welcome` is read before `auth_ok`, so its version is only a claim — a man in the middle can write any version into it in front of an honest node: it is recorded for diagnostics and the next attempt to the address is paced, nothing more (no score, ban, IP ban, version lockout or update reporter). The intro of a v2 session is proven, and only it takes the incompatible-version penalty (`penalizeOldProtocolPeer`: score, accumulating ban, version evidence; inside a running ban only the evidence is updated, so repeated dials cannot slide it — see [network_security.md](network_security.md) §14). Every outbound dial of a node applies this check — the peer sessions and the one-shot service dials that never become sessions (the `syncPeer` recovery dial and the `push_notice` fallback in `sendNoticeToPeer`). The v2 `welcome` intro is checked the same way: the v2 handshake proves who the listener is, not that its version is served
- **Connection succeeds** if `responder.version >= initiator.minimum_protocol_version`

### Authentication (node and desktop connections)

When the initiator's `hello` carries all four identity fields (every node and desktop `hello` does):
- Responder includes `challenge` (random string, ~16–32 bytes, base64-encoded)
- Initiator responds with `auth_session` containing signature: `Ed25519(initiator_private_key, "corsa-session-auth-v1|<challenge>|<address>")`
- Responder verifies signature against initiator's `pubkey` from `hello`
- **On failure**: +100 ban points; **1000+ points** = 24-hour blacklist
- **On success**: respond with `auth_ok` and enable protocol commands
- **Until then** the responder serves only handshake commands (`hello`, `ping`, `pong`, `auth_session`); any other peer command is answered `auth-required`

On the initiator side a node requires the `challenge`. Every responder at or above `MinimumProtocolVersion` issues one to a node `hello`, so a `welcome` without it names a responder that would serve nothing past the handshake. The dial ends there with `auth-required` (`protocol.ErrAuthRequired`) and nothing but the `hello` has been written. This holds for the peer sessions and for the one-shot service dials alike: `syncPeer` sends no `get_peers` / `fetch_contacts` and imports nothing, and `sendNoticeToPeer` writes no `push_notice`. An `error` frame in place of the `welcome` ends the dial the same way.

### Key Verification

When the initiator sends all four identity fields (`address`, `pubkey`, `boxkey`, `boxsig`), the responder checks them before it issues the `challenge`:

1. `pubkey` is an **acceptable signing key** (below) and its fingerprint equals `address`
2. `boxkey` is a 32-byte X25519 key and `boxsig` is a valid Ed25519 signature by `pubkey` over `corsa-boxkey-v1|<address>|<boxkey-base64>`
3. If every check passes, the keys are cached and the `welcome` carries the `challenge`
4. If any check fails, the responder replies `error` with code `invalid-auth-signature`, adds **100 ban points** and closes the connection
5. If any of the four fields is missing, no session authentication starts (older peer versions)

#### Acceptable signing keys

A signing key is accepted only if it is 32 bytes, its `y` coordinate is canonical (`y < p = 2^255 − 19`) and it is not one of the 14 encodings of a small-order point. Under a small-order key a signature exists without any private key — under the neutral key `0100…00` the signature `R = 0100…00, S = 0` verifies for every message — and the stock Ed25519 verifier accepts it. The full rule, including why mixed-order keys are not refused, is in `docs/encryption.md`, "Acceptable signing keys".

**New behaviour on the wire.** A `hello` whose own `pubkey` is a small-order or non-canonical key used to pass both steps of the handshake: the universal signature verified the box binding and then the `auth_session` challenge, so the connection authenticated as an identity nobody holds a private key for. It is now refused at `hello` exactly like an invalid box binding — `invalid-auth-signature`, 100 ban points, close. Honest identities of every version are unaffected: an honest key is a non-zero multiple of the base point, encoded canonically, and never falls into a refused encoding.

**A ban only for the peer's own key.** The 100 points are charged for the key in the peer's OWN `hello` — the identity it is authenticating as. The same kind of key inside content the peer merely forwards — a signed identity record, the sender key attached to a DM, a `push_identity` record, a route-announce signer, a lookup answer, a datagram's `auth.pubkey`, a file command's `src_pubkey` — is refused silently, with no penalty to the forwarder: it is not the author, and a relay on an older build has no rule that would have refused it.

### observed_address (NAT Detection)

- Responder includes initiator's IP (without port) as seen from responder's TCP socket
- Used to detect if initiator is behind NAT (e.g., local IP ≠ observed IP)
- **Consensus building**: compare across 2+ peer observations
- Informational only; does not affect connection logic

### Advertise Convergence

The truth model for a peer's advertise endpoint is passive learning
from the inbound TCP `RemoteAddr`; the hello carries no host. After a
peer sends `hello`, the responder derives the decision once from: (a) the observed TCP IP, (b) the `listener`
flag, and (c) the `advertise_port` field. The possible outcomes are:

- `non_listener` — peer explicitly declared `listener="0"`. Accepted as
  direct-only: known to this session, never announced to other peers.
- `undeclared_listener` — `listener` is missing, empty, or anything
  other than `"0"` or `"1"`. The `listener` flag is the single source of
  truth for the "is this peer reachable?" gate, so a frame that omits it
  (or carries a forward-compatible value the responder does not
  recognise) is treated as direct-only. Peer hellos always declare the
  flag; a client hello (`client="desktop"`) omits it, so this outcome is
  part of the current protocol, not a legacy one.
- `match` — observed IP is a world-routable IPv4/IPv6 address. Accepted
  as announceable. The persisted candidate is
  `<observed_ip>:<advertise_port>`, where `advertise_port` is the
  self-reported value from the hello frame if it falls inside the
  inclusive `1..65535` range, otherwise `config.DefaultPeerPort`
  (`64646`).
- `local_exception` — observed IP is non-routable
  (loopback/private/link-local/CGNAT/ULA) or cannot be parsed as IPv4 /
  IPv6. Accepted as direct-only; no announce candidate is written, ever.
  A non-routable observed IP must never leak into peer exchange.

The responder NEVER rejects on advertise-learning grounds and never
emits any mismatch wire signal. The inbound source port on the TCP
connection MUST NEVER be reused as a listening port — candidates
always pair the observed IP with `advertise_port` (or the default
fallback). There is no correction path either: no supported version
tells a peer that its advertised address is wrong.

Outbound hello and welcome carry no local advertise host, and the frame
has no field for one: a `listen` key sent by anyone is dropped when the
frame is decoded and cannot influence any decision. `listener` carries
the binary "is a listener" signal and `advertise_port` carries the
listening port.
`hello.advertise_port` and `welcome.advertise_port` are populated from
`CORSA_ADVERTISE_PORT` if it parses as a valid PeerPort (`1..65535`),
otherwise `config.DefaultPeerPort` (`64646`). The real local bind
port is NEVER reused as the advertised port — operators frequently
dial through NAT / port-forward where the two differ.

`welcome.observed_address` is kept on the wire as **NAT-detection
telemetry**: the responder fills it with the IP component of the
inbound TCP `RemoteAddr`, the dialer's `recordObservedAddress` collects
votes per peer identity, and a `NAT detected` log fires once
`observedAddrConsensusThreshold` distinct peers agree on the same
world-routable IP that disagrees with the host part of the local
`cfg.ListenAddress`. This is the field's only consumer — the node never
publishes a host of its own on the wire. Operators who need to surface
the externally-visible host to end users do so through that diagnostic
log.

Sticky-state rule: a peer that was once recorded as `announceable`
stays announceable until an explicit `local_exception` downgrade
arrives (observed IP turns non-routable on a later session). A
follow-up `undeclared_listener` or `non_listener` does not silently erase
prior trust.

Peer exchange gate: only peers whose persisted `announce_state` is
`announceable` are relayed in `get_peers` responses. Peers tagged
`direct_only` or with an unset `announce_state` are never announced
outward — they represent a live connection permission, not a
third-party-reachable endpoint. Peers without any persisted row at all
(bootstrap / manual adds that have not yet been through a handshake)
fall through and are propagatable so the network can grow from an
empty state. For CM-managed active slots the gate is applied to
**both** the canonical slot address and the fallback-connected
address: the convergence writer may key the decision on either
(the canonical one if the first dial reached the configured
endpoint, the fallback if an alternate port variant won the dial
race), so checking only one key would let a `direct_only` peer leak
through whenever the other key happened to be empty.

Outbound-confirmed trust IP invariant: `trusted_advertise_ip` on a
peer row is always a canonical IPv4/IPv6 address — never a hostname.
The outbound-success writer (`recordOutboundConfirmed`) refuses any
call whose dialed-IP argument does not parse as a concrete IP literal,
and its caller derives that argument from `session.conn.RemoteAddr()`
(the live TCP endpoint after OS DNS resolution), not from
`session.address`, which for DNS or manually-added bootstrap peers
still carries the unresolved hostname. Storing a hostname here would
permanently corrupt downstream IP-keyed comparisons: callers compare
`trusted_advertise_ip` byte-for-byte against canonical IPs extracted
from inbound TCP `RemoteAddr`s, so a hostname value would never match.
When no canonical IP can be derived from the live connection, the
write is skipped — the peer remains untracked on the
advertise-convergence layer rather than learning bad trust from a
partial observation.

Raw/bootstrap path convergence parity: outbound connections that do
not go through the managed-session state machine — the `push_notice`
TCP fallback used for bootstrap delivery in `sendNoticeToPeer`, and
the legacy fresh-dial path in `syncPeer` used for sender-key recovery
and forced refresh — pass the same welcome gate as a session (minimum
protocol version, then a mandatory `challenge`) and share the same
post-`auth_ok` convergence writer as the managed path. All three call sites funnel through
`recordOutboundAuthSuccess(peerAddress, remoteAddr)`, which takes the
wrapper-form `host:port` string, derives the canonical dialed IP and
port, and then calls `recordOutboundConfirmed`. Keeping the signature
text-only keeps the helper off the §2.6.26 `net.Conn` carve-out — it
is not a boundary translator, it does not own the connection
lifecycle, and it has no business speaking `net.Conn` in its type.
Without this shared hook, peers reached only through the bootstrap
fan-out or the sender-key recovery fresh-dial would never receive
`announce_state=announceable` or a trusted advertise triple, so their
state would diverge from the managed path.

### Node Role Semantics

- **full node** (`node_type="full"`): relays mesh traffic, stores messages for gossip
- **client node** (`node_type="client"`): does not relay; sends own DMs and delivery receipts upstream only
- **listener=1** on a client: can accept inbound connections but still does not relay
- Desktop clients do not send `node_type` or `listener` fields (omitted from wire via `omitempty`)

### Address Groups (networks field)

Valid values for `networks` array:
- `ipv4` — reachable on IPv4
- `ipv6` — reachable on IPv6
- `torv3` — Tor v3 onion address
- `torv2` — Tor v2 onion address (deprecated)
- `i2p` — I2P address
- `cjdns` — cjdns address
- `local` — private/loopback only
- `unknown` — address type not recognized

The `networks` array is validated against the peer's overlay address as the receiver observes it (`pc.Address()` — built from the verified TCP IP plus the self-reported `advertise_port`). For example, if the receiver observes `192.168.1.100:64646`, only `ipv4` and `local` are valid declarations.

---

## Capability Negotiation

The `capabilities` field enables additive feature negotiation without incrementing `ProtocolVersion`. Each capability is a string token (e.g., `"mesh_relay_v1"`, `"mesh_routing_v1"`). Both peers advertise their supported capabilities during the handshake. The session uses only the intersection of both sets.

Capability tokens gate new frame types and behaviors. A peer must not send a capability-gated frame type unless the session has that capability in its negotiated set. A hello without the `capabilities` field — a client session such as the desktop's local RPC client or the node prober, which sends none — is treated as having an empty set and never receives a capability-gated frame type.

**The negotiated set belongs to a connection, not to a peer address.** A set is fixed by the handshake of one session and never changes inside it, but a reconnect registers a replacement session under the SAME dial address while the previous session's reader is still delivering frames. A receive-side gate must therefore be answered by the connection the frame ARRIVED on — resolving the address instead judges an arriving frame by a set it was never sent under, which either accepts a frame behind a capability the peer never declared on that connection or drops a legitimate one. In the node this is enforced by the parameter type: `sessionHasCapability` takes the session, and the address-keyed `sendTargetHasCapability` answers the different, send-side question of "is the socket a frame would leave over right now capable" (`internal/core/node/capabilities.go`). The same rule holds on the inbound direction, where the connection id is the key and is never reused.

Currently defined tokens:

- `"mesh_relay_v1"` — hop-by-hop relay via `relay_message` and `relay_delivery_receipt` frames.
- `"mesh_routing_v1"` — distance-vector routing via the legacy `announce_routes` frame.
- `"mesh_routing_v2"` — opt-in refinement of `mesh_routing_v1` that enables incremental delta updates as `routes_update` frames and the `request_resync` control frame. v2 picks up only when the negotiated set contains the FULL v2 triplet `mesh_routing_v1` + `mesh_routing_v2` + `mesh_relay_v1` (see `classifyDeltaMode` / `hasCapV2Triplet` in `internal/core/routing/announce.go`). Relay is part of the triplet because the send-side dispatch in `dispatchAnnouncePlaneFrameWithCaps` gates `SendRoutesUpdate` on it — a relay-less v2 classification would route to a sender that refuses the frame with no legacy fallback. v1 is the floor: a peer that advertises v2 without v1 is treated as v1-only, because the first sync (baseline) always travels as the legacy `announce_routes` frame (or the Phase 4 `route_announce_v3` `kind="full"` frame for v3-triplet peers) and thus requires v1 on the receive side. Mode selection is driven by the per-cycle `AnnounceTarget.Capabilities` snapshot taken from the session selected by the announce loop; the persistent peer-state capability record is reconciled to that snapshot at the start of each per-peer goroutine, so the selection reads a single derived view of the chosen session's caps. See `docs/routing.md` "Persistent caps as a derived view of the chosen target" and "Announce delta mode selection" for the full contract.
- `"mesh_routing_v3"` — Phase 4 compact-announce wire frame `route_announce_v3` (plus signed announcements and the explicit single-hop poison-reverse signal carried as `mesh_poison_reverse_v1`). Like v2 it engages only when the negotiated set contains the FULL triplet `mesh_routing_v1` + `mesh_routing_v3` + `mesh_relay_v1`; the baseline/full sync to a v3-triplet peer travels as the `route_announce_v3` `kind="full"` frame, and peers missing any leg keep receiving legacy `announce_routes` / `routes_update` unchanged. **Advertised by default** — the env flag `CORSA_ENABLE_MESH_ROUTING_V3` defaults to on after its soak; operators opt out with `=0` (or `false`/`no`/`off`), which drops the node back to the legacy v1/v2 wire path. Because negotiation uses the intersection, a default-on node still talks legacy to opted-out or older peers. See `docs/routing.md` "Phase 4" and `docs/cluster-mesh/phase-4-compact-wire-signed.md` §7.
- `"file_transfer_v1"` — gates file transfer commands (`FileCommandFrame` traffic). The out-of-band `file_announce` DM is not gated.
- `"mesh_datagram_v1"` — the datagram transport layer as an **endpoint at the transport level**: the node understands the `datagram` envelope, accepts datagrams addressed to it and sends its own, rather than answering `unknown_command` and closing. The token says nothing about which datagram TYPES the node can handle — that is what `dtypes` is for (see below) — so it is advertised by every node with the layer enabled, whatever its type registry holds. A datagram is only ever written into a session whose negotiated set contains this token, and the requirement covers every candidate including a purely transit one, which is why the token must mean the envelope and nothing more. Advertised behind `config.Node.EnableDatagramV1` **and behind nothing else**: the plane keeps no durable state, so there is no recovery barrier to open, no fail-closed withdrawal and no run-time condition under which the token disappears. It used to be withheld while a recovery barrier was shut and while a build handled an identity dtype without an identity publisher registered; both conditions went with the durable half of the layer. See `docs/protocol/datagram.md` §6.
- `"mesh_datagram_transit_v1"` — willingness to **forward other nodes' datagrams**. Advertised only by nodes that really forward, which in practice means full nodes: a client node advertises `mesh_datagram_v1` alone, so an honest neighbour never picks it as a relay while it can still receive what is addressed to it. The split is deliberate and permanent — a transit candidate must advertise both tokens, the last hop needs only `mesh_datagram_v1`, and a later `MinimumProtocolVersion` raise makes the endpoint check trivial without erasing the endpoint/transit distinction. Neither token is tied to `mesh_relay_v1` or `mesh_routing_v1`: those gate `relay_message` and today's distance-vector control plane, and neither is the same statement as "I speak the datagram envelope". **Neither token is ever withdrawn at run time**, so no connection is ever torn down to retract one: the transitions that did that belonged to the profile machinery, which no longer exists.

- **There are no profile capability tokens.** A registry of `mesh_datagram_*_v1` profile names used to put additional tokens on the wire, so that a `req_caps` list could demand them of a path. The envelope field, the registry and the withdrawal transition are all gone (`docs/protocol/datagram.md` §2.3), and the datagram plane advertises exactly the two role tokens above.

### Raw advertised capability set

Beside the typed, compile-time capability set, every session also keeps the **validated raw set of advertised names**. It exists because the typed intersection drops every name the local build does not know, and the datagram role gate (`docs/protocol/datagram.md` §6) has to be able to compare a name this build does not know as a plain string.

Rules:

- bounds are **≤ 64 names, each `[a-z0-9_]` and ≤ 40 characters**;
- **a bounds breach empties the WHOLE raw set**, not just the offending name. The reaction is fixed because "drop one" and "drop the set" behave differently in mixed implementations; the consequence is that the peer loses the datagram role gate, which reads this set;
- **the session is never torn down** over the raw set, and **the typed capability set is untouched** by anything that happens to it;
- the raw set is used **only** by the datagram role gate. Frame dispatch and every pre-existing decision keep running on the typed set.

The set is stored on the connection itself (`netcore.NetCore`, the single source of truth for live connection state), with a mirror on the outbound `peerSession` — the same shape the typed capability set already uses, because the outbound dispatcher is addressed by peer address and has no connection id.

### dtypes (datagram type set)

`hello` and `welcome` may carry an additional `dtypes` array: the set of datagram types the sender can handle as an **endpoint**. It answers, for directly connected peers, the question every mandatory migration must answer before it sends anything — "does the other side have a handler for this type?".

The wire contract is closed:

| Rule | Behaviour |
|------|-----------|
| Field non-empty | Means **exactly those names**, read literally: a name it does not carry is unsupported |
| Field empty (`[]`) | Means the **empty set**: the sender understands the envelope and handles no type at all. This is a statement, not a missing field |
| Field absent | Names **no type**. Nothing is implied on behalf of a peer that said nothing — unproven support equals no support. The wire still tells this form from the empty one, and the diagnostics report which arrived, but both lead to the same routing decision |
| Order | Not significant |
| Duplicates | Collapse — this is a set, not a list |
| Bounds | ≤ 64 elements, each `[a-z0-9_]` and ≤ 64 characters |
| Bounds breach | The whole field is ignored and read as **absent**, hence as no declared type. **The handshake is NOT torn down** — refusing a connection over an extensible field would defeat the purpose of the layer, and degrading to "this peer is no endpoint" is the conservative direction |
| Lifetime | Fixed for the session. Changing the set means a new build, hence a restart, hence new sessions |

There is **no implied set**. An earlier draft of this contract reserved an absent field for a closed baseline of `get_identity`, `post_identity`, `cached_identity`, `push_identity`; that reading was withdrawn before any of those types shipped, because it made every peer advertising `mesh_datagram_v1` an endpoint for four handlers no build implements, and the last-hop gate then acted on that promise.

An **endpoint always emits the field**, in full, empty included. A node with no handler for any type emits `[]`: it still advertises `mesh_datagram_v1`, because it does understand the envelope and will accept and forward frames — the endpoint promise about TYPES lives in this field, not in the capability name. A node with the datagram layer disabled emits nothing, because it does not speak the envelope at all. There is no third case: the plane has no recovery barrier to fail, so a node either has a layer and emits the field, or has none and emits nothing.

Declaring nothing is what makes the last-hop gate honest: a send **to** such a node is refused with `rejected(unsupported_dtype)` for any type rather than silently dropped at the destination, while the node stays a perfectly good relay for everybody else's frames.

When a peer's handshake and its signed identity record disagree about `dtypes`, **the handshake wins**: it is fresh by construction, while a record can outlive a rollback to a build without the type.

---

## Error Handling

On version mismatch:
```json
{
  "type": "error",
  "code": "incompatible-protocol-version",
  "error": "protocol version 27 is too old; supported 28..31",
  "version": 31,
  "minimum_protocol_version": 28
}
```

Version mismatch handling runs two independent ban tracks chosen for their blast radius. The **per-peer storm-suppression signal** fires immediately on the first incompatible hello: the responder emits `connection_notice{code=peer-banned, reason=peer-ban, until=now+peerBanIncompatible}` on the still-open ConnID before tearing the session down, and the dialler-side gate 6c.2 records THIS specific `PeerAddress` as banned through `recordRemoteBanLocked`, which suppresses subsequent dials against the same peer for the full 24-hour window. The notice is keyed to the peer, not to the IP, so compatible siblings behind a shared egress (NAT gateway, VPN exit, Tor exit, multi-homed host) stay reachable — a one-off protocol mismatch from one neighbour must not turn into a 24-hour outage for everybody on the same IP. The **transport-level IP blacklist** stays graduated as the safety net for sustained noise from the same IP: each incompatible hello adds `banIncrementIncompatibleVersion` = 250 to the remote IP's ban score, and only the 4th attempt crosses `banThreshold` = 1000, arming the 24-hour TCP-level block. When the threshold is crossed, `addBanScore` fires a second peer-banned notice with `reason=blacklisted` on the connection that tripped it and from then on `handleConn` answers every TCP attempt from that IP with only the listener's refusal alert — no frame (`docs/protocol/session_v2.md`, "Listener refusals") — until the window elapses. The **overlay per-peer ban** runs in parallel: the peer receives an accumulating penalty (`peerBanIncrementIncompatible` = 250, threshold `peerBanThresholdIncompatible` = 1000, so four incompatible attempts are required), and a **version lockout** is recorded in `peers.json` only when the version evidence is confirmed (remote `minimum_protocol_version` exceeds the local protocol version). The graduated overlay track exists to protect known peers through rolling upgrades, where the local node might briefly be at a version the peer cannot interoperate with before both sides advance. Lockouts are bound to the peer's cryptographic identity when available; identity-less (address-only) lockouts expire after 7 days (`VersionLockoutMaxTTL`) to prevent stale entries from suppressing addresses that may later belong to a different peer. Identity-bound lockouts persist until the local node upgrades (protocol version or client build changes). The version evidence from the incompatible peer is also fed into the node's `VersionPolicyState` for update-available detection: when ≥3 distinct peer identities report incompatibility (or ≥2 peers advertise a higher `client_build`), the node signals `update_available` in `AggregateStatus`. The build metadata (`peerBuilds`, `peerVersions`) is session-scoped — populated during handshake, cleared on disconnect — so only currently connected peers contribute to the build signal. Ephemeral observations expire after 24 hours, but active persisted lockouts also contribute to `update_available` — the signal remains true as long as any lockout exists, preventing the UI from losing the update hint while the node remains partially locked out. The `add_peer` RPC command serves as the explicit operator override: it clears the version lockout, resets all incompatible-version diagnostics, and recomputes the version policy immediately.

**Recovery is two-scoped by construction.** `handlePeerBannedNotice` routes by reason: `reason=peer-ban` → per-peer `persistedMeta[address].RemoteBannedUntil`; `reason=blacklisted` → per-peer offender row PLUS the in-memory `remoteIPBanOffenders` escalation set, with the IP-wide `remoteBannedIPs[ip]` entry written only after `ipWideRemoteBanMinOffenders` distinct, non-expired offenders behind the egress accumulate (the IP-wide horizon being the `ipWideRemoteBanMinOffenders`-th largest live offender expiry). Recovery still has only the two PERSISTED scopes to unwind — the offender set is volatile — so a successful outbound handshake (`recordOutboundAuthSuccess`) with any peer on a previously banned host only needs to clear the two scopes it can legitimately speak for, in a single `peerMu` write section (with `ipStateMu` nested for the IP-wide clear) followed by one `flushPeerState` so the recovery cannot be split by a crash or restart: (1) the handshaking peer's own per-peer `RemoteBannedUntil` record via `clearRemoteBanLocked` — unconditional, because the handshake itself is direct proof this address is accepting us again; a no-op when no row exists for this peer; (2) the IP-wide `remoteBannedIPs` entry via `clearRemoteIPBanLocked`, keyed on the canonical host derived from the dialled endpoint, so every sibling `PeerAddress` behind that egress IP is freed by the dial gate together with the host that carried the recovery — one sibling's success speaks for all siblings because `reason=blacklisted` is an IP-scoped decision. Per-peer rows with `reason=peer-ban` on OTHER sibling addresses are intentionally NOT touched by the IP-wide recovery: those are standalone responder decisions scoped to specific addresses, and a successful handshake on a sibling is not proof the responder has forgiven any other specific address. Either clear returning `true` triggers the shared `flushPeerState` so the on-disk snapshot matches the in-memory state before the next dial cycle. The dial gate (`isPeerRemoteBannedLocked`) consults both tables on every candidate, so a single record in either scope is enough to suppress — no sender-side mirror, no third clear path, no pair of tables that can drift out of sync.

On authentication failure:
```json
{
  "type": "error",
  "code": "auth_failed",
  "message": "invalid signature"
}
```

On simultaneous connection (both directions allowed):

When two nodes dial each other simultaneously, each ends up with both an inbound and an outbound TCP connection to the same peer. Previously the responder rejected the inbound with `duplicate-connection`, but this broke one-way gossip: the rejected side had no outbound session and could not forward messages. Both connections now coexist; the routing and health layers deduplicate by peer identity.

The `duplicate-connection` error code is deprecated and no longer emitted. Legacy clients should treat it as a no-op.

See [errors.md](errors.md) for full error reference.

---

## Address groups (network reachability)

- every peer address is classified into a network group: `ipv4`, `ipv6`, `torv3`, `torv2`, `i2p`, `cjdns`, `local`, or `unknown`
- the classification follows the `CNetAddr::GetNetwork` approach — each address belongs to exactly one group
- a node computes which groups it can reach at startup: IPv4/IPv6 are always reachable; Tor and I2P require a SOCKS5 proxy (`CORSA_PROXY` env var); CJDNS uses its own tun interface and is not proxied — it is not currently reachable
- dial candidate selection skips addresses in unreachable groups — e.g. a clearnet node will not attempt to dial `.onion` or `.b32.i2p` addresses without a proxy
- nodes declare their reachable groups in the `hello` frame via the `"networks"` field (e.g. `["ipv4","ipv6","torv3"]`); the receiving node validates the declaration against the peer's advertised address — overlay groups (torv3, torv2, i2p, cjdns) are only accepted if the advertised address belongs to that overlay; clearnet groups (ipv4, ipv6) are always accepted; this prevents a clearnet peer from claiming overlay reachability to harvest `.onion` / `.i2p` addresses
- peer exchange (`get_peers` → `peers`) filters addresses by the validated intersection of declared and verifiable groups; if the peer did not send `"networks"`, reachability is inferred from its advertised address (not the TCP endpoint, which may differ for overlay peers); local/private addresses are never relayed
- the `network` field in `peers.json` records each peer's group for diagnostic purposes

---

## State Machine

```mermaid
stateDiagram-v2
    [*] --> HelloSent: Initiator sends hello
    [*] --> HelloReceived: Responder receives hello

    HelloSent --> WelcomeReceived: Responder replies welcome
    HelloReceived --> WelcomeSent: Responder sends welcome

    WelcomeReceived --> AuthSessionSent: Challenge received
    WelcomeReceived --> Refused: Below minimum version, no challenge, or error
    Refused --> [*]: Closed, nothing sent after hello

    AuthSessionSent --> AuthOkReceived: Responder accepts
    AuthOkReceived --> Ready: Auth passed

    AuthSessionSent --> AuthFailed: Invalid signature
    AuthFailed --> [*]: Closed, blacklist +100 points

    WelcomeSent --> WaitingAuth: Challenge sent

    WaitingAuth --> AuthOkSent: Signature valid
    AuthOkSent --> Ready: Auth complete
    WaitingAuth --> AuthFailed: Signature invalid

    Ready --> [*]: Protocol commands begin
```

*Handshake state machine: from initial contact to protocol-ready state*

---

---

## Русский

Для соединения с пиром нужны [TLS, протокол 33 или выше и `corsa-mainnet`](session_v2.md).
На входящих и исходящих соединениях узел до регистрации проверяет подписанные признаки
`overlay_find_node_v1` и `overlay_dm_v1`. Признаки `overlay_responder_v1` и `overlay_xor_relay_v1`
должны присутствовать вместе (`xor`) или оба отсутствовать (`light`). Вложенная сессия D4
использует собственную проверку.
Примеры ниже описывают прежнее открытое рукопожатие. Сейчас узел закрывает такие соединения.

### Обзор

Команды handshake устанавливают peer-соединения, согласуют совместимость версий протокола, аутентифицируют пиры и поддерживают liveness. Все фреймы передаются по plain JSON-over-TCP. Аутентификация подтверждает identity пира, но не изменяет транспортный уровень.

> ⚠️ **Доказательство `auth_session` можно переслать.** Оно подписывает `corsa-session-auth-v1|<challenge>|<свой адрес>`, где не названы ни проверяющий, ни соединение: посредник с соединением к каждому из двух пиров переносит подпись одного к другому, и его принимают за первого. Исправление — защищённая сессия v2: TLS 1.3 и доказательство identity над экспортёром соединения, [session_v2.md](session_v2.md).

**Команды:**
- `hello` — инициатор объявляет возможности и запрашивает соединение
- `welcome` — ответчик подтверждает совместимость и предоставляет challenge (на v2+ обоюдно)
- `auth_session` — инициатор аутентифицируется через подпись challenge
- `auth_ok` — ответчик подтверждает успешную аутентификацию
- `ping` / `pong` — heartbeat для обнаружения живости соединения

### hello (инициатор → ответчик)

#### Запрос от клиента (desktop/CLI)

```json
{
  "type": "hello",
  "version": 31,
  "client": "desktop",
  "client_version": "<corsa-version>",
  "client_build": 43
}
```

#### Запрос node-to-node (full relay или client node)

```json
{
  "type": "hello",
  "version": 31,
  "client": "node",
  "listener": "1",
  "advertise_port": 64646,
  "node_type": "full",
  "client_version": "<corsa-version>",
  "client_build": 43,
  "services": ["identity", "contacts", "messages", "gazeta", "relay"],
  "networks": ["ipv4", "ipv6", "torv3"],
  "capabilities": ["mesh_relay_v1"],
  "address": "<fingerprint>",
  "pubkey": "<base64-ed25519>",
  "boxkey": "<base64-x25519>",
  "boxsig": "<base64url-ed25519>"
}
```

#### Справочник полей

| Поле | Тип | Обязательное | Описание |
|------|-----|-------------|----------|
| `type` | string | да | Всегда `"hello"` |
| `version` | integer | да | Версия протокола отправителя (например, 31). Ответчик отклоняет, если `version < responder.minimum_protocol_version` |
| `minimum_protocol_version` | integer | нет | Минимальная версия протокола, которую отправитель принимает. Информационное; ноды не отправляют и не проверяют это поле во входящих `hello` фреймах |
| `client` | string | да | Тип: `"desktop"` (UI/CLI) или `"node"` (relay-пир) |
| `listener` | string | обязательно для node-to-node peer hello (`client="node"`); опускается desktop-клиентами, local RPC subscribers и probe-фреймами от `LocalRPCClient` | `"1"` если принимает входящие пиры; `"0"` если нет. Это единственный сигнал, отличающий пира от локального subscriber'а: receiver'ы гейтят self-loopback identity guard на `Listener=="1"`. Локальные клиенты (desktop UI / RPC subscriber / `LocalRPCClient` probes) намеренно опускают поле, чтобы absent-значение НЕ триггерило этот guard. `listenerEnabledFromFrame` трактует absent/пустое как "не listener", и только `"1"` переключает гейт |
| `advertise_port` | integer | опционально | Self-reported слушающий порт. JSON-integer в диапазоне `1..65535` включительно. На приёмной стороне это единственный авторитетный источник listening-порта пира; отсутствующие / вне диапазона / нецелочисленные значения на проводе коллапсируются к `config.DefaultPeerPort` (`64646`). Входящий TCP source port НИКОГДА не должен переиспользоваться как listening-порт |
| `node_type` | string | опционально | `"full"` (релирует трафик) или `"client"` (без relay). Только для `client="node"` |
| `client_version` | string | опционально | Строка версии (например, `"0.1.0"` или `"1.2.3"`) для логирования и диагностики. Единственный источник истины — отдельной "wire"-формы нет |
| `client_build` | integer | опционально | Монотонный номер сборки для отслеживания версий. Увеличивается при каждом релизе |
| `services` | array | опционально | Список возможностей: `["identity", "contacts", "messages", "gazeta", "relay", ...]`. `"messages"` анонсируется только нодами, принимающими личные сообщения на свою identity; relay-only нода (headless `corsa-node` без `CORSA_ACCEPT_DM=1`) его опускает |
| `networks` | array | опционально | Доступные сети: `["ipv4", "ipv6", "torv3", "torv2", "i2p", "cjdns", "local"]`. Валидируется против overlay-адреса пира, как его видит receiver (`pc.Address()` — собран из верифицированного TCP IP плюс `advertise_port`); собственного host'а hello не несёт |
| `capabilities` | array | опционально | Расширенные capability-токены для согласования функций (например, `["mesh_relay_v1", "mesh_routing_v1", "mesh_routing_v2", "mesh_routing_v3", "file_transfer_v1"]` — `mesh_routing_v3` анонсируется по умолчанию). Оба пира объявляют capabilities при handshake; сессия использует пересечение. Hello без этого поля (клиентская сессия, которая ничего не объявляет) считается с пустым набором. См. [Согласование capabilities](#согласование-capabilities) |
| `address` | string | опционально | Fingerprint пира (хеш публичного ключа identity в hex). Требуется для взаимной аутентификации на v2+ |
| `pubkey` | string | опционально | Ed25519 публичный ключ в base64. Используется для проверки подписей сообщений |
| `boxkey` | string | опционально | X25519 публичный ключ в base64. Используется для шифрования сообщений. Node-to-node hello всегда включает его, даже на relay-only ноде (headless `corsa-node` без `CORSA_ACCEPT_DM=1`): ответчик выдаёт session-auth challenge только при наличии всех четырёх identity-полей (`address`, `pubkey`, `boxkey`, `boxsig`). Relay-only нода ограничивает ключ handshake-плоскостью — никогда не раздаёт его через `fetch_contacts` — и дропает любой DM, адресованный ей самой (см. `docs/protocol/messaging.md`, «Отказ от приёма DM») |
| `boxsig` | string | опционально | Ed25519 подпись (base64url) связи boxkey. Полезная нагрузка подписи: `corsa-boxkey-v1|<address>|<boxkey-base64>` |
| `dtypes` | array | опционально | Типы датаграмм, которые узел обрабатывает как конечная точка (`docs/protocol/datagram.md` §6.1). Поле И ЕСТЬ набор: непустой массив означает ровно перечисленные имена, явный пустой массив `[]` означает, что конверт понимается и ни один тип не обрабатывается, а отсутствие поля не называет ни одного типа — за молчащего пира ничего не домысливается. Порядок не значим, дубликаты схлопываются, границы — ≤ 64 имён вида `[a-z0-9_]{1,64}`, нарушение границ роняет поле целиком к отсутствующей форме и НЕ рвёт рукопожатие. Набор фиксирован на время сессии. См. «dtypes (набор типов датаграмм)» |

### welcome (ответчик → инициатор)

```json
{
  "type": "welcome",
  "version": 31,
  "minimum_protocol_version": 28,
  "node": "corsa",
  "network": "corsa-mainnet",
  "challenge": "<random-string>",
  "listener": "1",
  "advertise_port": 64646,
  "node_type": "full",
  "client_version": "<corsa-version>",
  "client_build": 43,
  "services": ["identity", "contacts", "messages", "gazeta", "relay"],
  "capabilities": ["mesh_relay_v1"],
  "address": "<fingerprint>",
  "pubkey": "<base64-ed25519>",
  "boxkey": "<base64-x25519>",
  "boxsig": "<base64url-ed25519>",
  "observed_address": "203.0.113.50"
}
```

#### Справочник полей

| Поле | Тип | Описание |
|------|-----|----------|
| `type` | string | Всегда `"welcome"` |
| `version` | integer | Версия протокола ответчика |
| `minimum_protocol_version` | integer | Минимальная версия, которую ответчик принимает |
| `node` | string | Имя реализации сервера (например, `"corsa"`, `"gossip"`) |
| `network` | string | Идентификатор логической сети (например, `"corsa-mainnet"`, `"mainnet"`) |
| `challenge` | string | Случайная непрозрачная строка для аутентификации. **Включается всегда, когда `hello` несёт все четыре поля identity** (`address`, `pubkey`, `boxkey`, `boxsig`) и они проходят проверку — так делает каждый node-to-node `hello`. Поэтому дозванивающийся узел считает `welcome` без `challenge` отказом: см. [Аутентификация](#аутентификация-node-и-desktop-соединения) |
| `listener` | string | Аналогично полю в `hello` |
| `advertise_port` | integer | Аналогично полю в `hello`. Self-reported слушающий порт ответчика; получатели фолбэчат к `config.DefaultPeerPort` при отсутствии / значении вне диапазона / нецелочисленном значении |
| `node_type` | string | Аналогично полю в `hello` |
| `client_version` | string | Аналогично полю в `hello` |
| `client_build` | integer | Аналогично полю в `hello` |
| `services` | array | Список возможностей ответчика |
| `capabilities` | array | Расширенные capability-токены ответчика. Сессия использует пересечение capabilities инициатора и ответчика. См. [Согласование capabilities](#согласование-capabilities) |
| `address` | string | Fingerprint ответчика |
| `pubkey` | string | Ed25519 публичный ключ ответчика |
| `boxkey` | string | X25519 публичный ключ ответчика. Всегда включён, как и в `hello` — нужен для четырёхполевой identity-проверки при session auth; relay-only ответчик его шлёт, но никогда не раздаёт через `fetch_contacts` |
| `boxsig` | string | Подпись связи boxkey ответчика |
| `dtypes` | array | То же, что в `hello` — набор типов датаграмм ответчика, с тем же закрытым контрактом |
| `observed_address` | string | IP-адрес инициатора (без порта) как видит ответчик. Используется дайлером в `recordObservedAddress` **только как NAT-detection telemetry**: голоса per peer identity порождают единственное предупреждение «NAT detected», когда консенсусный IP расходится с host-частью локального `cfg.ListenAddress`. Поле НЕ потребляется ни для peer discovery, ни для address learning, ни для каких-либо authoritative self-advertise решений |

### auth_session (инициатор → ответчик)

Отправляется только когда ответчик включил `challenge` в `welcome`. Дозванивающийся узел без него не продолжает: `welcome` без `challenge` завершает дозвон раньше, чем записано что-либо ещё.

```json
{
  "type": "auth_session",
  "address": "<fingerprint>",
  "signature": "<base64url-ed25519>"
}
```

#### Справочник полей

| Поле | Тип | Описание |
|------|-----|----------|
| `type` | string | Всегда `"auth_session"` |
| `address` | string | Fingerprint инициатора |
| `signature` | string | Ed25519 подпись (base64url) над полезной нагрузкой: `corsa-session-auth-v1|<challenge>|<address>` где `<challenge>` — значение из `welcome`, а `<address>` — fingerprint инициатора |

#### Валидация

- Подпись проверяется с помощью публичного ключа инициатора из `hello`
- Неверная подпись результирует в **100 ban points** (настраиваемо)
- **1000 накопленных points = 24-часовой blacklist** (предотвращает соединение)
- При неудаче проверки подписи соединение закрывается немедленно

### auth_ok (ответчик → инициатор)

Отправляется после успешной валидации `auth_session`.

```json
{
  "type": "auth_ok",
  "address": "<fingerprint>",
  "status": "ok"
}
```

#### Справочник полей

| Поле | Тип | Описание |
|------|-----|----------|
| `type` | string | Всегда `"auth_ok"` |
| `address` | string | Fingerprint ответчика |
| `status` | string | Код статуса: `"ok"` = аутентифицирован, готов к командам протокола |

После `auth_ok` пир аутентифицирован и могут начаться обычные команды протокола. Транспорт остаётся plain JSON-over-TCP; содержимое сообщений шифруется сквозным образом на уровне приложения (см. encryption.md).

### ping / pong (любое направление)

Heartbeat-команда. Каждая сторона пингует по своему расписанию: инициатор сессии — каждые 75 с плюс джиттер до 14 с, принимающая сторона — каждые 2 мин плюс до 14 с; пинг без pong за 45 с завершает сессию. Принимающая сторона ждёт следующий фрейм сессии до 165 с, что покрывает расписание 2 мин 14 с любого выпущенного инициатора (v28–v30); инициатор пингует чаще, чтобы у выпущенной принимающей стороны, закрывающей входящее соединение после 120 с без целого фрейма, он всегда был. Границы чтения — network_security.md §2.

#### Запрос ping

```json
{
  "type": "ping"
}
```

#### Ответ pong

```json
{
  "type": "pong",
  "node": "corsa",
  "network": "corsa-mainnet"
}
```

#### Справочник полей

| Поле | Тип | Описание |
|------|-----|----------|
| `type` | string | `"ping"` или `"pong"` |
| `node` | string (только pong) | Имя реализации ответчика |
| `network` | string (только pong) | Идентификатор логической сети |

Pong используется для обнаружения живости и диагностики сети. Аутентификация не требуется.

---

## Диаграмма последовательности Handshake

```mermaid
sequenceDiagram
    participant C as Клиент/Инициатор
    participant S as Сервер/Ответчик

    C->>S: hello (версия, возможности, ключи)
    Note over C,S: Инициатор отправляет версию протокола,<br/>опциональные ключи и информацию о пире

    S->>C: welcome (версия, challenge)
    Note over C,S: Ответчик проверяет совместимость версий.<br/>Если hello несёт поля identity,<br/>включает challenge для auth.<br/>Инициатор-узел отвергает welcome ниже своей<br/>минимальной версии или без challenge.

    C->>S: auth_session (подпись над challenge)
    Note over C: Подписывает: corsa-session-auth-v1|<challenge>|<address>

    alt Подпись верна
        S->>C: auth_ok
        Note over C,S: Соединение аутентифицировано.<br/>Команды протокола доступны.
    else Подпись невалидна
        S-X C: close (100 ban points)
        Note over C,S: Соединение отклонено.<br/>Инициатор в чёрном списке.
    end

    C<<->>S: (фреймы протокола: ping/pong, send_message, и т.д.)
```

*Последовательность handshake: согласование версий, аутентификация, переход к командам протокола*

---

## Правила совместимости и валидации

### Согласование версий

- **Инициатор отправляет** `version` в `hello`
- **Ответчик проверяет**: если `initiator.version < responder.minimum_protocol_version`, отвечает `error` (код: `incompatible-protocol-version`) и закрывает соединение
- **Инициатор проверяет**: если `welcome.version < initiator.minimum_protocol_version`, дозвон завершается до `auth_session` и до любой другой команды, а что получает запись ответчика, зависит от того, что стоит за версией. v1-`welcome` читается до `auth_ok`, поэтому его версия — лишь заявление: посредник может вписать в него любую версию перед честным узлом; она записывается в диагностику, а следующая попытка к адресу откладывается — и только (ни score, ни бана, ни бана IP, ни version lockout, ни репортёра обновления). Интро сессии v2 доказано, и только оно получает штраф за несовместимую версию (`penalizeOldProtocolPeer`: score, накопительный бан, свидетельство версии; внутри действующего бана обновляется только свидетельство, поэтому повторные дозвоны не сдвигают его — см. [network_security.md](network_security.md) §14). Эту проверку применяет каждый исходящий дозвон узла — peer-сессии и одноразовые служебные дозвоны, которые сессией не становятся (дозвон восстановления `syncPeer` и запасной путь `push_notice` в `sendNoticeToPeer`). Интро `welcome` сессии v2 проверяется так же: рукопожатие v2 доказывает, кто слушатель, но не то, что его версия обслуживается
- **Соединение успешно** если `responder.version >= initiator.minimum_protocol_version`

### Аутентификация (node и desktop соединения)

Когда `hello` инициатора несёт все четыре поля identity (их несёт каждый `hello` узла и desktop):
- Ответчик включает `challenge` (случайная строка, ~16–32 байта, base64-закодирована)
- Инициатор отвечает `auth_session` с подписью: `Ed25519(initiator_private_key, "corsa-session-auth-v1|<challenge>|<address>")`
- Ответчик проверяет подпись против `pubkey` инициатора из `hello`
- **При неудаче**: +100 ban points; **1000+ points** = 24-часовой blacklist
- **При успехе**: отвечает `auth_ok` и включает команды протокола
- **До этого** ответчик обслуживает только handshake-команды (`hello`, `ping`, `pong`, `auth_session`); на любую другую peer-команду отвечает `auth-required`

На стороне инициатора узел требует `challenge`. Каждый ответчик версии `MinimumProtocolVersion` и выше выдаёт его на `hello` узла, поэтому `welcome` без него означает ответчика, который ничего дальше рукопожатия не обслужит. Дозвон завершается на этом с `auth-required` (`protocol.ErrAuthRequired`), и записан к этому моменту только `hello`. Это верно и для peer-сессий, и для одноразовых служебных дозвонов: `syncPeer` не отправляет `get_peers` / `fetch_contacts` и ничего не импортирует, а `sendNoticeToPeer` не пишет `push_notice`. Фрейм `error` вместо `welcome` завершает дозвон так же.

### Верификация ключей

Когда инициатор отправляет все четыре поля identity (`address`, `pubkey`, `boxkey`, `boxsig`), ответчик проверяет их до выдачи `challenge`:

1. `pubkey` — **допустимый ключ подписи** (ниже), и его отпечаток равен `address`
2. `boxkey` — 32-байтовый ключ X25519, а `boxsig` — валидная Ed25519-подпись ключом `pubkey` над `corsa-boxkey-v1|<address>|<boxkey-base64>`
3. Если все проверки прошли, ключи кешируются, а `welcome` несёт `challenge`
4. Если любая проверка не прошла, ответчик отвечает `error` с кодом `invalid-auth-signature`, начисляет **100 ban points** и закрывает соединение
5. Если какого-то из четырёх полей нет, аутентификация сессии не начинается (старые версии пиров)

#### Допустимые ключи подписи

Ключ подписи принимается, только если он длиной 32 байта, его координата `y` канонична (`y < p = 2^255 − 19`) и он не совпадает ни с одной из 14 кодировок точки малого порядка. Под ключом малого порядка подпись существует без всякого приватного ключа — под нейтральным ключом `0100…00` подпись `R = 0100…00, S = 0` верна для любого сообщения, — и штатный верификатор Ed25519 её принимает. Полное правило, в том числе почему ключи смешанного порядка не отвергаются, — в `docs/encryption.md`, «Допустимые ключи подписи».

**Новое поведение на проводе.** `hello`, чей собственный `pubkey` — ключ малого порядка или неканонический, раньше проходил оба шага рукопожатия: универсальная подпись проверялась и в привязке box-ключа, и затем в challenge `auth_session`, то есть соединение аутентифицировалось как identity, приватного ключа которой нет ни у кого. Теперь такой `hello` отвергается так же, как неверная привязка box-ключа, — `invalid-auth-signature`, 100 ban points, закрытие. Честные identity любой версии не затронуты: честный ключ — ненулевое кратное базовой точки в канонической кодировке и ни в одну отвергаемую кодировку не попадает.

**Ban — только за собственный ключ пира.** 100 очков начисляются за ключ в СОБСТВЕННОМ `hello` пира — за ту identity, которой он аутентифицируется. Такой же ключ внутри содержимого, которое пир лишь пересылает, — подписанной записи identity, ключа отправителя, приложенного к DM, записи `push_identity`, подписанта маршрутного анонса, ответа на lookup, `auth.pubkey` датаграммы, `src_pubkey` файловой команды, — отвергается молча, без штрафа переславшему: он не автор, а у релея на старой сборке нет правила, которое бы такой ключ отвергло.

### observed_address (обнаружение NAT)

- Ответчик включает IP инициатора (без порта) как видит сокет TCP ответчика
- Используется для обнаружения NAT (например, локальный IP ≠ наблюдаемый IP)
- **Построение консенсуса**: сравнивать через 2+ наблюдений пиров
- Только информационное; не влияет на логику соединения

### Согласование advertise-адреса

Модель истины для advertise-endpoint пира — пассивное обучение из
входящего TCP `RemoteAddr`; host'а hello не несёт. После получения
`hello` ответчик выводит решение один раз из: (a) наблюдаемого TCP IP, (b) флага `listener` и (c) поля
`advertise_port`. Возможные исходы:

- `non_listener` — пир явно объявил `listener="0"`. Принимается как
  direct-only: используется в рамках сессии, не анонсируется другим пирам.
- `undeclared_listener` — `listener` отсутствует, пуст или несёт что
  угодно кроме `"0"` и `"1"`. Флаг `listener` — единственный источник
  истины для гейта «достижимость пира», поэтому фрейм, в котором флаг
  опущен (или несёт forward-совместимое значение, которого ответчик не
  знает), трактуется как direct-only. Peer hello всегда объявляет флаг;
  клиентский hello (`client="desktop"`) его опускает, так что этот исход —
  часть текущего протокола, а не legacy.
- `match` — наблюдаемый IP является world-routable IPv4/IPv6 адресом.
  Принимается как announceable. Персистируемый кандидат —
  `<observed_ip>:<advertise_port>`, где `advertise_port` — self-reported
  значение из hello-фрейма, если оно попадает в диапазон `1..65535`
  включительно, иначе `config.DefaultPeerPort` (`64646`).
- `local_exception` — наблюдаемый IP non-routable
  (loopback/приватный/link-local/CGNAT/ULA) либо не парсится как IPv4 /
  IPv6. Принимается как direct-only; announce-кандидат не пишется
  никогда. Non-routable observed IP не должен утекать в peer exchange.

Ответчик НИКОГДА не отклоняет соединение по основанию advertise-learning
и не отправляет никакого mismatch-сигнала на проводе. Входящий
source-порт TCP-соединения НИКОГДА не переиспользуется как
listening-порт — кандидаты всегда пара observed IP + `advertise_port`
(либо default fallback). Пути коррекции тоже нет: ни одна
поддерживаемая версия не сообщает пиру, что его advertised-адрес неверен.

Исходящий hello и welcome не несут локальный advertise-host, и поля для
него во фрейме нет: ключ `listen`, присланный кем угодно, отбрасывается
при декодировании фрейма и ни на какое решение не влияет. `listener`
несёт бинарный сигнал «есть листенер», а `advertise_port` — слушающий
порт.
`hello.advertise_port` и `welcome.advertise_port` заполняются из
`CORSA_ADVERTISE_PORT`, если это валидный PeerPort (`1..65535`),
иначе `config.DefaultPeerPort` (`64646`). Реальный локальный bind-порт
НИКОГДА не переиспользуется как advertised-порт — операторы регулярно
dial через NAT/port-forward, где эти два порта различаются.

`welcome.observed_address` оставлен на проводе как **NAT-detection
telemetry**: ответчик кладёт туда IP-часть входящего TCP `RemoteAddr`,
дайлер через `recordObservedAddress` копит голоса per peer identity,
и лог-запись `NAT detected` срабатывает, как только
`observedAddrConsensusThreshold` различных пиров сходятся на одном
world-routable IP, отличающемся от host-части локального
`cfg.ListenAddress`. Это единственный потребитель поля — нода никогда не
публикует собственный host на проводе. Операторы, которым нужно показать
externally-visible host пользователю, делают это через тот
диагностический лог.

Sticky-state правило: пир однажды записанный как `announceable` остаётся
announceable до явного события downgrade (приход `local_exception` после
предыдущего `match`, когда observed IP в более поздней сессии стал
non-routable). Последующий `undeclared_listener` или `non_listener` не стирает
прошлое доверие молча.

Фильтр peer exchange: в ответах `get_peers` релеятся только пиры, у
которых персистентное `announce_state` равно `announceable`. Пиры с
`direct_only` или с неустановленным `announce_state` никогда не
анонсируются наружу — они представляют разрешение на прямое
соединение, но не endpoint, достижимый третьей стороной. Пиры без
персистентной записи вообще (bootstrap / ручное добавление, которые
ещё не прошли handshake) проходят дальше и могут релеиться, чтобы
сеть могла расти с пустого состояния. Для активных CM-слотов фильтр
применяется к **обоим** ключам: канонический `slot.Address` и
fallback `slot.ConnectedAddress`. Convergence-писатель может положить
решение под любой из них (канонический, если первый dial попал в
настроенный endpoint; fallback, если выиграл альтернативный порт),
поэтому проверка только одного ключа даёт утечку direct_only-пира
всякий раз, когда второй ключ оказывается пустым.

Инвариант trusted IP для outbound-подтверждения: поле
`trusted_advertise_ip` в записи пира всегда содержит канонический
IPv4/IPv6 адрес — никогда hostname. Писатель успешного исходящего
соединения (`recordOutboundConfirmed`) отказывает любому вызову, в
котором аргумент dial-IP не парсится как конкретный IP-литерал, а его
caller берёт этот аргумент из `session.conn.RemoteAddr()` (живой
TCP-эндпоинт после резолва OS DNS), а не из `session.address`, где для
DNS- или вручную добавленных bootstrap-пиров по-прежнему лежит
неразрешённый hostname. Hostname, попавший в `trusted_advertise_ip`,
навсегда сломал бы downstream-сравнения, ключённые на канонический
IP. Если из живого соединения невозможно извлечь канонический IP —
запись пропускается: пир остаётся нетронутым на слое
advertise-convergence, а не учит плохое доверие по частичному
наблюдению.

Паритет convergence для raw/bootstrap-пути: исходящие соединения,
которые не проходят через managed-session state machine — TCP
fallback для `push_notice`, используемый для доставки bootstrap в
`sendNoticeToPeer`, и legacy fresh-dial в `syncPeer`, используемый
для sender-key recovery и forced refresh, — проходят ту же проверку
`welcome`, что и сессия (минимальная версия протокола, затем
обязательный `challenge`), и используют тот же пост-`auth_ok`
convergence writer, что и managed-путь. Все три
call site сходятся в `recordOutboundAuthSuccess(peerAddress, remoteAddr)`,
который принимает wrapper-форму `host:port`, берёт канонический
dial-IP и порт и вызывает `recordOutboundConfirmed`. Строковая
сигнатура держит helper вне §2.6.26 `net.Conn` carve-out'а: функция
не рождает и не уничтожает `(net.Conn, ConnID)` binding и не
принимает решение до регистрации — значит, и принимать `net.Conn` ей
нечего. Без этого общего хука пиры, достижимые только через
bootstrap fan-out или sender-key recovery fresh-dial, никогда не
получили бы `announce_state=announceable` или trusted advertise
triple, и их состояние разошлось бы с managed-путём.

### Семантика ролей ноды

- **full node** (`node_type="full"`): релирует трафик, хранит сообщения для gossip
- **client node** (`node_type="client"`): не релирует; отправляет только свои DM и delivery receipts upstream
- **listener=1** на client-ноде: может принимать входящие соединения но всё равно не релирует
- Desktop клиенты не отправляют поля `node_type` и `listener` (опущены из wire через `omitempty`)

### Группы адресов (поле networks)

Допустимые значения в массиве `networks`:
- `ipv4` — доступен на IPv4
- `ipv6` — доступен на IPv6
- `torv3` — Tor v3 onion адрес
- `torv2` — Tor v2 onion адрес (deprecated)
- `i2p` — I2P адрес
- `cjdns` — cjdns адрес
- `local` — только приватный/loopback
- `unknown` — тип адреса не распознан

Массив `networks` валидируется против overlay-адреса пира, как его видит receiver (`pc.Address()` — собран из верифицированного TCP IP плюс self-reported `advertise_port`). Например, если receiver наблюдает `192.168.1.100:64646`, допустимы только `ipv4` и `local`.

---

## Согласование capabilities

Поле `capabilities` позволяет аддитивное согласование функций без повышения `ProtocolVersion`. Каждая capability — строковый токен (например, `"mesh_relay_v1"`, `"mesh_routing_v1"`, `"mesh_routing_v2"`, `"file_transfer_v1"`). Оба пира объявляют поддерживаемые capabilities при handshake. Сессия использует только пересечение обоих наборов.

Capability-токены гейтят новые типы фреймов и поведения. Пир не должен отправлять capability-gated тип фрейма, если в согласованном наборе сессии нет соответствующей capability. Hello без поля `capabilities` — клиентская сессия вроде локального RPC-клиента десктопа или node prober, которые его не шлют, — считается с пустым набором и никогда не получает capability-gated типы фреймов.

**Согласованный набор принадлежит соединению, а не адресу пира.** Набор фиксируется рукопожатием одной сессии и внутри неё не меняется, но переподключение регистрирует сессию-замену под ТЕМ ЖЕ адресом дозвона, пока читатель предыдущей сессии ещё доставляет кадры. Поэтому гейт на приёме обязан отвечать по тому соединению, по которому кадр ПРИШЁЛ: разрешение по адресу судит пришедший кадр по набору, под которым его не отправляли, и это либо пропускает кадр за возможностью, которую пир на этом соединении не объявлял, либо дропает законный. В коде это закреплено типом параметра: `sessionHasCapability` принимает сессию, а адресный `sendTargetHasCapability` отвечает на другой вопрос — вопрос отправки: «способен ли сокет, по которому кадр уйдёт прямо сейчас» (`internal/core/node/capabilities.go`). На входящем направлении правило то же, но ключом служит id соединения, который не переиспользуется.

Текущие определённые токены:

- `"mesh_relay_v1"` — hop-by-hop relay через фреймы `relay_message` и `relay_delivery_receipt`.
- `"mesh_routing_v1"` — distance-vector routing через legacy-фрейм `announce_routes`.
- `"mesh_routing_v2"` — опциональное расширение `mesh_routing_v1`, включающее инкрементальные delta-обновления через фреймы `routes_update` и управляющий фрейм `request_resync`. v2 включается только когда negotiated-set содержит ПОЛНЫЙ v2-triplet `mesh_routing_v1` + `mesh_routing_v2` + `mesh_relay_v1` (см. `classifyDeltaMode` / `hasCapV2Triplet` в `internal/core/routing/announce.go`). Relay часть triplet'а, потому что send-side dispatch в `dispatchAnnouncePlaneFrameWithCaps` гейтит `SendRoutesUpdate` на тот же triplet — relay-less v2-классификация увела бы фрейм к sender'у, который его отвергнет, без legacy-fallback'а. v1 — базовый уровень: пир, который объявил v2 без v1, трактуется как v1-only, потому что первый sync (baseline) всегда идёт через legacy-фрейм `announce_routes` (или Phase 4 `route_announce_v3` с `kind="full"` для v3-triplet peer'ов) и, следовательно, требует v1 на приёмной стороне. Режим выбирается per-cycle снапшотом `AnnounceTarget.Capabilities`, взятым у сессии, которую выбрал announce loop; персистентная capability-запись peer-state реконсилируется к этому снапшоту в самом начале каждой per-peer goroutine, так что классификация читает единый derived-view caps выбранной сессии. Полный контракт см. в `docs/routing.md`: «Persistent caps как производная вьюха выбранного target-а» и «Выбор режима для announce delta».
- `"mesh_routing_v3"` — Phase 4 компактный announce wire-фрейм `route_announce_v3` (плюс signed-анонсы и explicit single-hop poison-reverse сигнал, который несётся как `mesh_poison_reverse_v1`). Как и v2, включается только когда negotiated-set содержит ПОЛНЫЙ triplet `mesh_routing_v1` + `mesh_routing_v3` + `mesh_relay_v1`; baseline/full sync к v3-triplet пиру идёт через `route_announce_v3` с `kind="full"`, а пиры без любого из трёх продолжают получать legacy `announce_routes` / `routes_update` без изменений. **Анонсируется по умолчанию** — env-флаг `CORSA_ENABLE_MESH_ROUTING_V3` по умолчанию включён после soak'а; оператор отключает через `=0` (или `false`/`no`/`off`), что возвращает ноду на legacy v1/v2 wire-путь. Поскольку переговоры используют пересечение, default-on нода всё равно говорит legacy с opted-out и старыми пирами. См. `docs/routing.md` «Phase 4» и `docs/cluster-mesh/phase-4-compact-wire-signed.md` §7.
- `"file_transfer_v1"` — гейт команд file transfer (трафик `FileCommandFrame`). Out-of-band DM `file_announce` не гейтится.
- `"mesh_datagram_v1"` — слой транспорта датаграмм в роли **конечной точки на транспортном уровне**: узел понимает конверт `datagram`, принимает адресованные ему датаграммы и отправляет свои, вместо того чтобы ответить `unknown_command` и закрыть соединение. О том, какие ТИПЫ датаграмм узел умеет обработать, токен не говорит ничего — для этого есть `dtypes` (см. ниже), — поэтому его объявляет любой узел с включённым слоем, каким бы ни был его реестр типов. Датаграмма пишется только в сессию, в согласованном наборе которой есть этот токен, причём требование распространяется на любого кандидата, включая чисто транзитного, — оттого токен и обязан означать ровно понимание конверта. Анонсируется за `config.Node.EnableDatagramV1` **и больше ни за чем**: durable-состояния у плоскости нет, поэтому нет ни барьера восстановления, который надо открывать, ни fail-closed-снятия, ни какого-либо рантайм-условия, при котором токен исчезает. Раньше он не выпускался при закрытом барьере и при обработке identity-типа без зарегистрированного издателя; оба условия ушли вместе с durable-половиной слоя. См. `docs/protocol/datagram.md` §6.
- `"mesh_datagram_transit_v1"` — готовность **пересылать чужие датаграммы**. Анонсируется только теми, кто действительно форвардит, то есть на практике full-нодами: клиентская нода объявляет один `mesh_datagram_v1`, поэтому честный сосед никогда не выберет её транзитом, но она по-прежнему принимает адресованное ей. Разделение принципиально и постоянно: транзитный кандидат обязан объявить оба токена, последнему хопу достаточно `mesh_datagram_v1`, а будущее повышение `MinimumProtocolVersion` делает проверку endpoint-а тривиальной, не стирая различия «конечная точка против транзита». Ни один из токенов не привязан к `mesh_relay_v1` или `mesh_routing_v1`: те гейтят `relay_message` и сегодняшнюю distance-vector плоскость, и ни то, ни другое не равно «я понимаю конверт датаграммы». **Ни один из токенов не снимается в рантайме**, поэтому ни одно соединение ради их отзыва не рвётся: переходы, которые это делали, принадлежали профильной машинерии, которой больше нет.

- **Профильных capability-токенов нет.** Реестр профильных имён `mesh_datagram_*_v1` когда-то выводил на провод дополнительные токены, чтобы список `req_caps` мог потребовать их от пути. И поле конверта, и реестр, и переход снятия убраны (`docs/protocol/datagram.md` §2.3); плоскость датаграмм объявляет ровно два ролевых токена выше.

### Сырой набор объявленных возможностей

Рядом с типизированным compile-time набором каждая сессия хранит **валидированный сырой набор объявленных имён**. Он нужен потому, что типизированное пересечение выбрасывает всякое имя, которого не знает локальная сборка, а ролевой гейт датаграмм (`docs/protocol/datagram.md` §6) обязан уметь сравнить незнакомое имя как строку.

Правила:

- границы — **≤ 64 имён, каждое `[a-z0-9_]` длиной ≤ 40 символов**;
- **нарушение границ обнуляет ВЕСЬ сырой набор**, а не отдельное нарушившее имя. Реакция зафиксирована, потому что «отбросить одно» и «отбросить набор» дают разное поведение в смешанных реализациях; следствие одно — пир теряет ролевой гейт датаграмм, который этот набор и читает;
- **сессия из-за сырого набора не рвётся**, и **типизированный набор ничем происходящим с ним не затрагивается**;
- сырой набор используется **только** ролевым гейтом датаграмм. Диспетчеризация кадров и все существующие решения продолжают работать на типизированном наборе.

Набор хранится на самом соединении (`netcore.NetCore` — единый источник истины для live-connection state) с зеркалом в исходящем `peerSession`: ровно та же схема, что уже используется для типизированного набора, потому что исходящий диспетчер адресуется по адресу пира и не имеет connection id.

### dtypes (набор типов датаграмм)

`hello` и `welcome` могут нести дополнительное поле `dtypes` — набор типов датаграмм, которые отправитель умеет обрабатывать как **конечная точка**. Для непосредственных соседей оно отвечает на вопрос, который обязательная миграция должна решить до первой отправки: «есть ли у той стороны обработчик этого типа?».

Wire-контракт закрыт целиком:

| Правило | Поведение |
|---------|-----------|
| Поле непустое | Означает **ровно перечисленные имена** и читается буквально: имени в списке нет — тип не поддержан |
| Поле пустое (`[]`) | Означает **пустое множество**: отправитель понимает конверт и не обрабатывает ни одного типа. Это утверждение, а не отсутствие поля |
| Поле отсутствует | Не называет **ни одного типа**. За пира, который ничего не сказал, ничего не домысливается — недоказанная поддержка равна отсутствию поддержки. На проводе эта форма по-прежнему отличима от пустой, и диагностика сообщает, какая пришла, но маршрутное решение у них одно |
| Порядок | Не значим |
| Дубликаты | Схлопываются — это множество, а не список |
| Границы | ≤ 64 элементов, каждый `[a-z0-9_]` длиной ≤ 64 символов |
| Нарушение границ | Поле целиком игнорируется и читается как **отсутствующее**, то есть не объявляющее ни одного типа. **Рукопожатие НЕ рвётся** — разрыв соединения из-за расширяемого поля противоречил бы самой идее слоя, а деградация к «этот пир не конечная точка» — консервативное направление |
| Время жизни | Набор фиксирован на время сессии. Смена набора означает новую сборку, то есть рестарт и новые сессии |

**Подразумеваемого набора нет.** Ранний черновик этого контракта резервировал за отсутствующим полем закрытый baseline-набор: `get_identity`, `post_identity`, `cached_identity`, `push_identity`. Это чтение снято до того, как хоть один из этих типов вышел: оно делало любого пира с `mesh_datagram_v1` конечной точкой для четырёх обработчиков, которых нет ни в одной сборке, а last-hop-гейт действовал по этому обещанию.

**Конечная точка всегда выпускает поле** — целиком, включая пустое. Узел, **у которого нет обработчика ни для одного типа**, выпускает `[]` — и по-прежнему объявляет `mesh_datagram_v1`, потому что конверт он понимает, кадры принимает и пересылает: обещание конечной точки про ТИПЫ живёт в этом поле, а не в имени возможности. Узел с выключенным слоем датаграмм не выпускает ничего: он вообще не говорит на этом конверте. Третьего случая нет: барьера восстановления, который мог бы не открыться, у плоскости больше не существует, поэтому узел либо имеет слой и выпускает поле, либо не имеет и не выпускает ничего.

Именно отсутствие объявленных типов делает last-hop-гейт честным: отправка **на** такой узел отвергается с `rejected(unsupported_dtype)` для любого типа, а не дропается молча у адресата, при этом сам узел остаётся полноценным релеем для чужих кадров.

При расхождении рукопожатия и подписанной identity-записи по `dtypes` **побеждает рукопожатие**: оно свежо по построению, тогда как запись переживает откат на сборку без типа.

---

## Обработка ошибок

На несовместимость версии:
```json
{
  "type": "error",
  "code": "incompatible-protocol-version",
  "error": "protocol version 27 is too old; supported 28..31",
  "version": 31,
  "minimum_protocol_version": 28
}
```

Обработка несовместимости версий запускает два независимых трека бана, выбранных по радиусу поражения. **Per-peer signal подавления шторма** срабатывает немедленно на первой несовместимой hello: responder эмитит `connection_notice{code=peer-banned, reason=peer-ban, until=now+peerBanIncompatible}` по всё ещё открытому ConnID до закрытия сессии, а dialler-side gate 6c.2 через `recordRemoteBanLocked` записывает ИМЕННО ЭТОТ `PeerAddress` как забаненный, что подавляет последующие dial'ы в сторону того же peer'а на все 24 часа окна. Notice привязан к peer'у, а не к IP, поэтому совместимые siblings за общим egress'ом (NAT gateway, VPN exit, Tor exit, multi-homed host) остаются достижимы — разовый mismatch протокола от одного соседа не должен превращаться в 24-часовой outage для всех на том же IP. **Transport-level IP blacklist** остаётся градуированным как safety net для устойчивого шума с того же IP: каждая несовместимая hello добавляет `banIncrementIncompatibleVersion` = 250 к ban-скору удалённого IP, и только 4-я попытка пересекает `banThreshold` = 1000, армируя 24-часовую блокировку на TCP-уровне. При пересечении порога `addBanScore` эмитит второй peer-banned notice с `reason=blacklisted` по соединению, которое его триггернуло, и с этого момента `handleConn` отвечает каждому TCP-attempt с этого IP только alert-ом отказа слушателя — без фрейма (`docs/protocol/session_v2.md`, «Отказы слушателя») — до истечения окна. **Overlay per-peer ban** работает параллельно: peer получает накопительный штраф (`peerBanIncrementIncompatible` = 250, порог `peerBanThresholdIncompatible` = 1000, т.е. требуется четыре несовместимых попытки), а **version lockout** записывается в `peers.json` только при подтверждённых версионных данных (когда `minimum_protocol_version` удалённого peer'а превышает локальную версию протокола). Градуированный overlay-трек существует, чтобы защитить известных peer'ов во время rolling-обновления, когда локальная нода может кратковременно оказаться на версии, с которой peer не может взаимодействовать, пока обе стороны не догонятся. Lockout'ы привязываются к криптографической identity peer'а при наличии; identity-less (только по адресу) lockout'ы истекают через 7 дней (`VersionLockoutMaxTTL`), чтобы устаревшие записи не блокировали адреса, которые позже могут принадлежать другому peer'у. Identity-bound lockout'ы сохраняются до обновления локальной ноды (изменение protocol version или client build). Версионные данные от несовместимого peer'а также передаются в `VersionPolicyState` ноды для обнаружения доступности обновлений: когда ≥3 уникальных peer identity сообщают о несовместимости (или ≥2 peer'а рекламируют более высокий `client_build`), нода сигнализирует `update_available` в `AggregateStatus`. Build-метаданные (`peerBuilds`, `peerVersions`) привязаны к сессии — заполняются во время handshake, очищаются при дисконнекте — поэтому только подключённые peer'ы влияют на build-сигнал. Эфемерные наблюдения истекают через 24 часа, но активные персистированные lockout'ы также вносят вклад в `update_available` — сигнал остаётся true, пока существует хотя бы один lockout, предотвращая потерю UI-подсказки об обновлении, пока нода остаётся частично заблокированной. RPC-команда `add_peer` является явным механизмом override оператора: она очищает version lockout, сбрасывает всю диагностику несовместимых версий и немедленно пересчитывает version policy.

**Восстановление двух-scoped по конструкции.** `handlePeerBannedNotice` маршрутизирует по reason: `reason=peer-ban` → per-peer `persistedMeta[address].RemoteBannedUntil`; `reason=blacklisted` → per-peer запись offender'а ПЛЮС in-memory набор эскалации `remoteIPBanOffenders`, а IP-wide запись `remoteBannedIPs[ip]` появляется только после накопления ≥ `ipWideRemoteBanMinOffenders` различных непросроченных offender'ов за egress'ом (IP-wide горизонт — `ipWideRemoteBanMinOffenders`-я по величине дата истечения среди живых offender'ов). Размотать при восстановлении нужно только два ПЕРСИСТЕНТНЫХ scope — набор offender'ов волатилен — поэтому успешный исходящий handshake (`recordOutboundAuthSuccess`) с ЛЮБЫМ пиром на ранее забаненном host'е должен очистить только те два scope, за которые он может обоснованно говорить, под одним write-захватом `peerMu` (с вложенным `ipStateMu` для IP-wide очистки) и единственным `flushPeerState` после него, чтобы восстановление нельзя было разорвать крашем или рестартом: (1) собственную per-peer запись `RemoteBannedUntil` handshaking-пира через `clearRemoteBanLocked` — безусловно, потому что сам handshake является прямым доказательством, что этот адрес снова нас принимает; no-op, если записи для этого пира нет; (2) IP-wide запись `remoteBannedIPs` через `clearRemoteIPBanLocked`, ключённую на канонический host, выведенный из дозвонённого эндпоинта, так что каждый sibling-`PeerAddress` за этим egress IP освобождается гейтом дайлера вместе с хостом, принёсшим восстановление — успех одного sibling говорит за всех siblings, потому что `reason=blacklisted` — это IP-scoped решение. Per-peer записи с `reason=peer-ban` на ДРУГИХ sibling-адресах намеренно НЕ трогаются IP-wide recovery: это автономные решения ответчика, scoped к конкретным адресам, и успешный handshake с sibling не является доказательством, что ответчик простил какой-либо другой конкретный адрес. Любая из двух очисток, вернувшая `true`, триггерит общий `flushPeerState`, чтобы on-disk snapshot соответствовал in-memory состоянию до следующего dial-цикла. Гейт дайлера (`isPeerRemoteBannedLocked`) консультирует обе таблицы на каждом кандидате, поэтому одной записи в любом scope достаточно для подавления — никаких зеркал на стороне sender, никакого третьего пути очистки, никакой пары таблиц, которая могла бы рассинхронизироваться.

На неудачу аутентификации:
```json
{
  "type": "error",
  "code": "auth_failed",
  "message": "invalid signature"
}
```

Одновременное подключение (оба направления разрешены):

Когда два узла одновременно подключаются друг к другу, каждый из них получает и inbound, и outbound TCP-соединение к одному и тому же пиру. Ранее ответчик отклонял inbound с кодом `duplicate-connection`, но это ломало однонаправленную доставку gossip: отклонённая сторона не имела outbound-сессии и не могла пересылать сообщения. Теперь оба соединения сосуществуют; уровни маршрутизации и здоровья дедуплицируют по identity пира.

Код ошибки `duplicate-connection` устарел и больше не отправляется. Устаревшие клиенты должны трактовать его как no-op.

См. [errors.md](errors.md) для полного справочника ошибок.

---

## Группы адресов (сетевая достижимость)

- каждый адрес пира классифицируется в сетевую группу: `ipv4`, `ipv6`, `torv3`, `torv2`, `i2p`, `cjdns`, `local` или `unknown`
- классификация следует подходу `CNetAddr::GetNetwork` — каждый адрес принадлежит ровно одной группе
- при запуске нода вычисляет доступные группы: IPv4/IPv6 всегда доступны; Tor и I2P требуют SOCKS5-прокси (`CORSA_PROXY`); CJDNS использует собственный tun-интерфейс и через прокси не работает — пока не поддерживается
- при выборе кандидатов для подключения пропускаются адреса из недоступных групп — clearnet-нода не будет пытаться подключиться к `.onion` или `.b32.i2p` адресам без прокси
- ноды объявляют свои доступные группы в `hello`-фрейме через поле `"networks"` (например `["ipv4","ipv6","torv3"]`); принимающая нода валидирует декларацию по advertised-адресу пира — overlay-группы (torv3, torv2, i2p, cjdns) принимаются только если advertised-адрес принадлежит соответствующему overlay; clearnet-группы (ipv4, ipv6) принимаются всегда; это предотвращает получение `.onion`/`.i2p` адресов clearnet-пирами через ложную декларацию
- обмен пирами (`get_peers` → `peers`) фильтрует адреса по пересечению объявленных и верифицируемых групп; если пир не передал `"networks"`, достижимость выводится из его advertised-адреса (а не TCP-эндпоинта); локальные/приватные адреса никогда не передаются
- поле `network` в `peers.json` записывает группу каждого пира для диагностики

---

## Машина состояний

```mermaid
stateDiagram-v2
    [*] --> HelloSent: Инициатор отправляет hello
    [*] --> HelloReceived: Ответчик получает hello

    HelloSent --> WelcomeReceived: Ответчик отвечает welcome
    HelloReceived --> WelcomeSent: Ответчик отправляет welcome

    WelcomeReceived --> AuthSessionSent: Challenge получен
    WelcomeReceived --> Refused: Версия ниже минимальной, нет challenge или error
    Refused --> [*]: Закрыто, после hello ничего не отправлено

    AuthSessionSent --> AuthOkReceived: Ответчик принимает
    AuthOkReceived --> Ready: Auth пройден

    AuthSessionSent --> AuthFailed: Неверная подпись
    AuthFailed --> [*]: Закрыто, blacklist +100 points

    WelcomeSent --> WaitingAuth: Challenge отправлен

    WaitingAuth --> AuthOkSent: Подпись верна
    AuthOkSent --> Ready: Auth завершён
    WaitingAuth --> AuthFailed: Подпись невалидна

    Ready --> [*]: Команды протокола доступны
```

*Машина состояний handshake: от начального контакта до готовности к командам протокола*
