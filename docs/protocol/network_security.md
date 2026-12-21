# Network Security — Transport Layer Hardening

## Overview

This document describes the defense-in-depth security measures protecting the CORSA node's TCP listener and HTTP RPC server against denial-of-service (DoS), resource exhaustion, and abuse attacks. These protections operate at the transport level, below the application protocol logic.

All limits are tuned for legitimate P2P node behavior: persistent connections with occasional heartbeats and command bursts. The thresholds are generous enough to avoid false positives while stopping automated attacks.

## Protection Layers

### 1. Per-IP Connection Rate Limiting

**File**: `internal/core/node/conn_limiter.go`, `internal/core/node/accept_inbound.go`

This section and the per-IP cap apply to an **external** source. A loopback source — the onion entry — is admitted by its own class instead: see §1a. Every incoming TCP connection from an external source is checked against a per-IP fixed-window counter before any resources (goroutines, buffers, maps) are allocated. If an IP exceeds the configured rate, the connection is refused at the accept level: it gets the TLS refusal alert from a bounded pool of senders (or, with every sender busy, an immediate close), and the accept loop never waits for it — see `docs/protocol/session_v2.md`, "Listener refusals". The per-IP cap below, the shared connection budget and the blacklist refuse the same way.

The window opens at an IP's first attempt and lasts `defaultConnRateWindow`. Attempts inside it are counted, and every attempt past `defaultConnRateLimit` is refused. The first attempt once the window has run its full length (elapsed ≥ the window) opens a new window with a count of 1. This is a fixed window, not a sliding one: a sender can place up to twice the limit around a window boundary. Time is read only through a clock injected when the limiter is built — the wall clock in production — so window expiry is tested at exact instants.

**Every IP's entry is bounded in time.** The limiter keeps one entry per source IP, and an attacker that cycles source addresses would otherwise grow that map for the life of the process. `connRateLimiter.sweepIdle` drops every window that started more than `defaultConnRateWindow` ago; `bootstrapLoop` runs it on every 2-second tick through `Service.sweepIdleRateLimiters`, so an IP's entry is removed on the first tick after its window has expired. The horizon is the window itself, read from the same field the reset rule uses, so it cannot be set below it, and dropping an entry grants nothing: the reset rule opens a fresh window at elapsed ≥ the window, the sweep drops only at elapsed > the window, so the IP's next attempt counts 1 either way, and an IP still inside its window keeps its count. The sweep runs with no domain mutex held and takes only the limiter's own leaf mutex.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `defaultConnRateLimit` | 10 connections/window | Legitimate peers maintain 1–2 persistent connections |
| `defaultConnRateWindow` | 10 seconds | Detects burst floods while tolerating reconnection storms |
| `maxConnPerIP` | 8 concurrent connections | Hard cap prevents slow-drip resource exhaustion |

### 1a. Loopback Inbound Class

**Files**: `internal/core/node/loopback_inbound.go`, `internal/core/node/identity_penalty.go`, `internal/core/node/accept_inbound.go`; the class type is `domain.InboundSourceClass`.

Every inbound onion connection arrives from the local Tor daemon, so the listener sees it from loopback (`127.0.0.0/8`, `::1`, or the IPv4-mapped `::ffff:127.0.0.1`). Under the per-IP rules of §1 and the IP ban of §8 that one address stood for every onion peer at once: eight connections and ten new ones per ten seconds for the whole onion entry, and one misbehaving onion peer could get `127.0.0.1` banned for a day, cutting every other onion peer off. A loopback source is therefore admitted by a class of its own, for v2 and legacy connections alike:

- **no per-IP rate, no per-IP cap, no IP score and no IP blacklist** for a loopback source. A ban entry for a loopback IP left by an earlier build is not consulted;
- **budgets of the whole class**, never of one connection, so reconnecting opens nothing new;
- **the node's own bounds apply on top**: the shared connection budget and the inbound limit, the node's bound of 64 v2 handshakes, the alert pool.

| Bound | Value | Rationale |
|-------|-------|-----------|
| Connections held at once (`loopbackActiveBound`) | 64; on a node with an inbound capacity (`MaxIncomingPeers`, or the shared budget minus its outbound reserve, whichever is smaller) a quarter of it, at least 8, at most 64 | Eight times what the whole onion entry had before; the quarter is the share the class already holds of the node's handshakes (16 of 64), so loopback cannot take the whole inbound capacity from the clearnet entry. The floor of 8 is what the onion entry had under the per-IP cap, so a capacity below 32 never leaves it worse off; below 8 the node's own inbound bound is the one that refuses |
| New connections (`loopbackMaxNewPerWindow` per `loopbackNewWindow`) | 100 per 10 s, over a **sliding** window | Ten times the per-IP rate the onion entry shared; about one reconnect of every held connection per window and a half. Sliding, unlike §1's fixed window, so no 10 s ever admits more than 100 — a fixed window lets twice the bound through across its boundary |
| v2 handshakes in flight past their ClientHello record | 16 of the node's 64 | `inbound_handshakes.go`, `docs/protocol/session_v2.md`, "Listener refusals" |
| Identities scored (`productionIdentityPenaltyPolicy`) | 4 096; at capacity the unbanned identity scored longest ago gives way — a ban is never lifted to make room; with every entry banned, the session whose charge cannot be recorded is closed | Each needs a full v2 handshake and a violation within the class rate: filling the store takes at least about seven minutes, for a few hundred kilobytes |

**Status of the numbers: chosen, not measured. They are to be checked by measurement (the Tor measurement and the onion stand) before release.**

A connection over a budget gets the TLS refusal alert like any listener refusal: `loopback-max-conn` for the connections held at once, `loopback-conn-rate-limit` for the rate. A slot is taken in the accept loop before any per-connection resource exists and is given back when the handler ends — on close, on a refusal further down (the shared budget, the handshake bounds) and on the node's shutdown.

**Violations.** Loopback is not trust: authentication, pins and the refusal to downgrade apply to the class exactly as to an external source. What changes is who a violation is charged to (`addBanScore` → `chargeLoopbackViolation`):

- **before a v2 proof** — a legacy connection, whatever identity its hello claims — the connection is condemned: its read loop ends it once the reply to the offending frame went out. Nothing else is charged; an identity a legacy hello claims proves nothing and is never scored;
- **on a v2 session** the identity the session proved is scored, with the same increments, threshold (1000) and ban length (24 h) as an IP. Any session of a banned identity that commits a violation — the one that crossed the threshold, or another one open since before the ban — gets the `peer-banned` notice with reason `peer-ban` (not `blacklisted`: no IP is banned) and is condemned; every later loopback v2 session of that identity is closed as soon as it proves it. The identity ban applies to the loopback entry only — an external source is scored and banned by its IP as before. Expired bans and idle scores leave on the `bootstrapLoop` tick.

The class is switched off together with the per-IP limits on a test or load-stand node: then it counts but refuses nothing, and a banned identity is not refused.

**Limitation: the class is read from the source address.** The node has a single listener, so a local process on the same machine arrives from loopback exactly as the Tor daemon does and falls into the same class, sharing its budgets. A dedicated onion listener would let the class be read from the listener's configuration instead; the node has no such setting. Conversely, a Tor daemon in another container or on another host forwards onion connections from its own, non-loopback address: they are then one external source under §1 and §8 — eight connections, ten new per ten seconds, and an IP ban that cuts the whole onion entry off — and the class does not apply.

**Residual risks, accepted.**

- **One attacker can take the whole class.** Through Tor, with fresh legacy identities or none, one attacker can hold every slot and spend the whole rate of the class; honest onion peers are then refused until it stops. The clearnet entry does not suffer: the class is bounded inside the node's own bounds and its handshakes inside its share of them. Nothing inside the class tells one onion peer from another before a v2 proof.
- **The identity ban does not stop a Sybil.** A fresh identity costs nothing, so the ban stops a peer that keeps its identity; one that changes it is bounded only by the class budgets.
- **Onion-only node.** On a node whose inbound comes only through Tor the class bounds all of its inbound: with no inbound capacity set that is 64 connections and 100 new per 10 s, with one set a quarter of it (at least 8). Such a node needs a capacity of four times the onion connections it wants to hold.

The class is reported by `fetchRouteSummary`, section `loopback_inbound` (`docs/rpc/routing.md`): its bounds, the connections held and the handshakes in flight now, what it admitted, and its refusals and closes by cause.

### 2. Inbound Read Deadline (Slowloris Protection)

**File**: `internal/core/node/admission.go`, `internal/core/node/session_liveness.go`, `internal/core/node/service.go`

Every frame read on an inbound connection has a deadline, and the deadline has two parts. The WAIT for the next frame ends at the first byte the socket delivers (for v2 the socket's bytes, not TLS records, so a record trickled byte by byte does not extend the wait); from that byte the FRAME must end within `inboundReadTimeout`. Before the connection is a session — the first byte, every handshake frame — the wait is `inboundReadTimeout` as well. Once it is a session (its heartbeat running) the wait is `inboundSessionIdleTimeout`, fitted to the peer's heartbeat. A missed deadline closes the connection. This prevents Slowloris-style attacks where an attacker opens a connection and trickles data, or stalls its handshake, to hold the goroutine and connection slot indefinitely, without cutting an idle session that carries nothing but heartbeats.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `inboundReadTimeout` | 120 seconds | A frame from its first byte to its end; every wait before the connection is a session. Unchanged from every released build |
| `inboundSessionIdleTimeout` | 165 seconds (`heartbeatInterval` + `pongStallTimeout`) | The wait for the next frame of an established session. The slowest dialler — a released build (v28–v30) — pings at most 2 min 14 s apart; 31 s remain for delivery. The stale-inbound sweep (`evictStaleInboundConns`) uses the same threshold |

The heartbeat schedule these bounds are fitted to: the dialler of a session pings every `diallerHeartbeatInterval` = 75 s plus a jitter of up to 14 s, the listener every `heartbeatInterval` = 2 min plus up to 14 s, and a ping unanswered for `pongStallTimeout` = 45 s ends the session on either side. The dialler pings more often because its pings are what the listener's read bound waits for, and every released build (v28–v30) still closes an inbound connection after 120 s without a whole frame: pings at most 89 s apart leave it 31 s for delivery. A peer that stops answering is dropped by the dialler within 75 s + 14 s + 45 s = 2 min 14 s and by the listener within 165 s.

### 3. Per-Connection Command Rate Limiting

**File**: `internal/core/node/conn_limiter.go`, `internal/core/node/token_bucket.go`, `internal/core/node/service.go`, `internal/core/node/peer_management.go`, `internal/core/node/peer_sessions.go`

Each inbound TCP connection has a token-bucket rate limiter for command frames. This is separate from the relay rate limiter (which covers `relay_message` only). When the bucket is exhausted, the connection receives a `rate-limited` error and is closed, and the IP receives ban points. Each outbound session this node dialled has a bucket of the same limiter too, keyed `outbound:<connID>` and charged only for the announce control frames (`request_resync`, `route_poison_v1`, `route_poison_v2`) arriving on it (`outboundControlFrameAllowed`); an exhausted outbound bucket drops the frame and keeps the session.

The bucket is the package's shared `tokenBucketSet`, the same one behind the relay and announce limiters: a fresh connection starts with the full burst, tokens are fractional and refill at `cmdRefillRate` per elapsed second up to the burst, each command costs one token, and time is read only through a clock injected at construction (the wall clock in production).

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `cmdBurstPerConn` | 100 commands | Absorbs legitimate batch operations |
| `cmdRefillRate` | 30 commands/second | Well above normal peer behavior (~5/s sustained) |
| `banIncrementRateLimit` | 200 ban points | Signals intentional abuse; 5 violations → blacklist |
| `cmdLimiterIdleAge` | 5 minutes | Idle horizon of the sweep below; far above the ≈3.3 s a drained bucket needs to refill |

**Bucket lifetime.** An inbound connection's bucket is keyed by its remote address and removed when the read loop exits (`removeConn`); an outbound session's bucket (`outbound:<connID>`, charged for `request_resync` / `route_poison_v1` / `route_poison_v2` arriving on a session this node dialled) is removed by the goroutine that dispatches that session's frames once it can dispatch no more (`dropOutboundControlFrameBucket`), whoever withdrew the session-map entry: the connection manager's teardown withdraws the entry while the serve loop may still drain buffered inbox frames, and a control frame dispatched then would otherwise recreate a bucket nobody drops. These removals release a closed connection's bucket at once; the bound behind them, for a bucket any future path forgets, is `commandRateLimiter.sweepIdle`, run on every 2-second `bootstrapLoop` tick through `Service.sweepIdleRateLimiters`: it evicts a bucket not refilled for longer than `cmdLimiterIdleAge` (a bucket idle for exactly that long is kept). The horizon is part of the bucket policy (`tokenBucketPolicy.idleAge`), not something the caller passes, and the shared `tokenBucketSet` never sweeps sooner than a full refill (`cmdBurstPerConn / cmdRefillRate`, rounded up) whatever a policy declares, so an evicted bucket would have been full anyway; the relay and announce limiters get the same guarantee from the same set; a connection that keeps sending while drained restamps its bucket on every refused command and is never evicted. The sweep runs with no domain mutex held and takes only the bucket set's leaf mutex.

**Exempt classes, and how the exemption is decided.** Three classes skip the
bucket: `file_command` (the file data plane), the BULK announce frames
(`announce_routes` / `routes_update` / `route_announce_v3`), and `datagram`
while the datagram layer exists to charge its own per-neighbour budget. The
announce CONTROL frames (`request_resync`, `route_poison_v1`,
`route_poison_v2`) are deliberately NOT exempt. The exemption is decided from
the **top-level** `type` of the raw line (`classifyFrameLine`), never from the
first `"type"` the line happens to contain: those two answers differ on a
nested or a duplicated key, and it is the SENDER who chooses which reader gets
which — a line reading `{"a":{"type":"file_command"},"type":"ping"}` was exempt
by the first answer and executed as the second. The rule is therefore
**fail-closed**: a line that does not name its top-level type unambiguously
pays the limiter, and what it really was is decided by the dispatcher below.
The limiter runs **before authentication**, so a bypass here is exploitable by
any accepted socket.

**The exemption on this direction is decided from the TYPE alone**, and that is
narrower than it sounds only for `datagram`, which additionally requires a layer
to charge. `file_command` is gated on auth plus `file_transfer_v1` in
`dispatchNetworkFrame` — one step BELOW the limiter — so a socket that has proven
nothing still skips the bucket by naming the type unambiguously and is refused
only after the parse. The outbound peer-session reader is stricter about the same
plane (§5a): there the exemption additionally requires the negotiated capability
and a live file router.

**Exhausting a replacement budget is a SILENT DROP, never a tear-down.** This
is normative and it is where the two limiters differ in kind. The command
bucket is a control-plane defence: it protects the CPU a socket can spend on
commands, and blowing it is treated as abuse — `rate-limited`, ban points,
connection closed. The datagram admission of §5 is a data-plane budget: it
protects a neighbour's SHARE, and exceeding it means only that this frame is
not carried. So an exhausted datagram budget drops the current frame and
nothing else — no `rate-limited` frame, no TCP tear-down, no ban score — and
the neighbour learns of it by having paid. The rule is independent of the
frame's `dtype`, class and payload, which is what keeps bulk and file traffic
from inheriting a 30 cmd/s control-plane limit that was never meant for it.

**The charge comes before every refusal that depends on the frame.** A
neighbour is billable from connection state alone, so the budget is charged
first and the refusals follow: the role gate (the neighbour never advertised
the plane's capability), the size gate, the strict parser. A refusal placed above the charge is a refusal the sender gets for
free, and the cheapest verdict on the node then makes the most profitable
flood. The remaining exemptions on the old planes — `file_command` and the
bulk announce types — still refuse before their replacement budgets charge
anything; that gap is open and belongs to those planes.

### 4. JSON Nesting Depth Limit

**File**: `internal/core/protocol/frame.go`

Before `json.Unmarshal`, every inbound frame is scanned for nesting depth. The scanner runs in O(n) with zero allocations, correctly handling strings and escape sequences. Frames exceeding the depth limit are rejected before any JSON parsing allocation occurs.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `maxJSONDepth` | 10 levels | Frame struct has max depth 3; generous headroom without risk |

### 5. Transport Frame Size Limits

**File**: `internal/core/node/admission.go`

Two separate limits exist for different frame contexts:

| Limit | Value | Context |
|-------|-------|---------|
| `maxCommandLineBytes` | 128 KiB | Inbound TCP commands (handleConn) |
| `maxResponseLineBytes` | 8 MiB | Peer session and handshake response frames |
| `maxPeerCommandBodyBytes` | 128 KiB | Post-parse body check for peer session commands |
| `protocol.MaxFrameLine` | 128 KiB | Writer-side budget for command-plane writes |
| `protocol.MaxResponseLine` | 8 MiB | Writer-side budget for peer-session response writes |

The `readFrameLine` function enforces limits incrementally during the read, rejecting oversized frames before allocating the full buffer.

**Writer-side enforcement (`MarshalFrameLineWithLimit`).** `internal/core/protocol/frame.go` exports the contextual `MaxFrameLine = 128 KiB` and `MaxResponseLine = 8 MiB` constants and rejects any frame whose JSON-encoded wire line (including the trailing newline) exceeds the supplied budget with `ErrFrameTooLarge` (wrapped via `fmt.Errorf` so callers detect it through `errors.Is`). The constants are kept in lock-step with the receive-side `maxCommandLineBytes` and `maxResponseLineBytes` guards: a frame that the writer accepts MUST decode under the receiver's guard, byte-for-byte newline included. Two contextual writer paths apply:

- `writeFrameToInboundConn` (inbound TCP) calls `MarshalFrameLineWithLimit(frame, MaxFrameLine)` — receiver dispatches via `handleConn`'s 128 KiB command-plane reader.
- `peerSessionRequest` (outbound peer sessions) calls `MarshalFrameLineWithLimit(frame, MaxResponseLine)` — receiver dispatches via `readPeerSession`'s 8 MiB response-plane reader, which legally batches multi-message responses (contacts, messages, inbox).

The announce plane is special-cased to use `MaxFrameLine` regardless of which end opened the TCP connection, because the receiver dispatches announce frames through the inbound-style command-plane reader. The current announce-plane frame set is enumerated by `isAnnouncePlaneFrameType` in `internal/core/node/routing_announce.go` and covers `announce_routes` (legacy v1 full sync), `routes_update` (v2 delta), `request_resync` (v2 control), `route_announce_v3` (Phase 4 compact full / delta), and `route_poison_v1` (Phase 4 single-hop poison-reverse). The size-aware chunkers `chunkAnnounceEntriesBySize` (legacy + v2) and `chunkRouteAnnounceV3EntriesBySize` (v3) pack entries greedily into wire-safe chunks under the 128 KiB ceiling; the receive-side outbound peer-session reader (`readPeerSession`) drops any of these frame types that arrives larger than `MaxFrameLine` even though its own line buffer accepts up to `MaxResponseLine`. The fixed-size control frames in the set (`request_resync`, `route_poison_v1`) never approach the cap on their own — they are listed for the same enforcement so a buggy or hostile peer cannot pad them past 128 KiB to bypass the guard.

Callers treat `ErrFrameTooLarge` as a self-bug rather than a peer fault. Disconnecting the peer on a self-built oversize frame would only restart the same frame on the next session; instead the frame is dropped with an `outbound_frame_too_large_dropped` / `frame_inbound_too_large` / `announce_routes_entry_oversize_dropped` log line and the session continues. The upstream layer that built the frame is responsible for shrinking the payload before reaching the marshal step. Without this guard, a bug in any of those layers would cap-trip the receiver, the receiver would close the connection, the sender would mark the peer disconnected, both would redial, and the network would enter a reconnect storm.

The shared, unguarded `MarshalFrameLine` entry point still exists for generic infrastructure (`netcore.NetCore.Send` / `SendSync`) where the direction of the frame is unknown to the marshaller; in those paths the budget is enforced upstream by the caller that knows whether the frame is travelling on the command or response plane. The `RawLine` fast-path inside `MarshalFrameLine` is intentionally unchecked, but `MarshalFrameLineWithLimit` does enforce the budget against `RawLine` because that path still produces bytes that hit the same wire limits at the remote.

### 5a. Response-Plane Per-Neighbour Admission (peer sessions)

**File**: `internal/core/node/peer_session_admission.go`

The outbound peer-session reader (`readPeerSession`) is the widest reader on the node: it accepts up to `maxResponseLineBytes` (8 MiB) per line, because two reply types legitimately need it. That width is metered per authenticated neighbour, and the metering is **protocol-observable** — a peer that exceeds it loses frames and, if it keeps going, the session.

**Where the budget sits relative to the read.** The reader stops at `protocol.MaxFrameLine` (128 KiB) — the budget every frame type is entitled to. Only at that boundary, and *before* the remainder of the line is pulled off the socket or copied, does it ask whether the line has earned more. Growing past 128 KiB requires all three of:

1. the line's first bytes name a type in `hasWideFrameLineBudget` (`contacts`, `push_message`) — `protocol.Frame` declares `type` first, so every frame a Corsa peer marshals names itself in its first few dozen bytes;
2. for a REPLY type (`contacts`), a matching request is outstanding on that session;
3. the neighbour's raw budget is not empty.

A line that fails any of them is refused, its remainder discarded without allocation, and the bytes read charged to the neighbour. The complete line then charges the shared budget **before** `protocol.ParseFrameLine` is reached.

**The inbound command reader stages its read too, and for the CLAIM rather than for an extension.** `readInboundCommandLine` runs the same staged read with `maxCommandLineBytes` (which *is* `protocol.MaxFrameLine`), and its entitlement callback always answers zero: no type is entitled to more than the strict budget on that reader. What the staging buys there is the type named in the line's first bytes — the only name an over-long line will ever have, since the rest of it is never read and nothing downstream will classify it. That claim is what lets the two readers apply ONE rule to an oversize `datagram` line (see below) instead of two.

| Budget | Value | Rationale |
|--------|-------|-----------|
| `peerSessionBytesPerSecond` / `peerSessionByteBurst` | 4 MiB/s, 16 MiB burst | Sized off the widest legitimate producer, the file-transfer chunk stream (16 KiB raw ≈ 29 KiB wire, stop-and-wait per transfer ≈ 1.5 MB/s on a 20 ms link), with room for concurrent transfers plus DM delivery and the announce plane on the same session. The burst is four seconds of the rate |
| `peerSessionFramesPerSecond` / `peerSessionFrameBurst` | 256/s, 1024 burst | An order of magnitude above the inbound command plane's `cmdRefillRate` (30/s), which this reader has no equivalent of. The burst swallows a connect-time full sync (chunked at `maxRoutesPerAnnounceFrame` = 100 routes per frame) with traffic continuing underneath it |
| `peerSessionPushBytesPerSecond` / `peerSessionPushByteBurst` | 512 KiB/s, 2 MiB burst | The separate sub-budget of unsolicited `push_message` — the only wide-budget type that arrives with no request behind it. ≈ 3 maximum-size DMs/s or ≈ 128 ordinary ones, against a sender whose push loop is ack-gated and ships one DM at a time. The burst is what bounds RESIDENT memory: it is the most a neighbour can pin in the 256-slot session inbox |
| `peerSessionViolationBudget` | 4 tolerated | Violations forgiven in the recent past; the next one ends the session. One violation must stay a dropped frame, because `hasWideFrameLineBudget` names the risk that a peer legitimately sends a large reply of a forgotten type |
| `peerSessionViolationDecayPerSecond` | 0.1 | Full forgiveness after 50 s of good behaviour, so the ledger means "violations in the recent past" and not "since the session opened" |

The sub-budgets **divide** the neighbour's budget and never extend it: a `push_message` charges both the shared byte bucket and the push bucket. Every bucket admits while it holds anything and may go into debt by at most one line, so a legitimate oversize frame is never cut in half by a bucket that is a few bytes short.

**Violations and teardown.** A violation is one of: a line past the strict budget that named no entitled type; a line whose type the pre-parse scan cannot resolve unambiguously; a line arriving with the neighbour's raw budget spent. Each is a silent per-frame drop with a `peer_session_admission_frame_dropped` warn. Past `peerSessionViolationBudget` the session is closed with an error wrapping `protocol.ErrRateLimited`, which `markPeerDisconnected` records as `rate-limited` in `LastDisconnectCode` and which `sessionCloseCauseFromError` attributes to the PEER, so the `disconnect_storm` quarantine accounts for it. The outbound direction has no `ConnID`-keyed ban surface (`addBanScore` keys on the IP of an accepted connection), so this ledger is the punishment model for this direction.

**One claim is carved out of the first case: `datagram`.** An oversize line whose first bytes name the datagram plane is refused by that plane's own size rule instead (`docs/protocol/datagram.md` §2, §4.1): the bytes go to its §5 per-neighbour budget — narrower than this one — the drop is counted as `frame_too_large`, and there is **no** violation on this ledger, no `rate-limited` and no teardown. A relay is not the author of the frame it forwards, and the punishment model here is for what a transit is obliged to check. The claim buys nothing else — the line is refused either way, so `{"type":"datagram",` moves a neighbour onto a stricter budget and nothing more — and it buys nothing at all when the datagram plane is not running or the neighbour has no billable key. To keep the session, the reader discards the remainder within one further `MaxFrameLine`; a line that has still not ended there is a stream rather than a frame, and the session ends as it always did.

**The file data plane is outside this budget entirely.** An ADMISSIBLE `file_command` charges neither the shared raw bucket nor the ledger — the same answer the inbound direction has given since the plane existed (`exemptFrameTypeFromCommandLimit`), and the two directions of one transfer disagreeing about it was a live defect: 4 MiB/s is ~144 chunk frames per second (16 KiB raw ≈ 29 KiB on the wire) and the file manager places no cap on how many transfers run at once, so ordinary use met an empty bucket, took a violation per chunk, and closed the session as `rate-limited` after five of them.

"Admissible" is three conditions and naming the type is none of them (`sessionFileCommandIsAdmissible`): the type is read from the **authoritative** top-level classification — the same answer `protocol.ParseFrameLine` gives the dispatch branch one gate later, never the pre-read claim; the session must have negotiated `file_transfer_v1`, which is the gate that decides whether the frame is processed at all, so a peer cannot buy an exemption for a frame this node will drop unread; and the node must have a file router to hand it to (no subsystem, no exemption — the same condition the datagram carve-out carries about its layer). The SIZE cap is untouched: `file_command` cannot buy the wide response budget, so a line past `MaxFrameLine` is still refused during the read, still charged and still scored. What is removed is the per-neighbour RATE, and the exposure is named rather than hidden — unlike the datagram plane the file plane has no §5 budget of its own to move the cost onto, so a neighbour that negotiated the capability can stream 128 KiB lines at line rate against the file router's own admission (nonce cache, TTL, signature). That is the exposure the accepted direction has always carried.

**Unsolicited replies.** `contacts` is refused at ANY size when no `fetch_contacts` is outstanding, before parsing. The outstanding request is registered by `peerSessionRequest` for the lifetime of the request, because the reader goroutine and the requester are different goroutines. This refusal is not scored: a reply to a request that timed out a moment ago is a slow peer, and its expensive form is already refused during the read.

### 5b. Contact-Reply Work Budget (the crypto stage)

**Files**: `internal/core/node/contact_verify_budget.go`, `internal/core/node/peer_session_admission.go`, `internal/core/node/peer_management.go`, `internal/core/node/service.go`

§5a meters what a neighbour makes this node READ. It does not meter what those bytes BUY, and for exactly one reply type the two diverge by four orders of magnitude: every element of a `contacts` array costs one `identity.VerifyBoxKeyBinding` — an Ed25519 verification, ~50 µs — and the array was walked in a bare loop with no bound at all.

The arithmetic is the finding. One serialised contact is ~265 bytes on the wire (a 40-character address, two 44-character base64 keys, an 86-character base64url signature and the JSON around them), so `protocol.MaxResponseLine` (8 MiB) admits ~31 600 elements — about 1.6 s of one core, for a reply to a `fetch_contacts` this node itself sent. The §5a byte burst (16 MiB) admits two of those back to back, and a reconnect starts a fresh session with a full budget. A byte budget cannot close this: the price of a byte is not constant across frame types, and raising the byte budget's precision to cover the most expensive one would starve the file-transfer stream it was derived from.

So the reply gets a second stage of its own, on the model the datagram layer already uses (`docs/protocol/datagram.md` §5): a **count cap read before the walk**, and a **work budget charged one token at a time, immediately before each signature check**.

| Limit | Value | Rationale |
|-------|-------|-----------|
| `maxContactsPerResponse` | 4096 entries | ~1 MiB on the wire, so the COUNT binds before the byte budget — which is the whole point. ~0.2 s of one core is the most one reply may cost. It is 64× `maxAnnouncePeers` (64), the cap the sibling reply `peers` already carries: `contacts` is legitimately a much larger set, but not an unbounded one |
| `contactVerifiesPerSecond` | 256/s | ~13 ms of one core per second per remote, ~26% of a core across twenty of them. Bounds a STREAM of replies, which one reply's cap cannot: this node asks for contacts once per session setup plus once per unknown-sender-key recovery pass |
| `contactVerifyBurst` | 4096 | Deliberately EQUAL to `maxContactsPerResponse`, not a multiple of the rate. A remote this node has not synced with recently meets a full bucket and immediately runs one full contact sync, so a smaller burst would leave an honest maximum-size reply half-verified — losing contacts silently instead of refusing them. Sixteen seconds to refill: demand here is a rare batch, not a stream |
| `maxTrackedContactVerifyRemotes` | 1024 buckets | The registry is a map keyed by peer attribution, which is a DoS surface of its own, so it is bounded — two orders of magnitude above the working set (a node holds tens of sessions; a recovery pass touches at most 1 + `senderKeySyncFanout`) at ~100 KB. What does not fit shares the tail bucket; nothing is evicted in debt |
| `contactVerifyIPv6PrefixBits` | /64 | The granularity an IPv6 endpoint is aggregated to before it becomes a key. A single IPv6 address is not an allocation — the customary customer assignment is a /64 with 2^64 free addresses inside it — so per-address keying would be one budget per free endpoint |
| `contactVerifySaturationWarnInterval` | 30 s | One `contact_verify_registry_saturated` line per interval, carrying the number of tail charges it speaks for. Matches `fireAndForgetDropWarnInterval`, the other per-event warn in this package |

**Order, and why it matters.** The count is read from `len()` **before the first element is touched**, so a reply past the cap costs ZERO verifications; refusing element by element would still let one reply buy a full budget's worth of crypto. The token is then charged **after** the structural completeness test and **immediately before** `VerifyBoxKeyBinding`: an incomplete entry never reaches a signature check, so it must not spend a token either, or an attacker would drain the budget with entries that are free to refuse and starve the entries behind them.

**Over the cap: refused whole, and scored.** The reply is refused rather than trimmed — `s.boxKeys` is a map, so the entries a trim would keep are chosen by Go's randomised iteration order, and importing an attacker-influenced random subset of a reply that already broke the contract is worse than importing none of it. The refusal charges one violation on the §5a ledger — the SAME ledger the wide-line refusals feed, so a peer cannot split its abuse across the two gates to stay under both — and past `peerSessionViolationBudget` the session is closed by `refuseOversizeContactsReply` itself, which does not delegate the teardown to the returned error: the callers of the contact sync are not the reader loop (`syncSenderKeys` logs and carries on by design). An exhausted work budget is NOT scored: it is reached only when this node asked for several syncs in quick succession, the verified prefix is kept, and the rest comes back on the next pass.

**The sending side has no count cap, and that is why the wire reply is built bounded.** The local `contacts` answer serialises every address in `s.boxKeys`, bounded only by `maxKnownIdentities` (50 000) plus the pinned trust store — there is no protocol-level limit on how many contacts a node may advertise. A receiver cap alone would therefore refuse every reply from an honest node that legitimately holds more than 4096 box keys. So `contactsFrameForNetwork` caps the WIRE reply at the same constant the receiver accepts, and only the wire reply: the local builder stays uncapped because it also answers the local RPC, where `dm_crypto` looks a recipient's box key up in the list and a cap would break key lookup for no security gain. The cap is spent DURING the walk, not on its result, and that is a budget statement rather than a formatting one. `fetch_contacts` is four bytes of intent; answering it by materialising all of `s.boxKeys` and then slicing the array to 4096 returned the correct bytes while charging the responder a full pass over its knowledge base plus two arrays sized by it, under `knowledgeMu.RLock` — a cheap remote request buying work proportional to the responder's state, which is the same amplification class §5b closes on the receiving side. The bounded walk stops at the cap, so the reply costs what the reply is: one array with room for 4096 entries and at most 4096 map reads. Which entries survive is still decided by Go's randomised map iteration, so successive fetches sample different subsets and a requester converges on the whole set over several passes. Making the bounded walk deterministic — sorting the addresses and keeping the first 4096 — was rejected: it costs the same and makes the tail of a large node's contact set permanently unreachable through this reply.

**One budget per remote, and it survives the connection.** The bucket is node-scoped (`contactVerifyRegistry` on `Service`) and BOTH importers charge it: the peer session (`syncContactsViaSession`) and the fresh recovery dial (`syncPeer`). Neither owns a budget of its own any more, and that is the whole point.

The fresh dial used to carry a non-refilling `singleReplyContactBudget` of `maxContactsPerResponse` per dial, on the argument that the connection carries exactly one reply and is then closed. The argument fails because the dial is not scheduled by this node's policy: `triggerSenderKeySyncAsync` starts a recovery pass in response to a DM frame whose `sender` fingerprint the SENDER writes, and the three gates around it — the per-sender single-flight, the per-hop slot and `maxConcurrentSenderKeySyncPasses` — bound CONCURRENCY only, releasing the moment a pass finishes. The per-sender cooldown is keyed on that same self-declared field, so varying it walks past the cooldown. A budget that is reset by opening a new connection, at a cadence the metered party chooses, is not a budget. The same reset existed on the session side for a different reason: `peerSessionAdmission`'s zero value is a full bucket, so a reconnect started a new one.

**What the bucket is keyed on: the endpoint, NOT the stated identity.** On this path the remote is not authenticated. Session auth runs in ONE direction — the responder issues the challenge and the INITIATOR signs it (`auth_session`, see `handshake.md`) — so on an outbound dial this node proves itself and learns nothing proven in return. `welcome.address` is a field the responder writes (which is why `learnIdentityFromWelcome` caches only key material that self-certifies), and `peerSession.peerIdentity` is that same unverified value; keying on either would let the remote choose its own budget key per connection, which is the finding one level up. The canonical IP the packets actually arrive from is the only attribution an outbound connection has that the remote cannot pick, and it is the attribution this node's ban surface already uses (`addBanScore`, `bannedIPSet`). Its cost is stated rather than hidden: distinct nodes behind ONE NAT address share one bucket. That is acceptable here — one full sync is one burst and it refills in sixteen seconds — and it would NOT be acceptable for the §5a byte budget, which is sized off a file-transfer stream those nodes would then have to share. **IPv4 is keyed per address; IPv6 is keyed per /64.** The key has to make minting an endpoint cost something, and the two families price it differently: an IPv4 address is a real allocation, while an IPv6 customer assignment is normally a /64 with 2^64 addresses inside it that cost nothing. Aggregating IPv6 to the /64 makes both families cost the same — a new allocation — and its collateral is the one already accepted for IPv4: two honest nodes that genuinely share a /64 (two machines on one home or hosting subnet) share one bucket, exactly as two nodes behind one NAT address do. A /64 is the narrowest boundary with that property; a /48 or /32 would merge unrelated customers of one ISP.

One carve-out: an overlay peer (`.onion`, `.b32.i2p`) is reached through the local SOCKS proxy, so its socket is shared by every overlay peer — those are keyed on the overlay NAME instead, which is also the stronger attribution, since a v3 onion name is the service's public key and the circuit terminates only at its holder. When no endpoint can be resolved at all (unit fixtures, a wrapper that has not published its endpoint), one shared `unattributed` bucket is used: an unattributable import must not be able to multiply itself by being unattributable in a new way.

**Bounded memory that cannot be traded for a reset.** The registry is capped at `maxTrackedContactVerifyRemotes`, and buckets leave it in exactly one place, `releaseRefilledLocked`, which needs two things at once. WHEN: a key the registry does not track charges while the registry is at its cap. A charge of a tracked key never releases anything, and below the cap nothing is released at all — there is no idle sweep, so the map is bounded by the cap alone. WHAT: every tracked bucket is refilled to that instant and EVERY one that then holds the full burst is dropped in that one pass, not just one; a bucket short of the burst by even a fraction of a token stays. A full bucket is byte-for-byte the one a newcomer would be given, so forgetting it forgives nothing. Full is not the same as idle: a bucket short by `d` tokens is full again `d / contactVerifiesPerSecond` seconds after its last charge — 1/256 s for a remote that spent a single token from a full bucket — and only a drained bucket needs the whole `contactVerifyBurst / contactVerifiesPerSecond`. The safety argument rests on fullness alone, so a release says nothing about how long the remote has been quiet.

A bucket in debt is never dropped. Dropping "the least indebted debtor" was tried and is still a reset, just a slower one: the newcomer gets a full bucket, so cycling through more endpoints than the registry holds buys a fresh burst per endpoint, and inside a single IPv6 assignment there are 2^64 endpoints to cycle through. So when the registry is full and nothing can be released, the newcomer does not displace anybody — it charges the **tail bucket**.

**The tail bucket: what "everything else" costs.** One bucket, at one remote's rate and burst, shared by every endpoint that does not fit while the registry is saturated. It is never reset and never evicted. The statement it buys is checkable and small: *whatever the tail contains, it never costs more than one more neighbour.* The two alternatives were rejected explicitly — evicting a debtor is the reset above, and refusing outright converts a memory bound into a denial of service in which an attacker who can saturate the registry decides that no new neighbour may ever sync contacts.

Saturation is a backstop state, not an operating mode: it needs 1024 distinct endpoints to be in debt at the SAME moment, while debt decays at 256/s per bucket, and a bucket only goes into debt by answering a `fetch_contacts` this node sent — which the recovery gates cap at three concurrent passes of at most `1 + senderKeySyncFanout` endpoints. Entering it is logged (`contact_verify_registry_saturated`, one line per `contactVerifySaturationWarnInterval` carrying the count it speaks for) precisely so an operator finds out if that reasoning is ever wrong.

**Honest-peer cost.** A peer this node has not synced with in the last sixteen seconds meets a full bucket and its whole maximum-size reply is verified. A genuine network drop and reconnect costs nothing extra — the bucket is the remote's, not the connection's, and it kept refilling while the link was down. The one degradation an honest peer can suffer that is not its own doing is arriving while the registry is saturated: it then shares the tail bucket with whatever saturated it, so its first sync competes for one budget instead of owning one. It is degraded, never locked out, and the tail is not a membership: the newcomer stays untracked, so each of its charges either finds a free slot or re-runs the release pass, and it gets its own bucket on the first of its charges that finds a free slot or a tracked bucket full at that instant. A bucket that has gone sixteen seconds without a charge is always full, but another untracked key charging first may take the slot it frees, so while others compete for slots there is no fixed bound on how long the newcomer stays in the tail. What an honest peer cannot do is answer more than one 4096-entry sync per sixteen seconds; a second sync inside that window is verified up to the tokens available and the remainder arrives on the next pass (`contactsFrameForNetwork` samples randomly, so successive passes converge), logged as `contact_verification_budget_exhausted` / `sync_peer_contact_verification_budget_exhausted` rather than dropped silently.

**Punishment, still, is the refusal.** There is no ledger to score against and no ban surface on an outbound dial (`addBanScore` keys on an ACCEPTED connection: its IP, or for loopback the connection or the proven identity), so an exhausted budget is simply an unverified remainder; the count-cap violation on the session path keeps feeding the §5a ledger.

**Residual risk: what the reconnect still buys.** The verification budget no longer resets on a reconnect. The §5a RAW budgets (bytes, frames, push bytes) and the violation ledger still do — they live on `peerSessionAdmission`, which is per session — and that is a deliberate difference in kind, not an oversight. Their reset is bounded by a cadence this node owns: it is the DIALER, the redial is gated by peer score and backoff, an admission teardown wraps `protocol.ErrRateLimited` (attributed to the PEER by `sessionCloseCauseFromError`, accounted for by the `disconnect_storm` quarantine), and every reconnect costs the attacker a full handshake. The verification budget had no such gate — its reset was bought with a wire field — which is why it is the one that moved. Making the byte budget per-IP as well was rejected on the sizing argument above: it is derived from a file-transfer stream, and several honest nodes behind one NAT address would then share it.

The fresh recovery dial also still reads through `readSyncReply` with NO raw byte or frame budget at all — only the count cap, the verification bucket, the `syncReplySkipBudget` frame count and the `syncReplyDrainCap` / `syncRecoveryTimeout` wall clock. That is a pre-existing gap of §5a's shape rather than of this budget's, and it is named here rather than claimed away.

### 6. RPC HTTP Body Size Limit

**File**: `internal/core/rpc/server.go`

The Fiber HTTP server has an explicit body size limit configured. Without this, Fiber uses a default of 4 MiB. The explicit limit is set to 1 MiB, sufficient for all RPC commands.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `rpcMaxBodyBytes` | 1 MiB | Largest RPC payload is send_dm (~87 KiB base64) |

### 7. RPC Auth Brute-Force Protection

**File**: `internal/core/rpc/server.go`

The HTTP Basic Authentication middleware tracks failed auth attempts per IP in a sliding window. After exceeding the threshold, the IP is temporarily locked out.

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `authMaxAttempts` | 10 failures/window | Generous for typos, blocks brute force |
| `authWindowDuration` | 5 minutes | Sliding window for counting failures |
| `authLockoutDuration` | 15 minutes | Cool-off period after lockout |

### 8. IP Ban Scoring

**File**: `internal/core/node/service.go`

Cumulative ban scoring with automatic blacklisting of an **external** source. Different violations carry different point values. Once an IP reaches 1000 points, it is blacklisted for 24 hours. A loopback source is never scored by its IP: its violations close the connection or score the identity a v2 session proved (§1a).

| Violation | Points | Effect |
|-----------|--------|--------|
| Invalid auth signature | 100 | 10 violations → blacklist |
| Incompatible protocol version | 250 | 4 violations → blacklist |
| Command rate limit exceeded | 200 | 5 violations → blacklist |
| Blacklist duration | 24 hours | Per-IP cooldown |

### 9. Relay-Specific Limits

**File**: `internal/core/node/admission.go`, `internal/core/node/ratelimit.go`, `internal/core/node/token_bucket.go`

| Limit | Value | Purpose |
|-------|-------|---------|
| `maxRelayBodyBytes` | 64 KiB | Caps sealed DM body size |
| `maxRelayStates` | 10,000 | Global cap on in-flight relay states |
| `maxRelayStatesPerPeer` | 500 | Per-peer cap on relay states |
| `relayBurstPerPeer` | 50 | Token bucket burst for relay fan-out |
| `relayRefillRate` | 20/s | Token bucket refill rate |

## Security Architecture Diagram

```mermaid
graph TB
    TCP["TCP Accept"] --> Class{"source class"}
    Class -->|external| ConnRate["Per-IP Rate Limit<br/>(10/10s window)"]
    Class -->|loopback| LoopClass["Loopback Class<br/>(≤ 64 held, ≤ 100 new / 10 s sliding)"]
    LoopClass -->|Reject| Drop1
    LoopClass --> Budget
    ConnRate -->|Reject| Drop1["Close Connection"]
    ConnRate --> IPCap["Per-IP Conn Cap<br/>(max 8)"]
    IPCap -->|Reject| Drop2["Close Connection"]
    IPCap --> Budget["Shared Connection Budget"]
    Budget -->|Full| Drop2
    Budget --> Blacklist["IP Blacklist Check<br/>(external only, ban score ≥ 1000)"]
    Blacklist -->|Banned| Drop3["Close Connection"]
    Blacklist --> GlobalCap["Global Conn Limit<br/>(MaxIncomingPeers)"]
    GlobalCap -->|Full| Drop4["Close Connection"]
    GlobalCap --> ReadLoop["Frame Read Loop"]
    ReadLoop --> Deadline["Read Deadline<br/>(120s timeout)"]
    Deadline -->|Timeout| Drop5["Close Connection"]
    Deadline --> SizeLimit["Frame Size Check<br/>(128 KiB max)"]
    SizeLimit -->|Oversized| Claim{"first bytes claim<br/>type = datagram?"}
    Claim -->|No| Drop6["error: frame-too-large"]
    Claim -->|Yes| DgDrop["charge datagram §5 budget,<br/>count frame_too_large,<br/>skip line remainder,<br/>connection lives"]
    SizeLimit --> CmdRate["Command Rate Limit<br/>(100 burst, 30/s)"]
    CmdRate -->|Exceeded| Drop7["error: rate-limited<br/>+ ban points"]
    CmdRate --> JSONDepth["JSON Depth Check<br/>(max 10 levels)"]
    JSONDepth -->|Deep| Drop8["error: invalid-json"]
    JSONDepth --> Parse["Parse & Dispatch"]

    style Drop1 fill:#ff6666
    style Drop2 fill:#ff6666
    style Drop3 fill:#ff6666
    style Drop4 fill:#ff6666
    style Drop5 fill:#ff6666
    style Drop6 fill:#ff6666
    style Drop7 fill:#ff6666
    style Drop8 fill:#ff6666
    style DgDrop fill:#ffcc66
    style Parse fill:#66ff66
```

**Diagram: Transport Layer Security Pipeline, with the loopback inbound class beside the per-IP bounds** (red ends the connection, amber drops one frame and keeps it)

## Protocol-Level Security

The transport-layer protections above stop resource exhaustion and abuse at the wire level. The following protections operate at the protocol (application) level, preventing identity spoofing and data leakage through the P2P command set.

### 10. Inbox Route Authentication & Identity Binding

**File**: `internal/core/node/service.go`

The inbox push route is registered exclusively at authentication time (`registerHelloRoute` inside `auth_session` handling) and is bound to the authenticated Ed25519 identity from the hello frame, verified by the `auth_session` signature. There is no subscription command on the wire, so a peer structurally cannot request a route for another identity's inbox: the only inbox a connection can ever receive is the one whose private key signed the session challenge.

### 11. fetch_inbox Identity Binding

**File**: `internal/core/node/service.go`

The `fetch_inbox` command retrieves stored messages for a recipient. For authenticated remote peers, the requested recipient must match the peer's own identity. This prevents an authenticated peer from enumerating or downloading another identity's inbox contents.

Unauthenticated connections (e.g., local RPC via HandleLocalFrame) are not restricted by this check, since local access is trusted.

### 12. RPC Frame Type Whitelisting

**File**: `internal/core/rpc/server.go`

The `/rpc/v1/frame` HTTP endpoint accepts arbitrary frame types from local tools. Previously, unknown frame types were forwarded to `HandleLocalFrame`, which processes them as if they came from a trusted local source. This allowed HTTP clients (potentially remote if the RPC port was exposed) to inject network-level frames (`relay_message`, `push_message`) bypassing P2P authentication entirely.

Now, only frame types registered in `CommandTable` are accepted. Unknown types receive HTTP 400.

| Before | After |
|--------|-------|
| Unknown types → `HandleLocalFrame` (trusted path) | Unknown types → HTTP 400 "unknown frame type" |

### 13. Penalty Attribution: an Identity Only When a v2 Session Proved It

**Files**: `internal/core/node/penalty_subject.go`, `internal/core/node/routing_route_quarantine.go`, `internal/core/node/announce_ratelimit.go`, `internal/core/node/routing_announce.go`, `internal/core/node/nondm_key_sync.go`, `internal/core/connauth/state.go`

A legacy (v1) session proves nothing about its identity that this node may attribute. On a session this node dialled, the identity is whatever the `welcome` says: the challenge travels the other way. On a connection this node accepted, `auth_session` signs a challenge that names neither the verifier nor the connection, so it can be relayed ([handshake.md](handshake.md)). Punitive and budget state keyed by that identity let any legacy peer that named an unpinned identity raise state against the identity's real owner: quarantine its routing input, spend its announce budget, debounce its resync requests and suppress it as a key-sync hop.

Each such record is charged to a **penalty subject**, never to the identity a session names:

| Connection | Penalty subject |
|---|---|
| secure session v2, either direction | the proven identity |
| legacy, dialled by this node | the `host:port` this node dialled |
| legacy, accepted from an external address | the TCP source IP (the port is dropped: it changes on every reconnect) |
| legacy, accepted from loopback (onion) | the connection itself |

The auth state of an accepted connection records what proved it (`connauth.Proof`): `ProofRelayableChallenge` for `auth_session`, `ProofSessionV2` for `session_proof`. Only the latter makes the identity a subject.

| Record | Raised by | Effect while raised |
|---|---|---|
| route quarantine (`peerQuarantine`) | `disconnect_storm`, `setup_failure_cycle`, `chatty_routes` | routing-plane frames arriving on a connection of that subject are dropped |
| disconnect history (`peerDisconnectHistory`) | peer-initiated close of the identity's last relay session | arms `disconnect_storm` |
| delta-announce history (`peerAnnounceHistory`) | `routes_update`, `route_announce_v3` `kind="delta"` | arms `chatty_routes` |
| announce-plane token bucket (`announceLimiter`) | every announce-plane frame | frames over budget are dropped |
| `request_resync` accept debounce (`lastResyncAccepted`) | an accepted `request_resync` | another one inside 30 s is dropped |
| non-DM key-sync hop suppression (`nonDMKeySync`) | mostly unknown authors from one hop | that hop buys no key sync for 10 min |

**What a legacy subject's quarantine does NOT do.** It does not block transit through the identity the session named, and it does not tombstone that identity's transit claims when armed: the routing table keys transit claims by next-hop identity, so both would hit the identity's real owner. Transit blocking and arm-time tombstoning read only a quarantine charged to a proven identity. The quarantined legacy connection still cannot add transit: its announcements are dropped for the whole cooldown, and the routes of a session that closed are withdrawn by the close path.

**Legacy rights are unchanged.** A legacy session still announces routes under the identity it names, receives deliveries and is a routing next hop; only attribution moved.

**Behaviour changes.**

- A v2-proven identity keeps every protection it had: its quarantine and budget follow it to any connection it opens.
- A legacy peer reconnecting from the same IP, or redialled at the same address, meets the same records — a flap does not reset them. Legacy peers behind one NAT share one subject.
- An onion (loopback) legacy peer is charged per connection: one onion peer can no longer mute all of them, but its disconnect history does not accumulate across reconnects.

**Once an identity has proved itself over v2** to this node — it is pinned, or it has a live v2 connection — a legacy connection that names it gets nothing in its name ([session_v2.md](session_v2.md)):

- a new legacy connection naming it is refused (at `hello`, at `welcome`, again at `auth_session`, and again right after an outbound legacy session is registered, so no proof can slip between the check and the registration);
- a legacy connection that predates the proof is **closed at the proof**, before the v2 connection is registered — it is not left as a path to the identity, also after the last v2 session of the identity closes, because the pin stays;
- routing-plane frames still in flight from such a connection (announcements including an empty baseline and withdrawals, `routes_update`, `route_announce_v3` and its epoch, `route_poison` v1/v2, `request_resync`, `route_sync_digest_v1` / `route_sync_summary_v1`, `route_query_response_v1`, `route_probe_ack_v1`) are dropped after they are charged to the connection's own subject — and a frame admitted just before the proof finishes its write before the proof purges, so it cannot land after the purge; if the proof's attempt is cancelled first, the purge is still run, by the last such writer, and the cancelled attempt is not established — and hop-ack timeouts of attempts that went over it, and acks that arrived over it, are not charged to the identity's routes: an attempt is attributed to the connection it was handed to at the send, never to the connection holding the address when the timer fires;
- what such connections wrote BEFORE the proof — claims and tombstones via the identity, black-hole cooldowns, its flap history, its v3 epoch — is forgotten locally at the proof (no wire withdrawal, no tombstone), unless a live v2 connection of the identity already vouches for the routes; the identity's connect-time full sync repopulates them. Recovery is expected within about one exchange, not guaranteed;
- a send to the identity tries its v2 connections before any other.

**Datagram budgets** are keyed the same way (`AdmissionKey`, [datagram.md](datagram.md) §5): an identity only for a v2 session, the dialled address, the source host or the loopback connection for a legacy one. The level of proof is derived from the typed key, and the proven key can only be built from the v2 handshake's own result. No registered dtype requires a proven neighbour, so none becomes unavailable to old nodes.

**For reaction batches, `dm_control` support** is a property of a connection, not of an identity: a connection that declared no `dm_control` holds back only the batch that would have left over it, for as long as it lives; reactions to the identity are not forbidden for an hour, and a send over another capable candidate is not suppressed. The UI distinguishes "confirmed absent" (the peer's signed answer, or every live connection a send would use declared none — for a v2 identity only its v2 connections count) from "no current information".

**Not in scope** — identity-agnostic or not about a named identity: hold-downs keyed by a destination (SeqNo flap, bad hops) are armed by any announcer of that destination under its own identity. The general legacy mode for other old nodes is kept; none of this declares A1 closed for the network.

### 14. Outbound Dials Speak Only to a Responder That Authenticated Them

The responder's gate — no peer command before `auth_session` verifies — has an initiator-side mirror. Every outbound dial reads the responder's `welcome` and ends right there, with nothing but its `hello` written, when the `welcome`:

- is below `MinimumProtocolVersion` — the dial is refused (`errIncompatibleProtocol`), with the same reaction as on a peer session (`reactToIncompatibleDial`): a version proven inside a v2 session takes the incompatible-version penalty (`penalizeOldProtocolPeer`); a claimed one — a v1 welcome before `auth_ok`, the answer to the probe — is recorded for diagnostics and only paces the address;
- carries no `challenge` — refused with `auth-required` (`protocol.ErrAuthRequired`). Every responder at or above the floor challenges a node `hello`, so a responder that does not would serve nothing past the handshake anyway;
- is an `error` frame, or not a `welcome` at all.

This covers the one-shot service dials that never become sessions as well as the sessions themselves: the `syncPeer` recovery dial sends no `get_peers` / `fetch_contacts` and imports no peers or contacts from such a responder, and the `push_notice` fallback in `sendNoticeToPeer` writes no `push_notice` to it. The shared gate lives in `internal/core/node/service_dial_welcome.go`. The floor applies to the v2 intro too (the v2 handshake proves the listener's identity, not that its version is served); the `challenge` rule is v1-only, since v2 proves the dialler by `session_proof` instead.

On the one-shot dials the gate runs once, on the `welcome` of either session kind and in a fixed order: a `connection_notice` is recorded; a frame that is not a `welcome` is refused; v1 only, an identity pinned to v2 is refused — without charging the address, which only starts the hold of the fall back to v1 at it ([session_v2.md](session_v2.md), "A refusal on dial is not a failure of the address"); the floor; our own identity (self-identity cooldown). On v1 the `challenge` is checked next, as the first step of authentication (`authSessionFor`, the one check the peer sessions share), before anything is signed or written. Nothing is recorded as an outbound success (`recordOutboundAuthSuccess`) until the gate and, on v1, `auth_ok` have passed. The wait for `auth_ok` is the same on both dials (`authenticateServiceDial`): frames the responder flushes ahead of it at authentication time (pending ring, route sync, announce baseline) are skipped within the recovery-reply budget, not taken for a refusal; an `error` from the responder is a refusal.

Each outcome of the dial itself is logged once, as `<dial>_<outcome>` (`sync_peer_…`, `send_notice_…`). Refusals by the gate or by the responder are Warn on both dials. Socket failures (dial, hello write, welcome read and parse, auth write and read) are Warn on the recovery dial, which is scheduled for one missing key, and Debug on the notice dial, a best-effort fan-out with no retry behind it. The state changes a refusal causes are logged by their own owners in addition: the incompatible-version penalty (`peer_incompatible_version_penalty_accumulated` / `peer_banned_incompatible_protocol`, Info; Debug inside a running ban) and the self-identity cooldown (`self_identity_cooldown_applied`, Warn).

The notice dial is not opened at all to an address the connection manager's candidate filter drops for a ban (`send_notice_skipped_banned`, Debug). The check is `PeerProvider.IsDialBanned`, which runs the filter's own ban checks through the same predicates: an IP-wide ban of the host (a running `bannedIPSet` entry — where the incompatible-version ban of any port is written — or a running ban of any other known port on that host, widened to the IP), a remote ban of the address (the peer told us it refuses our connections), the local setup-failure cooldown of the address, and a running ban of the address itself. The self-identity cooldown is the one ban that never widens — it names one alias of this node, not the host — so another port of that host is still dialled. The version lockout is not among these checks: it is evidence that this build is too old for the peer, not a ban of the peer, and it stays a gate of session dialling only. Whatever earned the ban would end the dial at the welcome again. A connection the peer already holds to us (authenticated inbound) is still used.

**A dial that failed before authentication is not charged.** A TLS attempt over an opened TCP connection that ended before the identity proof verified — a TLS answer that then failed, an alert, or, where v1 is ruled out, silence, a reset or stray bytes — and a probe whose answer admitted nothing — none in time, none at all, cut off, broken or forged — end before anything authenticated who answered. They give no failure, no score, no failure cooldown and no ban of the address, its IP or an identity, create no pin or proven identity, and lead to v1 by no path; they only pace the next dial to that address with its v2 retry backoff, one step per dial. A TCP connection that cannot be opened stays an ordinary failure of reachability of that address — no ban of its IP, no penalty of an identity — and a dial this node ended itself counts nothing ([session_v2.md](session_v2.md), "A failure before authentication is not a failure of the address either").

**Only a proven version is penalised.** A version a frame nothing proves announces — the answer to the identity-less probe, a v1 welcome before `auth_ok`, an inbound v1 hello — can be written by a man in the middle in front of an honest node, with a version below the floor or a minimum far above this build's. Such a claim is recorded for diagnostics (`noteClaimedIncompatibleVersion`: last error, observed versions, client version) and, on dial, paces the next attempt to the address — a correct answer below this node's minimum with the endpoint's own old-version delay (30 s doubling to 6 h, [session_v2.md](session_v2.md)), anything else with the v2 retry backoff; it gives no score, no failure, no ban of the address or its IP, no version lockout of the identity known there and no `update_available` reporter. The inbound refusal keeps its per-connection notice and the transport-level `addBanScore`, which key the actual TCP source — its IP for an external source, the connection itself for loopback (§1a). Everything below applies to a version proven inside a v2 session.

**The incompatible-version ban is a fixed window.** After `peerBanThresholdIncompatible / peerBanIncrementIncompatible` (4) observations `penalizeOldProtocolPeer` bans the address and its IP for `peerBanIncompatible` (24 h). While that ban runs, a further observation of the same peer updates only the diagnostics (last error, observed versions, client version, `LastIncompatibleVersionAt`): the attempt counter, score, failure streak, `BannedUntil` and the IP-wide `bannedIPSet` entry stay as they were. Callers can meet the banned peer again — the inbound hello handler until the IP blacklist catches it, the recovery dial (the `push_notice` fallback skips a banned address or host, see above, but the rule does not rely on any caller's gate) — and none of them brings new evidence; counting each one would slide the ban forward for as long as the old peer stays reachable. The rule therefore lives in the penalty itself, so it holds for every path, the inbound one included. Once the window is over, the next observation counts again and re-arms a full ban. "Inside the ban" is judged by the window recorded when the ban was armed (`peerHealth.IncompatibleBanUntil`), not by `BannedUntil`: the self-identity cooldown writes `BannedUntil` too, and a cooldown that lands after the incompatible-version ban ran out must not silence the next incompatible observation. The recorded window is not persisted; on load it is derived from the persisted evidence — a running `BannedUntil` whose last error is the incompatible version and whose attempt count reached the threshold. The derivation is inexact both ways, each by at most one window: a record whose last error a self-identity cooldown overwrote during the ban restores without a running incompatible-version ban, so after a restart its next incompatible observation re-arms the ban once; and a record whose `BannedUntil` a self-identity cooldown extended from T1 to T2 > T1, followed by an incompatible observation that put the last error back, restores the window as T2 — the IP-wide entry still expires at T1, and observations until T2 are not counted.

The IP-wide half of the ban is a widening heuristic, and a compatible neighbour on the same IP disproves it: a successful session with it (`onCMSessionEstablished`, `markPeerConnected`) deletes the `bannedIPSet` entry. The old peer's own address ban is untouched, and because observations inside its window do not accumulate, the IP-wide entry is not re-armed until that window is over — the next observation after it re-arms both.

### Protocol-Level Security Diagram

```mermaid
graph TB
    CMD["Inbound Command"] --> AuthCheck{"Requires Auth?"}
    AuthCheck -->|No| Process["Process Command"]
    AuthCheck -->|Yes| IsAuth{"isConnAuthenticated?"}
    IsAuth -->|No| Reject1["error: auth-required"]
    IsAuth -->|Yes| IDCheck{"Identity Binding?"}
    IDCheck -->|No| Process
    IDCheck -->|Yes| IDMatch{"recipient == peerIdentity?"}
    IDMatch -->|Yes| Process
    IDMatch -->|No| Reject2["error: auth-required<br/>+ ban points"]

    RPC["HTTP /rpc/v1/frame"] --> TypeCheck{"Type in CommandTable?"}
    TypeCheck -->|Yes| Dispatch["Dispatch to handler"]
    TypeCheck -->|No| Reject3["HTTP 400: unknown type"]

    style Reject1 fill:#ff6666
    style Reject2 fill:#ff6666
    style Reject3 fill:#ff6666
    style Process fill:#66ff66
    style Dispatch fill:#66ff66
```

**Diagram: Protocol-Level Security Checks**

## Address aging

Address aging is an availability and resource-bound policy, not evidence of peer guilt. A network intermediary can age an honest address by repeatedly disrupting outbound sessions; minimum attempts, elapsed time, paced rechecks, rotation of previously working endpoints and pressure-only eviction limit cost but do not prove the address malicious. The initial 3/6-hour and 10/7-day thresholds and 500 automatic-address budget are operational parameters, not proven security boundaries. Manual/bootstrap and active addresses remain protected. Address eviction retains pins, endpoint bindings and downgrade prohibitions; it must not make a formerly protected identity eligible for v1. See [peers.md](peers.md#address-aging-and-admission).


---

# Сетевая безопасность — Hardening транспортного уровня

## Обзор

Этот документ описывает многоуровневые меры безопасности, защищающие TCP-слушатель и HTTP RPC-сервер ноды CORSA от атак типа отказа в обслуживании (DoS), исчерпания ресурсов и злоупотреблений. Эти защиты работают на транспортном уровне, ниже логики прикладного протокола.

Все лимиты настроены под легитимное поведение P2P-нод: постоянные соединения с периодическими heartbeat-сигналами и пакетными командами. Пороговые значения достаточно щедрые, чтобы избежать ложных срабатываний, но при этом останавливают автоматизированные атаки.

## Уровни защиты

### 1. Ограничение скорости соединений по IP

**Файл**: `internal/core/node/conn_limiter.go`, `internal/core/node/accept_inbound.go`

Этот раздел и предел на IP относятся к **внешнему** источнику. Источник на loopback — onion-вход — допускается своим классом: см. §1a. Каждое входящее TCP-соединение с внешнего источника проверяется по счётчику фиксированного окна для данного IP до выделения каких-либо ресурсов (горутин, буферов, карт). Если IP превышает настроенный лимит, соединение отвергается на уровне accept: оно получает TLS-alert отказа из ограниченного пула отправителей (а если все отправители заняты — немедленное закрытие), и цикл accept его никогда не ждёт — см. `docs/protocol/session_v2.md`, «Отказы слушателя». Так же отвергают предел на IP ниже, общий бюджет соединений и чёрный список.

Окно открывается первой попыткой IP и длится `defaultConnRateWindow`. Попытки внутри окна считаются, и каждая попытка сверх `defaultConnRateLimit` отклоняется. Первая попытка после того, как окно отработало полную длину (прошло ≥ окна), открывает новое окно со счётчиком 1. Это фиксированное окно, а не скользящее: отправитель может уложить до двух лимитов вокруг границы окна. Время читается только через часы, переданные лимитеру при создании (в production — системные), поэтому истечение окна тестируется в точные моменты времени.

**Запись каждого IP ограничена во времени.** Лимитер хранит по одной записи на IP источника, и атакующий, перебирающий адреса источника, иначе раздувал бы эту карту до конца жизни процесса. `connRateLimiter.sweepIdle` удаляет каждое окно, открытое больше `defaultConnRateWindow` назад; `bootstrapLoop` вызывает его на каждом 2-секундном тике через `Service.sweepIdleRateLimiters`, поэтому запись IP удаляется на первом тике после истечения её окна. Горизонт — само окно, читаемое из того же поля, что и правило сброса, поэтому задать его короче окна нельзя, и удаление записи ничего не дарит: правило сброса открывает новое окно при прошедшем ≥ окна, очистка удаляет только при прошедшем > окна, так что следующая попытка IP в обоих случаях получает счётчик 1, а IP, ещё находящийся внутри окна, сохраняет свой счётчик. Очистка выполняется без доменных мьютексов и берёт только собственный листовой мьютекс лимитера.

| Параметр | Значение | Обоснование |
|----------|----------|-------------|
| `defaultConnRateLimit` | 10 соединений/окно | Легитимные пиры поддерживают 1–2 постоянных соединения |
| `defaultConnRateWindow` | 10 секунд | Обнаруживает пакетные flood-атаки при допуске штормов переподключения |
| `maxConnPerIP` | 8 одновременных | Жёсткий лимит предотвращает медленное исчерпание ресурсов |

### 1a. Класс loopback-входа

**Файлы**: `internal/core/node/loopback_inbound.go`, `internal/core/node/identity_penalty.go`, `internal/core/node/accept_inbound.go`; тип класса — `domain.InboundSourceClass`.

Каждое входящее onion-соединение приходит от локального демона Tor, поэтому слушатель видит его с loopback (`127.0.0.0/8`, `::1` или отображённого из IPv4 `::ffff:127.0.0.1`). По правилам на IP из §1 и бану по IP из §8 этот один адрес представлял сразу всех onion-пиров: восемь соединений и десять новых за десять секунд на весь onion-вход, а один плохой onion-пир мог добиться бана `127.0.0.1` на сутки и отрезать всех остальных. Поэтому источник на loopback допускается своим классом — и для v2, и для legacy-соединений:

- **ни частоты на IP, ни предела на IP, ни счёта бана по IP, ни чёрного списка IP** для источника на loopback. Запись бана для loopback-IP, оставленная прежней сборкой, не учитывается;
- **бюджеты всего класса**, а не одного соединения, поэтому переподключение ничего нового не открывает;
- **поверх действуют собственные пределы узла**: общий бюджет соединений и входящий лимит, предел узла в 64 рукопожатия v2, пул alert.

| Предел | Значение | Обоснование |
|--------|----------|-------------|
| Одновременно удерживаемые соединения (`loopbackActiveBound`) | 64; на узле с заданной входящей ёмкостью (`MaxIncomingPeers` или общий бюджет за вычетом резерва исходящих — что меньше) — её четверть, не меньше 8 и не больше 64 | В восемь раз больше, чем было у всего onion-входа; четверть — та же доля, что класс уже держит от рукопожатий узла (16 из 64), чтобы loopback не отнял всю входящую ёмкость у clearnet-входа. Нижняя граница 8 — то, что onion-вход имел под пределом на IP, поэтому при ёмкости меньше 32 ему не становится хуже; ниже 8 отказывает уже собственный входящий предел узла |
| Новые соединения (`loopbackMaxNewPerWindow` за `loopbackNewWindow`) | 100 за 10 с, в **скользящем** окне | В десять раз больше частоты на IP, которую делил onion-вход; примерно одно переподключение каждого удерживаемого соединения за полтора окна. Скользящее, в отличие от фиксированного окна §1, поэтому ни в какие 10 с не допускается больше 100 — фиксированное окно пропускает вдвое больше на своей границе |
| Рукопожатия v2 в работе после целой записи ClientHello | 16 из 64 узла | `inbound_handshakes.go`, `docs/protocol/session_v2.md`, «Отказы слушателя» |
| Identity со счётом (`productionIdentityPenaltyPolicy`) | 4 096; при заполнении уступает незабаненная identity, которой начисляли давнее всех, — бан ради места не снимается никогда; если забанены все записи, сессия, чьё начисление некуда записать, закрывается | Каждой нужно полное рукопожатие v2 и нарушение в пределах частоты класса: заполнение хранилища занимает не меньше примерно семи минут при нескольких сотнях килобайт памяти |

**Статус чисел: выбраны, но не измерены. Их нужно проверить замерами (замер Tor и onion-стенд) перед выпуском.**

Соединение сверх бюджета получает TLS-alert отказа, как любой отказ слушателя: `loopback-max-conn` для одновременно удерживаемых, `loopback-conn-rate-limit` для частоты. Слот берётся в цикле `accept`, до появления каких-либо ресурсов соединения, и возвращается при завершении обработчика — при закрытии, при отказе дальше по пути (общий бюджет, пределы рукопожатий) и при остановке узла.

**Нарушения.** Loopback не означает доверия: аутентификация, pin и запрет понижения действуют для класса так же, как для внешнего источника. Меняется только то, кому начисляется нарушение (`addBanScore` → `chargeLoopbackViolation`):

- **до v2-доказательства** — legacy-соединение, какую бы identity ни заявлял его hello, — соединение осуждается: цикл чтения завершает его после того, как ответ на кадр-нарушитель ушёл. Больше ничего не начисляется; identity, заявленная legacy-hello, ничего не доказывает и счёта не получает;
- **на v2-сессии** счёт получает identity, доказанная сессией, с теми же приращениями, порогом (1000) и длительностью бана (24 ч), что и IP. Любая сессия забаненной identity, совершившая нарушение, — та, что перешла порог, или другая, открытая ещё до бана, — получает уведомление `peer-banned` с причиной `peer-ban` (не `blacklisted`: никакой IP не банится) и осуждается; каждая следующая v2-сессия этой identity через loopback закрывается сразу после доказательства. Бан identity действует только на loopback-входе — внешний источник по-прежнему считается и банится по IP. Истёкшие баны и простаивающие счета уходят на тике `bootstrapLoop`.

На тестовом узле и узле нагрузочного стенда класс выключается вместе с ограничениями по IP: он тогда считает, но ничего не отвергает, а забаненная identity не отвергается.

**Ограничение: класс определяется по адресу источника.** У узла один слушатель, поэтому локальный процесс на той же машине приходит с loopback ровно так же, как демон Tor, и попадает в тот же класс, деля его бюджеты. Выделенный onion-слушатель позволил бы определять класс по настройке слушателя; такой настройки у узла нет. И наоборот: демон Tor в другом контейнере или на другом хосте пересылает onion-соединения со своего, не loopback-адреса — тогда они один внешний источник по §1 и §8: восемь соединений, десять новых за десять секунд и бан IP, отрезающий весь onion-вход, — а класс не применяется.

**Остаточные риски, принятые.**

- **Один атакующий может занять весь класс.** Через Tor, со свежими legacy-identity или без них, один атакующий может удерживать все слоты и тратить всю частоту класса; честные onion-пиры тогда отвергаются, пока он не остановится. Clearnet-вход не страдает: класс ограничен внутри собственных пределов узла, а его рукопожатия — внутри своей доли. До v2-доказательства внутри класса один onion-пир неотличим от другого.
- **Бан identity не останавливает Sybil.** Свежая identity ничего не стоит, поэтому бан останавливает пира, который держится своей identity; того, кто её меняет, ограничивают только бюджеты класса.
- **Узел только с onion-входом.** На узле, чей вход идёт только через Tor, класс ограничивает весь его вход: без заданной входящей ёмкости — 64 соединения и 100 новых за 10 с, с заданной — её четверть (не меньше 8). Такому узлу нужна ёмкость вчетверо больше числа onion-соединений, которые он хочет держать.

Класс показывается в `fetchRouteSummary`, раздел `loopback_inbound` (`docs/rpc/routing.md`): его пределы, удерживаемые сейчас соединения и рукопожатия в работе, сколько допущено, отказы и закрытия по причинам.

### 2. Дедлайн чтения входящих соединений (защита от Slowloris)

**Файл**: `internal/core/node/admission.go`, `internal/core/node/session_liveness.go`, `internal/core/node/service.go`

Каждое чтение фрейма на входящем соединении имеет дедлайн, и он из двух частей. ОЖИДАНИЕ следующего фрейма заканчивается на первом байте, который отдал сокет (для v2 — байты сокета, а не записи TLS, поэтому запись, присылаемая по байту, ожидание не продлевает); с этого байта ФРЕЙМ обязан закончиться за `inboundReadTimeout`. Пока соединение не стало сессией — первый байт, каждый фрейм рукопожатия — ожидание тоже `inboundReadTimeout`. Когда оно сессия (запущен её heartbeat), ожидание — `inboundSessionIdleTimeout`, согласованный с heartbeat пира. Пропущенный дедлайн закрывает соединение. Это предотвращает Slowloris-атаки, при которых атакующий открывает соединение и медленно отправляет данные или затягивает рукопожатие, удерживая горутину и слот соединения бесконечно, и не рвёт простаивающую сессию, по которой идут только heartbeat.

| Параметр | Значение | Обоснование |
|----------|----------|-------------|
| `inboundReadTimeout` | 120 секунд | Фрейм от первого байта до конца; каждое ожидание до того, как соединение стало сессией. Как во всех выпущенных сборках |
| `inboundSessionIdleTimeout` | 165 секунд (`heartbeatInterval` + `pongStallTimeout`) | Ожидание следующего фрейма установленной сессии. Самый медленный инициатор — выпущенная сборка (v28–v30) — пингует не реже чем раз в 2 мин 14 с; на доставку остаётся 31 с. Тот же порог применяет выметание зависших входящих (`evictStaleInboundConns`) |

Расписание heartbeat, с которым согласованы эти границы: инициатор сессии пингует каждые `diallerHeartbeatInterval` = 75 с плюс джиттер до 14 с, принимающая сторона — каждые `heartbeatInterval` = 2 мин плюс до 14 с, пинг без pong за `pongStallTimeout` = 45 с завершает сессию на любой стороне. Инициатор пингует чаще, потому что именно его пингов ждёт граница чтения принимающей стороны, а все выпущенные сборки (v28–v30) по-прежнему закрывают входящее соединение после 120 с без целого фрейма: пинги не реже чем раз в 89 с оставляют им 31 с на доставку. Переставший отвечать пир отключается инициатором за 75 с + 14 с + 45 с = 2 мин 14 с, принимающей стороной — за 165 с.

### 3. Ограничение скорости команд на соединение

**Файл**: `internal/core/node/conn_limiter.go`, `internal/core/node/token_bucket.go`, `internal/core/node/service.go`, `internal/core/node/peer_management.go`, `internal/core/node/peer_sessions.go`

Каждое входящее TCP-соединение имеет token-bucket лимитер для командных фреймов. Это отдельно от лимитера relay (который покрывает только `relay_message`). При исчерпании бакета соединение получает ошибку `rate-limited` и закрывается, IP получает баллы бана. У каждой исходящей сессии, которую набрал этот узел, тоже есть бакет того же лимитера с ключом `outbound:<connID>`; он списывается только за control-кадры announce-плоскости (`request_resync`, `route_poison_v1`, `route_poison_v2`), пришедшие по ней (`outboundControlFrameAllowed`); исчерпанный исходящий бакет отбрасывает кадр, сессия остаётся.

Бакет — общий для пакета `tokenBucketSet`, тот же, что у relay- и announce-лимитеров: новое соединение начинает с полного burst, токены дробные и пополняются со скоростью `cmdRefillRate` за каждую прошедшую секунду до потолка burst, каждая команда стоит один токен, а время читается только через часы, переданные при создании (в production — системные).

| Параметр | Значение | Обоснование |
|----------|----------|-------------|
| `cmdBurstPerConn` | 100 команд | Поглощает легитимные пакетные операции |
| `cmdRefillRate` | 30 команд/секунду | Значительно выше нормального поведения пира (~5/с) |
| `banIncrementRateLimit` | 200 баллов бана | Сигнализирует преднамеренное злоупотребление; 5 нарушений → чёрный список |
| `cmdLimiterIdleAge` | 5 минут | Горизонт простоя для очистки ниже; намного больше ≈3,3 с, за которые опустошённый бакет пополняется |

**Время жизни бакета.** Бакет входящего соединения ключуется его удалённым адресом и удаляется при выходе из цикла чтения (`removeConn`); бакет исходящей сессии (`outbound:<connID>`, списывается за `request_resync` / `route_poison_v1` / `route_poison_v2`, пришедшие по сессии, которую набрал этот узел) удаляется горутиной, диспетчеризующей кадры этой сессии, когда она больше не может ничего диспетчеризовать (`dropOutboundControlFrameBucket`), кто бы ни снял запись сессии из map: teardown менеджера соединений снимает запись, пока цикл обслуживания ещё может дочитывать буферизованные inbox-кадры, и control-кадр, диспетчеризованный в этот момент, иначе заново создал бы бакет, который никто не удалит. Эти удаления освобождают бакет закрытого соединения сразу; граница за ними — для бакета, который забудет какой-нибудь будущий путь, — `commandRateLimiter.sweepIdle`, вызываемый на каждом 2-секундном тике `bootstrapLoop` через `Service.sweepIdleRateLimiters`: он удаляет бакет, не пополнявшийся дольше `cmdLimiterIdleAge` (бакет, простоявший ровно столько, остаётся). Горизонт — часть политики бакета (`tokenBucketPolicy.idleAge`), а не то, что передаёт вызывающий, и общий `tokenBucketSet` никогда не чистит раньше полного пополнения (`cmdBurstPerConn / cmdRefillRate`, с округлением вверх), что бы ни объявляла политика, поэтому удалённый бакет и так был бы полным; relay- и announce-лимитеры получают ту же гарантию от того же набора; соединение, которое продолжает слать в опустошённом состоянии, обновляет отметку бакета на каждой отклонённой команде и никогда не удаляется. Очистка выполняется без доменных мьютексов и берёт только листовой мьютекс набора бакетов.

**Освобождённые классы и как принимается решение.** Ведро пропускают три
класса: `file_command` (плоскость данных файлов), BULK-кадры announce-плоскости
(`announce_routes` / `routes_update` / `route_announce_v3`) и `datagram`, пока
существует датаграммный слой со своим бюджетом на соседа. Control-кадры
announce-плоскости (`request_resync`, `route_poison_v1`, `route_poison_v2`)
сознательно НЕ освобождаются. Решение принимается по **верхнеуровневому** `type`
сырой строки (`classifyFrameLine`), а не по первому встреченному в ней
`"type"`: эти два ответа расходятся на вложенном или дублирующемся ключе, и
выбирает расхождение ОТПРАВИТЕЛЬ — строка `{"a":{"type":"file_command"},"type":"ping"}`
освобождалась по первому ответу и исполнялась по второму. Поэтому правило
**fail-closed**: строка, не назвавшая свой верхнеуровневый тип однозначно,
платит лимитеру, а чем она была на самом деле, решает диспетчер ниже. Лимитер
работает **до аутентификации**, поэтому обход здесь эксплуатируется любым
принятым сокетом.

**Освобождение на этом направлении решается по одному лишь ТИПУ**, и уже, чем
звучит, оно только для `datagram`, которому дополнительно нужен слой, куда
списать. `file_command` гейтится по auth плюс `file_transfer_v1` в
`dispatchNetworkFrame` — на шаг НИЖЕ лимитера, — так что сокет, ничего не
доказавший, всё равно минует ведро, однозначно назвав тип, и отвергается лишь
после разбора. Исходящий ридер peer-сессии строже к той же плоскости (§5a): там
освобождение дополнительно требует согласованной capability и живого файлового
роутера.

**Исчерпание замещающего бюджета — МОЛЧАЛИВЫЙ ДРОП, а не разрыв.** Это норма, и
именно здесь два лимитера различаются по природе. Командное ведро — защита
control-plane: оно ограничивает CPU, который сокет может потратить на команды, и
его исчерпание трактуется как злоупотребление — `rate-limited`, баллы бана,
закрытие соединения. Датаграммный admission §5 — бюджет data-plane: он
ограничивает ДОЛЮ соседа, и его превышение означает лишь то, что этот кадр не
понесут. Поэтому исчерпанный датаграммный бюджет отбрасывает текущий кадр и
больше ничего: ни кадра `rate-limited`, ни разрыва TCP, ни ban score, — а сосед
узнаёт об этом только тем, что заплатил. Правило не зависит от `dtype`, класса и
payload кадра, и именно это не даёт bulk- и файловому трафику унаследовать лимит
control-plane в 30 команд/с, который для него никогда не предназначался.

**Заряд идёт до любого отказа, который зависит от кадра.** Тарифицируемость
соседа определяется состоянием соединения, поэтому бюджет списывается первым, а
отказы идут следом: ролевой гейт (сосед не заявил возможность плоскости),
размерный гейт, строгий парсер. Отказ, поставленный выше
заряда, — это отказ, который отправитель получает даром, и тогда самый дешёвый
вердикт узла делает самый выгодный флуд. У оставшихся освобождений старых
плоскостей — `file_command` и bulk-announce — отказ по-прежнему происходит раньше,
чем их замещающие бюджеты хоть что-то спишут; эта дыра открыта и принадлежит им.

### 4. Ограничение глубины вложенности JSON

**Файл**: `internal/core/protocol/frame.go`

Перед `json.Unmarshal` каждый входящий фрейм сканируется на глубину вложенности. Сканер работает за O(n) без аллокаций, корректно обрабатывая строки и escape-последовательности. Фреймы, превышающие лимит глубины, отклоняются до начала парсинга JSON.

| Параметр | Значение | Обоснование |
|----------|----------|-------------|
| `maxJSONDepth` | 10 уровней | Структура Frame имеет макс. глубину 3; щедрый запас без риска |

### 5. Лимиты размера транспортных фреймов

**Файл**: `internal/core/node/admission.go`

Два отдельных лимита для разных контекстов фреймов:

| Лимит | Значение | Контекст |
|-------|----------|----------|
| `maxCommandLineBytes` | 128 KiB | Входящие TCP-команды (handleConn) |
| `maxResponseLineBytes` | 8 MiB | Фреймы ответов peer-сессий и handshake |
| `maxPeerCommandBodyBytes` | 128 KiB | Проверка тела после парсинга для команд peer-сессий |
| `protocol.MaxFrameLine` | 128 KiB | Writer-side бюджет для команд-плоскости |
| `protocol.MaxResponseLine` | 8 MiB | Writer-side бюджет для peer-session response writes |

**Writer-side enforcement (`MarshalFrameLineWithLimit`).** `internal/core/protocol/frame.go` экспортирует контекстуальные константы `MaxFrameLine = 128 KiB` и `MaxResponseLine = 8 MiB` и отклоняет любой фрейм, чья JSON-сериализация (включая завершающий newline) превышает заданный бюджет, ошибкой `ErrFrameTooLarge` (обёрнута через `fmt.Errorf`, чтобы вызыватели ловили её через `errors.Is`). Константы держатся в синхронизации с приёмными `maxCommandLineBytes` и `maxResponseLineBytes`: фрейм, который writer пропустил, обязан декодироваться под guard'ом получателя — байт-в-байт, включая newline. Применяются два контекстуальных пути writer'а:

- `writeFrameToInboundConn` (inbound TCP) вызывает `MarshalFrameLineWithLimit(frame, MaxFrameLine)` — приёмник диспетчеризует через 128 KiB читатель команд `handleConn`.
- `peerSessionRequest` (outbound peer-сессии) вызывает `MarshalFrameLineWithLimit(frame, MaxResponseLine)` — приёмник диспетчеризует через 8 MiB читатель ответов `readPeerSession`, который легально батчит multi-message ответы (contacts, messages, inbox).

Announce-плоскость использует `MaxFrameLine` независимо от того, кто открыл TCP-соединение, потому что приёмник всегда диспетчеризует announce-фреймы через inbound-style command-plane reader. Текущий набор announce-плоскости перечислен в `isAnnouncePlaneFrameType` (`internal/core/node/routing_announce.go`) и покрывает `announce_routes` (legacy v1 full sync), `routes_update` (v2 delta), `request_resync` (v2 control), `route_announce_v3` (Phase 4 компактный full / delta) и `route_poison_v1` (Phase 4 single-hop poison-reverse). Size-aware чанкеры `chunkAnnounceEntriesBySize` (legacy + v2) и `chunkRouteAnnounceV3EntriesBySize` (v3) упаковывают записи жадно в чанки под потолком 128 KiB; receive-side reader outbound peer-сессии (`readPeerSession`) дропает любой из этих frame-типов, прибывший больше `MaxFrameLine`, даже несмотря на то, что его собственный line-буфер принимает до `MaxResponseLine`. Фиксированно-размерные control-фреймы из набора (`request_resync`, `route_poison_v1`) сами по себе никогда не подходят к лимиту — они перечислены тут для того же enforcement'а, чтобы buggy / hostile peer не мог padding'ом раздуть их за 128 KiB и обойти guard.

Вызыватели трактуют `ErrFrameTooLarge` как self-bug, а не как ошибку peer'а. Дисконнектить peer'а из-за нашего же oversize-фрейма было бы реконнект-петлёй: следующая сессия отправила бы тот же самый фрейм. Вместо этого фрейм сбрасывается с лог-строкой `outbound_frame_too_large_dropped` / `frame_inbound_too_large` / `announce_routes_entry_oversize_dropped`, сессия продолжает работу. Слой выше обязан уменьшить payload до маршала. Без этого guard'а баг в любом из этих слоёв привёл бы к закрытию соединения приёмником, переподключению отправителя и шторму reconnect'ов в сети.

Незащищённая точка входа `MarshalFrameLine` сохранена для общей инфраструктуры (`netcore.NetCore.Send` / `SendSync`), где направление фрейма неизвестно маршаллеру; в этих путях бюджет применяется выше по стеку вызывателем, который знает, на какой плоскости летит фрейм. Fast-path `RawLine` внутри `MarshalFrameLine` намеренно не проверяется на размер, но `MarshalFrameLineWithLimit` применяет бюджет и к `RawLine`, потому что эта точка входа всё равно производит байты, попадающие под тот же лимит на принимающей стороне.

### 5a. Приём RESPONSE-плоскости на соседа (peer-сессии)

**Файл**: `internal/core/node/peer_session_admission.go`

Читатель исходящей peer-сессии (`readPeerSession`) — самый широкий читатель узла: он принимает до `maxResponseLineBytes` (8 MiB) на строку, потому что двум типам ответов это законно нужно. Эта ширина тарифицируется на аутентифицированного соседа, и тарификация **наблюдаема протокольно**: пир, вышедший за неё, теряет кадры, а при продолжении — сессию.

**Где стоит бюджет относительно чтения.** Читатель останавливается на `protocol.MaxFrameLine` (128 KiB) — бюджете, на который имеет право любой тип кадра. Только на этой границе и *до того*, как остаток строки снят с сокета и скопирован, он спрашивает, заработала ли строка больше. Рост за 128 KiB требует всех трёх условий:

1. первые байты строки называют тип из `hasWideFrameLineBudget` (`contacts`, `push_message`) — `protocol.Frame` объявляет `type` первым, поэтому любой кадр, который маршалит узел Corsa, называет себя в первых десятках байт;
2. для ОТВЕТНОГО типа (`contacts`) на этой сессии есть незакрытый запрос;
3. сырой бюджет соседа не пуст.

Строка, не прошедшая любое из условий, отвергается, её остаток отбрасывается без аллокации, а прочитанные байты списываются с соседа. Полная строка списывает общий бюджет **до** того, как дело дойдёт до `protocol.ParseFrameLine`.

**Входящий командный ридер тоже читает поэтапно — и ради ЗАЯВКИ, а не ради расширения.** `readInboundCommandLine` выполняет то же поэтапное чтение с `maxCommandLineBytes` (который *и есть* `protocol.MaxFrameLine`), а его колбэк права всегда отвечает нулём: на этом ридере ни один тип не имеет права больше строгого бюджета. Поэтапность там нужна ради типа, названного в первых байтах строки, — единственного имени, которое переросшая строка когда-либо получит, потому что остаток её не читается и классифицировать её ниже по потоку будет некому. Именно эта заявка позволяет двум ридерам применять ОДНО правило к переросшей строке `datagram` (см. ниже), а не два.

| Бюджет | Значение | Обоснование |
|--------|----------|-------------|
| `peerSessionBytesPerSecond` / `peerSessionByteBurst` | 4 MiB/с, всплеск 16 MiB | Размер взят от самого широкого легального производителя — потока чанков файловой передачи (16 KiB сырых ≈ 29 KiB на проводе, stop-and-wait на передачу ≈ 1.5 MB/с при RTT 20 мс) — с запасом на параллельные передачи плюс доставку DM и announce-плоскость в той же сессии. Всплеск — четыре секунды ставки |
| `peerSessionFramesPerSecond` / `peerSessionFrameBurst` | 256/с, всплеск 1024 | На порядок выше `cmdRefillRate` (30/с) входящей command-плоскости, аналога которого у этого читателя не было. Всплеск проглатывает connect-time full sync (чанкуется по `maxRoutesPerAnnounceFrame` = 100 маршрутов на кадр), не отбирая ничего у идущего под ним трафика |
| `peerSessionPushBytesPerSecond` / `peerSessionPushByteBurst` | 512 KiB/с, всплеск 2 MiB | Отдельный подбюджет незапрошенного `push_message` — единственного из широких типов, приходящего без запроса. ≈ 3 DM максимального размера в секунду или ≈ 128 обычных, при том что push-петля отправителя ack-gated и шлёт по одному DM за раз. Всплеск и есть граница РЕЗИДЕНТНОЙ памяти: это максимум, который сосед может удерживать в 256-слотовом инбоксе сессии |
| `peerSessionViolationBudget` | 4 прощаемых | Нарушений, прощаемых в недавнем прошлом; следующее закрывает сессию. Одно нарушение обязано оставаться дропом кадра, потому что `hasWideFrameLineBudget` прямо называет риск: пир законно шлёт большой ответ забытого типа |
| `peerSessionViolationDecayPerSecond` | 0.1 | Полное прощение за 50 с хорошего поведения, чтобы счётчик означал «нарушения в недавнем прошлом», а не «с момента открытия сессии» |

Подбюджеты **делят** бюджет соседа и никогда его не расширяют: `push_message` списывается и с общего байтового ведра, и с push-ведра. Каждое ведро пропускает, пока в нём что-то есть, и может уйти в долг не более чем на одну строку, поэтому легальный oversize-кадр никогда не режется пополам из-за ведра, которому не хватило пары байт.

**Нарушения и разрыв.** Нарушение — это одно из: строка сверх строгого бюджета, не назвавшая правомочный тип; строка, тип которой предразборное сканирование не может разрешить однозначно; строка, пришедшая при исчерпанном сыром бюджете соседа. Каждое — молчаливый дроп кадра с warn-ом `peer_session_admission_frame_dropped`. Сверх `peerSessionViolationBudget` сессия закрывается ошибкой, оборачивающей `protocol.ErrRateLimited`: `markPeerDisconnected` пишет её в `LastDisconnectCode` как `rate-limited`, а `sessionCloseCauseFromError` относит разрыв на ПИРА, так что карантин `disconnect_storm` его учитывает. У исходящего направления нет ban-поверхности по `ConnID` (`addBanScore` ключуется по IP принятого соединения), поэтому этот журнал и есть модель наказания для этого направления.

**Из первого случая вынесена ровно одна заявка — `datagram`.** Переросшая строка, первые байты которой называют плоскость датаграмм, отвергается собственным правилом размера этой плоскости (`docs/protocol/datagram.md` §2, §4.1): байты уходят на её §5-бюджет по соседу — более узкий, чем этот, — отказ считается как `frame_too_large`, и при этом **нет** ни нарушения в этом журнале, ни `rate-limited`, ни разрыва. Релей не автор кадра, который он пересылает, а модель наказания здесь — за то, что транзит обязан проверять. Больше заявка не покупает ничего: строка отвергается в любом случае, поэтому `{"type":"datagram",` переводит соседа на более строгий бюджет и не более того, — и не покупает вообще ничего, если плоскость датаграмм не поднята или у соседа нет оплачиваемого ключа. Чтобы сохранить сессию, ридер отбрасывает остаток в пределах ещё одного `MaxFrameLine`; строка, не кончившаяся и там, — уже поток, а не кадр, и сессия закрывается как раньше.

**Плоскость данных файлов вынесена из этого бюджета целиком.** ДОПУСТИМЫЙ `file_command` не списывается ни с общего сырого ведра, ни с журнала нарушений — тот же ответ, который входящее направление даёт с самого появления плоскости (`exemptFrameTypeFromCommandLimit`), и расхождение двух направлений одной передачи было живым дефектом: 4 МиБ/с — это ~144 chunk-кадра в секунду (16 КиБ сырых ≈ 29 КиБ на проводе), а файловый менеджер намеренно не ограничивает число параллельных передач, поэтому штатная работа встречала пустое ведро, получала нарушение на каждый чанк и после пятого закрывала сессию как `rate-limited`.

«Допустимый» — это три условия, и заявленный тип не входит ни в одно (`sessionFileCommandIsAdmissible`): тип берётся из **авторитетной** классификации верхнего уровня — того же ответа, который `protocol.ParseFrameLine` даст ветке диспетчеризации одним гейтом позже, и никогда из предчтенной заявки; сессия должна была согласовать `file_transfer_v1` — это и есть гейт, решающий, будет ли кадр обработан вообще, так что освобождение нельзя купить под кадр, который узел всё равно выбросит непрочитанным; и на узле должен быть файловый роутер, которому кадр передадут (нет подсистемы — нет освобождения; то же условие несёт и вынос датаграмм относительно своего слоя). Ограничение РАЗМЕРА не тронуто: `file_command` не может купить широкий response-бюджет, поэтому строка сверх `MaxFrameLine` по-прежнему отвергается прямо в чтении, по-прежнему списывается и по-прежнему штрафуется. Убрана именно per-neighbour СКОРОСТЬ, и риск назван, а не спрятан: в отличие от плоскости датаграмм у файловой плоскости нет собственного §5-бюджета, куда можно перенести цену, поэтому сосед, согласовавший capability, может гнать строки по 128 КиБ на скорости линии — против собственного приёма файлового роутера (кэш nonce, TTL, подпись). Ровно этот риск принятое направление несло всегда.

**Незапрошенные ответы.** `contacts` отвергается ЛЮБОГО размера, если `fetch_contacts` не в полёте, — до разбора. Незакрытый запрос регистрирует `peerSessionRequest` на время запроса, потому что горутина читателя и горутина запросчика разные. Это отвержение не штрафуется: ответ на запрос, истёкший мгновение назад, — признак медленного пира, а его дорогая форма уже отвергается прямо в чтении.

### 5b. Бюджет работы на ответ `contacts` (криптостадия)

**Файлы**: `internal/core/node/contact_verify_budget.go`, `internal/core/node/peer_session_admission.go`, `internal/core/node/peer_management.go`, `internal/core/node/service.go`

§5a тарифицирует то, что сосед заставляет узел ПРОЧИТАТЬ. Он не тарифицирует то, что эти байты ПОКУПАЮТ, а ровно для одного типа ответа эти две величины расходятся на четыре порядка: каждый элемент массива `contacts` стоит одного `identity.VerifyBoxKeyBinding` — проверки подписи Ed25519, ~50 мкс, — и массив обходился голым циклом вообще без предела.

Находка — в арифметике. Один сериализованный контакт — ~265 байт на проводе (адрес в 40 символов, два base64-ключа по 44 символа, base64url-подпись в 86 символов и JSON вокруг них), поэтому `protocol.MaxResponseLine` (8 MiB) пропускает ~31 600 элементов — около 1.6 с одного ядра, и это ответ на `fetch_contacts`, который узел отправил сам. Байтовый всплеск §5a (16 MiB) допускает два таких подряд, а реконнект начинает новую сессию с полным бюджетом. Байтовым бюджетом эту дыру не закрыть: цена байта не одинакова для разных типов кадров, а поднять точность байтового бюджета под самый дорогой тип — значит уморить поток файловой передачи, от которого этот бюджет и выведен.

Поэтому у ответа появляется собственная вторая стадия — по модели, которую уже применяет слой датаграмм (`docs/protocol/datagram.md` §5): **предел числа записей, читаемый до обхода**, и **бюджет работы, списываемый по одному токену непосредственно перед каждой проверкой подписи**.

| Лимит | Значение | Обоснование |
|-------|----------|-------------|
| `maxContactsPerResponse` | 4096 записей | ~1 MiB на проводе, поэтому связывает именно КОЛИЧЕСТВО, а не байтовый бюджет — в этом весь смысл. ~0.2 с одного ядра — максимум, во что может обойтись один ответ. Это 64× от `maxAnnouncePeers` (64) — предела, который уже несёт соседний ответ `peers`: `contacts` законно куда более широкое множество, но не бесконечное |
| `contactVerifiesPerSecond` | 256/с | ~13 мс одного ядра в секунду на удалённую точку, ~26% ядра на двадцати. Ограничивает ПОТОК ответов, чего предел одного ответа не может: узел просит контакты раз на установку сессии плюс раз на проход восстановления неизвестного ключа отправителя |
| `contactVerifyBurst` | 4096 | Сознательно РАВЕН `maxContactsPerResponse`, а не кратен ставке. Удалённая точка, с которой узел давно не синхронизировался, встречает полное ведро и сразу выполняет один полный contact sync, поэтому меньший всплеск оставил бы честный ответ максимального размера проверенным наполовину — тихая потеря контактов вместо отказа. Полное пополнение — 16 секунд: спрос здесь редкий пакетный, а не потоковый |
| `maxTrackedContactVerifyRemotes` | 1024 ведра | Реестр — карта, ключуемая атрибуцией пира, а это самостоятельная DoS-поверхность, поэтому она ограничена: два порядка запаса над рабочим множеством (узел держит десятки сессий, проход восстановления трогает максимум 1 + `senderKeySyncFanout`) при ~100 КБ. Всё, что не поместилось, делит хвостовое ведро; в долгу не вытесняется никто |
| `contactVerifyIPv6PrefixBits` | /64 | Граница, до которой агрегируется IPv6-точка перед тем, как стать ключом. Отдельный IPv6-адрес — не выделение: обычное клиентское назначение это /64, внутри которого 2^64 бесплатных адресов, поэтому ключ по адресу означал бы один бюджет на каждую бесплатную точку |
| `contactVerifySaturationWarnInterval` | 30 с | Одна строка `contact_verify_registry_saturated` на интервал, несущая число хвостовых списаний, за которые она говорит. Совпадает с `fireAndForgetDropWarnInterval` — вторым по-событийным warn-ом в этом пакете |

**Порядок, и почему он важен.** Количество читается из `len()` **до того, как тронут первый элемент**, поэтому ответ сверх предела стоит НУЛЯ проверок; отказ поэлементно всё равно позволил бы одному ответу выкупить целый бюджет криптографии. Токен же списывается **после** структурной проверки полноты и **непосредственно перед** `VerifyBoxKeyBinding`: неполная запись до проверки подписи не доходит, значит и токена тратить не должна — иначе атакующий выкачал бы бюджет записями, отказ по которым бесплатен, и заморил бы записи за ними.

**Сверх предела: отвергается целиком и штрафуется.** Ответ именно отвергается, а не обрезается: `s.boxKeys` — карта, поэтому оставшиеся после обрезки записи выбирает рандомизированный порядок обхода Go, и импортировать случайное, зависящее от атакующего подмножество ответа, который уже нарушил контракт, хуже, чем не импортировать ничего. Отказ списывает одно нарушение в журнал §5a — ТОТ ЖЕ журнал, который питают отказы по широким строкам, поэтому пир не может размазать злоупотребление по двум гейтам, оставаясь под обоими, — а сверх `peerSessionViolationBudget` сессию закрывает сам `refuseOversizeContactsReply`, не делегируя разрыв возвращённой ошибке: вызыватели contact sync — не петля читателя (`syncSenderKeys` по замыслу логирует и идёт дальше). Исчерпание бюджета работы НЕ штрафуется: до него доходит только узел, попросивший несколько синхронизаций подряд, проверенный префикс сохраняется, остальное приходит следующим проходом.

**У отправителя предела по количеству нет — поэтому проводной ответ строится ограниченным.** Локальный ответ `contacts` сериализует каждый адрес из `s.boxKeys`, ограниченного только `maxKnownIdentities` (50 000) плюс закреплённым trust store; протокольного предела на число рекламируемых контактов не существует. Один лишь приёмный предел поэтому отвергал бы каждый ответ честного узла, законно держащего больше 4096 box-ключей. Поэтому `contactsFrameForNetwork` ограничивает ПРОВОДНОЙ ответ той же константой, которую принимает получатель, и только проводной: локальный построитель остаётся без предела, потому что он же отвечает локальному RPC, где `dm_crypto` ищет в списке box-ключ получателя, и предел сломал бы поиск ключа без выигрыша в безопасности. Предел тратится ВО ВРЕМЯ обхода, а не на его результат, и это утверждение о бюджете, а не о форматировании. `fetch_contacts` — четыре байта намерения; ответ, который сначала материализует всю `s.boxKeys`, а потом режет массив до 4096, отдавал те же байты, но списывал с отвечающего полный проход по всей его базе знаний и два массива её размера — под `knowledgeMu.RLock`. Дешёвый удалённый запрос покупал работу, пропорциональную состоянию отвечающего, — тот же класс усиления, который §5b закрывает на приёмной стороне. Ограниченный обход останавливается на пределе, поэтому ответ стоит ровно того, чем он является: один массив на 4096 записей и не более 4096 чтений карты. Уцелевшие записи по-прежнему выбирает рандомизированный обход карты Go, поэтому последовательные запросы выбирают разные подмножества и запрашивающий сходится ко всему множеству за несколько проходов. Сделать ограниченный обход детерминированным — отсортировать адреса и оставить первые 4096 — отвергнуто: цена та же, а хвост контактов большого узла становится через этот ответ недостижимым навсегда.

**Одно ведро на удалённую точку, и оно переживает соединение.** Ведро живёт на узле (`contactVerifyRegistry` в `Service`), и списываются с него ОБА импортёра: peer-сессия (`syncContactsViaSession`) и свежий восстановительный дозвон (`syncPeer`). Собственного бюджета больше нет ни у одного из них — в этом весь смысл.

Свежий дозвон нёс непополняемый `singleReplyContactBudget` в `maxContactsPerResponse` на каждый дозвон — на том основании, что соединение несёт ровно один ответ и затем закрывается. Основание неверно, потому что дозвон планирует не политика этого узла: `triggerSenderKeySyncAsync` запускает проход восстановления в ответ на DM-кадр, чей fingerprint `sender` пишет ОТПРАВИТЕЛЬ, а три гейта вокруг — single-flight на отправителя, слот на хоп и `maxConcurrentSenderKeySyncPasses` — ограничивают ПАРАЛЛЕЛЬНОСТЬ и освобождаются в момент завершения прохода. Cooldown ключуется по тому же самодекларированному полю, поэтому его варьирование обходит cooldown. Бюджет, который сбрасывается открытием нового соединения с темпом, выбираемым тарифицируемой стороной, — это не бюджет. Тот же сброс был и на стороне сессии, но по другой причине: нулевое значение `peerSessionAdmission` — полное ведро, поэтому реконнект начинал новое.

**Чем ключуется ведро: точкой соединения, а НЕ заявленной identity.** На этом пути удалённая сторона НЕ аутентифицирована. Аутентификация сессии односторонняя — challenge выдаёт ответчик, а подписывает ИНИЦИАТОР (`auth_session`, см. `handshake.md`), — поэтому на исходящем дозвоне этот узел доказывает себя и не узнаёт в ответ ничего доказанного. `welcome.address` — поле, которое пишет ответчик (именно поэтому `learnIdentityFromWelcome` кэширует только самосертифицирующийся ключевой материал), а `peerSession.peerIdentity` — то же непроверенное значение; ключевание по любому из них позволило бы удалённой стороне самой выбирать ключ своего бюджета на каждое соединение — та же находка уровнем выше. Канонический IP, с которого реально приходят пакеты, — единственная атрибуция исходящего соединения, которую удалённая сторона выбрать не может, и именно её уже использует ban-поверхность узла (`addBanScore`, `bannedIPSet`). Цена названа, а не спрятана: разные узлы за ОДНИМ NAT-адресом делят одно ведро. Здесь это приемлемо — один полный sync это один всплеск, пополняемый за шестнадцать секунд, — и было бы НЕприемлемо для байтового бюджета §5a, выведенного из потока файловой передачи, который этим узлам пришлось бы делить. **IPv4 ключуется по адресу, IPv6 — по /64.** Ключ обязан делать выпуск новой точки хоть сколько-нибудь дорогим, а два семейства тарифицируют это по-разному: IPv4-адрес — реальное выделение, тогда как клиентское назначение IPv6 обычно /64 с 2^64 бесплатными адресами внутри. Агрегация IPv6 до /64 уравнивает цену — новое выделение, — а её издержка та же, что уже принята для IPv4: два честных узла, реально делящих /64 (две машины в одной домашней или хостинговой подсети), делят одно ведро ровно так же, как два узла за одним NAT-адресом. /64 — самая узкая граница с этим свойством; /48 или /32 склеили бы несвязанных клиентов одного провайдера.

Одно исключение: overlay-пир (`.onion`, `.b32.i2p`) достигается через локальный SOCKS-прокси, поэтому его сокет общий для всех overlay-пиров — такие ключуются по overlay-ИМЕНИ, и это ещё и более сильная атрибуция: имя onion v3 и есть публичный ключ сервиса, а цепочка завершается только у его владельца. Если точку соединения разрешить не удалось вовсе (юнит-фикстуры, обёртка, ещё не опубликовавшая endpoint), используется одно общее ведро `unattributed`: неатрибутируемый импорт не должен уметь умножать себя, становясь неатрибутируемым по-новому.

**Ограниченная память, которую нельзя обменять на сброс.** Реестр ограничен `maxTrackedContactVerifyRemotes`, и вёдра покидают его ровно в одном месте, `releaseRefilledLocked`, которому нужны два условия сразу. КОГДА: со списанием приходит ключ, которого реестр не отслеживает, а реестр при этом заполнен до предела. Списание по уже отслеживаемому ключу не освобождает ничего, а ниже предела не освобождается вообще ничего — подметания простаивающих записей нет, и карту ограничивает только предел. ЧТО: каждое отслеживаемое ведро пополняется до этого момента, и КАЖДОЕ, в котором после этого полный всплеск, выбрасывается за этот один проход, а не одно; ведро, которому до всплеска не хватает хотя бы доли токена, остаётся. Полное ведро побайтово равно тому, что получил бы новичок, поэтому забыть его не прощает ничего. Полное не значит простаивающее: ведро, которому не хватает `d` токенов, снова полно через `d / contactVerifiesPerSecond` секунд после последнего списания — 1/256 с для удалённой точки, потратившей один токен из полного ведра, — и только опустошённому ведру нужны все `contactVerifyBurst / contactVerifiesPerSecond`. Аргумент безопасности опирается только на полноту, поэтому освобождение ничего не говорит о том, как долго удалённая точка молчала.

Ведро в долгу не выбрасывается никогда. Вариант «вытеснять наименее задолжавшего должника» проверен и остаётся сбросом, просто более медленным: новичок получает полное ведро, поэтому перебор точек в количестве большем, чем вмещает реестр, покупает свежий всплеск на каждую точку, а внутри одного IPv6-назначения таких точек 2^64. Поэтому, когда реестр полон и освободить нечего, новичок никого не вытесняет — он списывается с **хвостового ведра**.

**Хвостовое ведро: во сколько обходится «всё остальное».** Одно ведро со ставкой и всплеском одного соседа, общее для всех точек, не поместившихся в насыщенный реестр. Оно никогда не сбрасывается и не вытесняется. Утверждение, которое оно покупает, проверяемо и мало: *что бы ни содержал хвост, он никогда не стоит больше чем ещё один сосед.* Две альтернативы отвергнуты явно — вытеснение должника это сброс выше, а прямой отказ превращает предел памяти в отказ в обслуживании, при котором атакующий, способный насытить реестр, решает, что ни один новый сосед никогда не синхронизирует контакты.

Насыщение — это подстраховочное состояние, а не режим работы: нужно, чтобы 1024 различные точки оказались в долгу ОДНОВРЕМЕННО, при том что долг тает со скоростью 256/с на ведро, а в долг ведро уходит только ответив на `fetch_contacts`, который узел сам и отправил, — а этих запросов гейты восстановления допускают три параллельных прохода максимум по `1 + senderKeySyncFanout` точек. Вход в это состояние логируется (`contact_verify_registry_saturated`, одна строка на `contactVerifySaturationWarnInterval` с числом списаний, за которые она говорит) именно для того, чтобы оператор узнал, если это рассуждение когда-нибудь окажется неверным.

**Цена для честного пира.** Пир, с которым узел не синхронизировался последние шестнадцать секунд, встречает полное ведро, и его ответ максимального размера проверяется целиком. Настоящий обрыв сети и реконнект не стоят ничего дополнительно: ведро принадлежит удалённой точке, а не соединению, и пополнялось, пока канал лежал. Единственная деградация честного пира не по его вине — прийти в момент, когда реестр насыщен: тогда он делит хвостовое ведро с тем, кто реестр насытил, и его первый синк конкурирует за один бюджет вместо того, чтобы владеть своим. Он деградирует, но не блокируется, а хвост — не членство: новичок остаётся неотслеживаемым, поэтому каждое его списание либо находит свободное место, либо заново запускает проход освобождения, и собственное ведро он получает на первом из своих списаний, которое застанет свободное место или отслеживаемое ведро, полное в этот момент. Ведро, проведшее шестнадцать секунд без списаний, всегда полно, но освобождённое им место может занять другой неотслеживаемый ключ, списавший раньше, поэтому, пока за места соревнуются другие, фиксированной границы того, сколько новичок пробудет в хвосте, нет. Честный пир не может лишь одного — отвечать больше чем одним синком на 4096 записей за шестнадцать секунд; второй синк в этом окне проверяется на доступные токены, а остаток приходит следующим проходом (`contactsFrameForNetwork` отдаёт случайную выборку, поэтому проходы сходятся), с записью `contact_verification_budget_exhausted` / `sync_peer_contact_verification_budget_exhausted`, а не молча.

**Наказание — по-прежнему сам отказ.** Журнала для штрафа и ban-поверхности у исходящего дозвона нет (`addBanScore` ключуется по ПРИНЯТОМУ соединению: его IP, а для loopback — самим соединением или доказанной identity), поэтому исчерпанный бюджет — это просто непроверенный остаток; нарушение предела количества на пути сессии продолжает питать журнал §5a.

**Остаточный риск: что реконнект всё ещё покупает.** Бюджет проверок реконнектом больше не сбрасывается. СЫРЫЕ бюджеты §5a (байты, кадры, push-байты) и журнал нарушений — сбрасываются: они живут в `peerSessionAdmission`, то есть в сессии. Это сознательное различие по существу, а не недосмотр. Их сброс ограничен темпом, которым владеет сам узел: звонит ОН, перезвон гейтится peer score и backoff-ом, разрыв по допуску оборачивает `protocol.ErrRateLimited` (относится `sessionCloseCauseFromError` на ПИРА и учитывается карантином `disconnect_storm`), и каждый реконнект стоит атакующему полного рукопожатия. У бюджета проверок такого гейта не было — его сброс покупался полем с провода, — поэтому переехал именно он. Сделать байтовый бюджет тоже пер-IP отвергнуто по приведённому выше аргументу о размерности: он выведен из потока файловой передачи, и несколько честных узлов за одним NAT-адресом делили бы его.

Свежий восстановительный дозвон по-прежнему читает через `readSyncReply` вообще БЕЗ сырого байтового и кадрового бюджета — только предел количества, ведро проверок, счётчик кадров `syncReplySkipBudget` и стенные часы `syncReplyDrainCap` / `syncRecoveryTimeout`. Это пробел формы §5a, а не этого бюджета, и здесь он назван, а не объявлен несуществующим.

### 6. Лимит размера тела HTTP RPC

**Файл**: `internal/core/rpc/server.go`

HTTP-сервер Fiber имеет явно настроенный лимит размера тела запроса — 1 MiB.

### 7. Защита от brute-force RPC-аутентификации

**Файл**: `internal/core/rpc/server.go`

Middleware HTTP Basic Auth отслеживает неудачные попытки аутентификации по IP в скользящем окне. При превышении порога IP временно блокируется.

| Параметр | Значение | Обоснование |
|----------|----------|-------------|
| `authMaxAttempts` | 10 неудач/окно | Щедро для опечаток, блокирует brute force |
| `authWindowDuration` | 5 минут | Скользящее окно для подсчёта неудач |
| `authLockoutDuration` | 15 минут | Период охлаждения после блокировки |

### 8. Скоринг банов по IP

**Файл**: `internal/core/node/service.go`

Кумулятивный скоринг банов с автоматическим внесением в чёрный список **внешнего** источника. Разные нарушения имеют разный вес. При достижении 1000 баллов IP блокируется на 24 часа. Источник на loopback по IP никогда не считается: его нарушения закрывают соединение или идут в счёт identity, доказанной v2-сессией (§1a).

| Нарушение | Баллы | Эффект |
|-----------|-------|--------|
| Неверная подпись аутентификации | 100 | 10 нарушений → чёрный список |
| Несовместимая версия протокола | 250 | 4 нарушения → чёрный список |
| Превышение лимита команд | 200 | 5 нарушений → чёрный список |
| Длительность блокировки | 24 часа | Охлаждение по IP |

### 9. Специфичные лимиты relay

**Файл**: `internal/core/node/admission.go`, `internal/core/node/ratelimit.go`, `internal/core/node/token_bucket.go`

| Лимит | Значение | Назначение |
|-------|----------|------------|
| `maxRelayBodyBytes` | 64 KiB | Ограничение размера sealed DM body |
| `maxRelayStates` | 10 000 | Глобальный лимит in-flight relay-состояний |
| `maxRelayStatesPerPeer` | 500 | Лимит relay-состояний на пира |
| `relayBurstPerPeer` | 50 | Token bucket burst для relay fan-out |
| `relayRefillRate` | 20/с | Скорость пополнения token bucket |

## Диаграмма архитектуры безопасности

```mermaid
graph TB
    TCP["TCP Accept"] --> Class{"класс источника"}
    Class -->|внешний| ConnRate["Лимит по IP<br/>(10/10с окно)"]
    Class -->|loopback| LoopClass["Класс loopback<br/>(≤ 64 удерживаемых, ≤ 100 новых / 10 с, скользящее)"]
    LoopClass -->|Отклонить| Drop1
    LoopClass --> Budget
    ConnRate -->|Отклонить| Drop1["Закрыть соединение"]
    ConnRate --> IPCap["Лимит конн. по IP<br/>(макс 8)"]
    IPCap -->|Отклонить| Drop2["Закрыть соединение"]
    IPCap --> Budget["Общий бюджет соединений"]
    Budget -->|Полон| Drop2
    Budget --> Blacklist["Проверка чёрного списка<br/>(только внешний, ban score ≥ 1000)"]
    Blacklist -->|Заблокирован| Drop3["Закрыть соединение"]
    Blacklist --> GlobalCap["Глобальный лимит<br/>(MaxIncomingPeers)"]
    GlobalCap -->|Полон| Drop4["Закрыть соединение"]
    GlobalCap --> ReadLoop["Цикл чтения фреймов"]
    ReadLoop --> Deadline["Дедлайн чтения<br/>(120с таймаут)"]
    Deadline -->|Таймаут| Drop5["Закрыть соединение"]
    Deadline --> SizeLimit["Проверка размера<br/>(128 KiB макс)"]
    SizeLimit -->|Превышен| Claim{"первые байты заявляют<br/>type = datagram?"}
    Claim -->|Нет| Drop6["error: frame-too-large"]
    Claim -->|Да| DgDrop["списать §5-бюджет датаграмм,<br/>счётчик frame_too_large,<br/>пропустить остаток строки,<br/>соединение живо"]
    SizeLimit --> CmdRate["Лимит команд<br/>(100 burst, 30/с)"]
    CmdRate -->|Превышен| Drop7["error: rate-limited<br/>+ баллы бана"]
    CmdRate --> JSONDepth["Проверка глубины JSON<br/>(макс 10 уровней)"]
    JSONDepth -->|Глубоко| Drop8["error: invalid-json"]
    JSONDepth --> Parse["Парсинг и диспатч"]

    style Drop1 fill:#ff6666
    style Drop2 fill:#ff6666
    style Drop3 fill:#ff6666
    style Drop4 fill:#ff6666
    style Drop5 fill:#ff6666
    style Drop6 fill:#ff6666
    style Drop7 fill:#ff6666
    style Drop8 fill:#ff6666
    style DgDrop fill:#ffcc66
    style Parse fill:#66ff66
```

**Диаграмма: Конвейер безопасности транспортного уровня, с классом loopback-входа рядом с пределами по IP** (красный закрывает соединение, янтарный дропает один кадр и сохраняет его)

## Безопасность на уровне протокола

Защиты транспортного уровня, описанные выше, предотвращают исчерпание ресурсов и злоупотребления на уровне провода. Следующие защиты работают на уровне протокола (приложения), предотвращая подмену identity и утечку данных через набор P2P-команд.

### 10. Аутентификация и привязка identity для inbox-маршрута

**Файл**: `internal/core/node/service.go`

Push-маршрут inbox регистрируется исключительно в момент аутентификации (`registerHelloRoute` внутри обработки `auth_session`) и привязан к аутентифицированной Ed25519-identity из hello-фрейма, верифицированной подписью `auth_session`. Команды подписки на проводе нет, поэтому пир структурно не может запросить маршрут на чужой inbox: соединение может получать только тот inbox, чей приватный ключ подписал session challenge.

### 11. Привязка identity для fetch_inbox

**Файл**: `internal/core/node/service.go`

Команда `fetch_inbox` извлекает сохранённые сообщения для получателя. Для аутентифицированных удалённых пиров запрашиваемый получатель должен совпадать с собственным identity пира. Это предотвращает перечисление или скачивание содержимого inbox другого identity.

Неаутентифицированные соединения (например, локальный RPC через HandleLocalFrame) не ограничены этой проверкой, поскольку локальный доступ считается доверенным.

### 12. Белый список типов фреймов RPC

**Файл**: `internal/core/rpc/server.go`

HTTP-эндпоинт `/rpc/v1/frame` принимает произвольные типы фреймов от локальных инструментов. Ранее неизвестные типы пересылались в `HandleLocalFrame`, обрабатывавший их как пришедшие из доверенного локального источника. Это позволяло HTTP-клиентам (потенциально удалённым, если RPC-порт был открыт) инжектировать сетевые фреймы (`relay_message`, `push_message`), полностью обходя P2P-аутентификацию.

Теперь принимаются только типы фреймов, зарегистрированные в `CommandTable`. Неизвестные типы получают HTTP 400.

| До | После |
|----|-------|
| Неизвестные типы → `HandleLocalFrame` (доверенный путь) | Неизвестные типы → HTTP 400 "unknown frame type" |

### 13. Кому начисляется штраф: identity — только если её доказала v2-сессия

**Файлы**: `internal/core/node/penalty_subject.go`, `internal/core/node/routing_route_quarantine.go`, `internal/core/node/announce_ratelimit.go`, `internal/core/node/routing_announce.go`, `internal/core/node/nondm_key_sync.go`, `internal/core/connauth/state.go`

Legacy-сессия (v1) не доказывает свою identity так, чтобы этот узел мог что-то на неё записать. На сессии, которую набрал этот узел, identity — это то, что написано в `welcome`: challenge идёт в обратную сторону. На принятом соединении `auth_session` подписывает challenge, в котором не названы ни проверяющий, ни соединение, поэтому подпись можно переслать ([handshake.md](handshake.md)). Карательное и бюджетное состояние с ключом по такой identity позволяло любому legacy-пиру, назвавшемуся чужой непрошитой identity, взводить состояние против её настоящего владельца: ставить его маршрутный вход в карантин, тратить его бюджет announce, гасить дебаунсом его запросы resync и подавлять его как hop синхронизации ключей.

Каждая такая запись начисляется **субъекту штрафа**, а не identity, которую называет сессия:

| Соединение | Субъект штрафа |
|---|---|
| защищённая сессия v2, любое направление | доказанная identity |
| legacy, набранное этим узлом | `host:port`, который набрал этот узел |
| legacy, принятое с внешнего адреса | TCP-IP источника (порт отбрасывается: он меняется при каждом переподключении) |
| legacy, принятое с loopback (onion) | само соединение |

Auth-состояние принятого соединения хранит, что его доказало (`connauth.Proof`): `ProofRelayableChallenge` для `auth_session`, `ProofSessionV2` для `session_proof`. Субъектом identity делает только второе.

| Запись | Чем взводится | Действие, пока взведена |
|---|---|---|
| карантин маршрутов (`peerQuarantine`) | `disconnect_storm`, `setup_failure_cycle`, `chatty_routes` | кадры маршрутной плоскости с соединения этого субъекта отбрасываются |
| история разрывов (`peerDisconnectHistory`) | разрыв по инициативе пира последней relay-сессии identity | взводит `disconnect_storm` |
| история delta-анонсов (`peerAnnounceHistory`) | `routes_update`, `route_announce_v3` `kind="delta"` | взводит `chatty_routes` |
| token bucket announce-плоскости (`announceLimiter`) | каждый кадр announce-плоскости | кадры сверх бюджета отбрасываются |
| дебаунс приёма `request_resync` (`lastResyncAccepted`) | принятый `request_resync` | следующий в пределах 30 с отбрасывается |
| подавление hop синхронизации ключей для не-DM (`nonDMKeySync`) | в основном неизвестные авторы через один hop | этот hop не получает синхронизацию ключей 10 мин |

**Чего НЕ делает карантин legacy-субъекта.** Он не блокирует транзит через identity, которую назвала сессия, и при взведении не ставит tombstone на её транзитные claim-ы: таблица маршрутов ключует транзитные claim-ы по identity следующего hop, поэтому и то и другое ударило бы по настоящему владельцу. Блокировку транзита и tombstone при взведении читает только карантин доказанной identity. Добавить транзит соединение в карантине всё равно не может: его анонсы отбрасываются весь срок, а маршруты закрытой сессии снимает путь закрытия.

**Права legacy не меняются.** Legacy-сессия по-прежнему анонсирует маршруты под названной identity, получает доставку и служит следующим hop маршрутизации; переехала только атрибуция.

**Изменения поведения.**

- Identity, доказанная v2, сохраняет все прежние защиты: её карантин и бюджет следуют за ней на любое её соединение.
- Legacy-пир, переподключившийся с того же IP или повторно набранный по тому же адресу, попадает на те же записи — переподключение их не сбрасывает. Legacy-пиры за одним NAT делят один субъект.
- Onion-пир (loopback) в legacy начисляется по соединению: один onion-пир больше не может заглушить всех остальных, но его история разрывов между переподключениями не накапливается.

**Когда identity доказала себя по v2** этому узлу — она прошита или у неё есть живое v2-соединение, — legacy-соединение, которое её называет, ничего от её имени не получает ([session_v2.md](session_v2.md)):

- новое legacy-соединение с этой identity отвергается (на `hello`, на `welcome`, повторно на `auth_session` и повторно сразу после регистрации исходящей legacy-сессии, так что доказательство не проскочит между проверкой и регистрацией);
- legacy-соединение, открытое до доказательства, **закрывается в момент доказательства**, до регистрации v2-соединения, — путём к identity оно не остаётся, и после закрытия её последней v2-сессии тоже, потому что pin сохраняется;
- маршрутные кадры, ещё идущие по такому соединению (анонсы, включая пустой baseline и отзывы, `routes_update`, `route_announce_v3` и его epoch, `route_poison` v1/v2, `request_resync`, `route_sync_digest_v1` / `route_sync_summary_v1`, `route_query_response_v1`, `route_probe_ack_v1`), отбрасываются после списания с собственного субъекта соединения — а кадр, допущенный перед самым доказательством, заканчивает запись до очистки, поэтому после неё не ляжет; если попытку доказательства отменили раньше, очистку всё равно выполнит последний такой писатель, а отменённая попытка не устанавливается, — а таймауты hop-ack попыток, ушедших через него, и подтверждения, пришедшие по нему, не записываются на маршруты identity: попытка приписывается соединению, которому была передана при отправке, а не тому, кто держит адрес в момент срабатывания таймера;
- то, что такие соединения записали ДО доказательства — claim-ы и tombstone через identity, black-hole cooldown, её flap-историю, её v3 epoch, — забывается локально в момент доказательства (без отзыва на проводе и без tombstone), если только живое v2-соединение identity уже не подтверждает маршруты; их заново заполняет полная синхронизация при подключении. Восстановление ожидается примерно за один обмен, но не гарантируется;
- отправка к identity сначала пробует её v2-соединения.

**Бюджеты датаграмм** ключуются так же (`AdmissionKey`, [datagram.md](datagram.md) §5): identity — только для v2-сессии; для legacy — набранный адрес, хост источника или loopback-соединение. Уровень доказательства выводится из типизированного ключа, а доказанный ключ можно построить только из результата самого v2-рукопожатия. Ни один зарегистрированный dtype не требует доказанного соседа, поэтому для старых узлов ничего не становится недоступным.

**Для отправки реакций поддержка `dm_control`** — свойство соединения, а не identity: соединение, не объявившее `dm_control`, задерживает только пачку, которая ушла бы через него, и только пока оно живо; реакции к identity не запрещаются на час, и отправка через другой подходящий кандидат не подавляется. UI различает «подтверждено отсутствие» (подписанный ответ пира или ни одно живое соединение, через которое пошла бы отправка, не объявило тип; для v2-identity учитываются только её v2-соединения) и «нет актуальных сведений».

**Вне объёма** — то, что не про названную identity: hold-down по адресату (SeqNo flap, bad hops) взводит любой анонсирующий этого адресата под собственной identity. Общий legacy-режим для остальных старых узлов сохраняется; A1 для сети этим закрытой не объявляется.

### 14. Исходящий дозвон говорит только с ответчиком, который его аутентифицировал

У гейта ответчика — никаких peer-команд до проверки `auth_session` — есть зеркало на стороне инициатора. Каждый исходящий дозвон читает `welcome` ответчика и завершается на нём, записав только свой `hello`, когда `welcome`:

- ниже `MinimumProtocolVersion` — дозвон отвергается (`errIncompatibleProtocol`) с той же реакцией, что и на peer-сессии (`reactToIncompatibleDial`): версия, доказанная внутри сессии v2, получает штраф за несовместимую версию (`penalizeOldProtocolPeer`); заявленная — v1-welcome до `auth_ok`, ответ пробы — записывается в диагностику и только откладывает следующую попытку к адресу;
- не несёт `challenge` — отказ с `auth-required` (`protocol.ErrAuthRequired`). Каждый ответчик не ниже пола выдаёт challenge на `hello` узла, поэтому ответчик без него всё равно не обслужил бы ничего дальше рукопожатия;
- является фреймом `error` или вообще не `welcome`.

Это касается и одноразовых служебных дозвонов, которые сессией не становятся, и самих сессий: дозвон восстановления `syncPeer` не отправляет `get_peers` / `fetch_contacts` и не импортирует от такого ответчика ни пиров, ни контактов, а запасной путь `push_notice` в `sendNoticeToPeer` не пишет ему `push_notice`. Общий гейт находится в `internal/core/node/service_dial_welcome.go`. Пол версии применяется и к интро v2 (рукопожатие v2 доказывает identity слушателя, но не то, что его версия обслуживается); правило про `challenge` относится только к v1, потому что v2 доказывает дозванивающегося через `session_proof`.

На одноразовых дозвонах гейт выполняется один раз, на `welcome` сессии любого вида и в фиксированном порядке: `connection_notice` записывается; фрейм, который не `welcome`, отвергается; только v1 — отвергается identity, закреплённая за v2, — без штрафа адресу, только с запуском задержки отката на v1 на нём ([session_v2.md](session_v2.md), «Отказ на дозвоне — не неудача адреса»); пол версии; собственная identity (кулдаун self-identity). На v1 следом проверяется `challenge` — первым шагом аутентификации (`authSessionFor`, единственная проверка, общая с peer-сессиями), до того как что-либо подписано или записано. Ничего не записывается как успех исходящего соединения (`recordOutboundAuthSuccess`), пока не пройдены гейт и, на v1, `auth_ok`. Ожидание `auth_ok` на обоих дозвонах одно и то же (`authenticateServiceDial`): кадры, которые ответчик сливает перед ним при аутентификации (pending ring, route sync, announce baseline), пропускаются в пределах бюджета ответов восстановления и не считаются отказом; `error` от ответчика — отказ.

Каждый исход самого дозвона логируется один раз, как `<dial>_<outcome>` (`sync_peer_…`, `send_notice_…`). Отказы гейта или ответчика — Warn на обоих дозвонах. Сбои сокета (дозвон, запись hello, чтение и разбор welcome, запись и чтение auth) — Warn на дозвоне восстановления, который запланирован ради одного недостающего ключа, и Debug на дозвоне уведомления — best-effort рассылке без повтора. Изменения состояния, к которым приводит отказ, логируют дополнительно их владельцы: штраф за несовместимую версию (`peer_incompatible_version_penalty_accumulated` / `peer_banned_incompatible_protocol`, Info; Debug внутри действующего бана) и кулдаун self-identity (`self_identity_cooldown_applied`, Warn).

Дозвон уведомления вообще не открывается к адресу, который фильтр кандидатов менеджера соединений отбрасывает из-за бана (`send_notice_skipped_banned`, Debug). Проверка — `PeerProvider.IsDialBanned`, которая выполняет собственные проверки банов фильтра через те же предикаты: бан всего IP хоста (действующая запись `bannedIPSet` — туда пишется бан за несовместимую версию любого порта — либо действующий бан любого другого известного порта этого хоста, расширенный на IP), удалённый бан адреса (пир сообщил, что отказывает нам в соединениях), локальный cooldown адреса за неудачи установки сессии и действующий бан самого адреса. Self-identity cooldown — единственный бан, который никогда не расширяется: он называет один алиас этого узла, а не хост, — поэтому другой порт этого хоста по-прежнему набирается. Version lockout в эти проверки не входит: это свидетельство того, что эта сборка слишком стара для пира, а не бан пира, и он остаётся гейтом только дозвона сессий. Причина бана снова завершила бы дозвон на welcome. Соединение, которое пир уже держит к нам (аутентифицированное входящее), по-прежнему используется.

**Дозвон, не удавшийся до аутентификации, в счёт не идёт.** Попытка TLS по открытому TCP-соединению, закончившаяся до проверки доказательства identity, — ответ TLS и затем неудача, alert или, там, где v1 исключён, молчание, сброс или посторонние байты, — и проба, чей ответ ничего не допустил, — нет ответа в срок, нет вовсе, оборван, повреждён или подделан, — заканчиваются раньше, чем что-либо аутентифицировало ответившего. Они не дают ни неудачи, ни score, ни охлаждения за неудачи, ни бана адреса, его IP или identity, не создают ни pin, ни доказанной identity и ни по какому пути не ведут к v1; они лишь откладывают следующий дозвон на этот адрес его отступом повторов v2, один шаг на дозвон. TCP-соединение, которое не удалось открыть, остаётся обычной неудачей доступности этого адреса — без бана его IP и без штрафа identity, — а дозвон, который этот узел завершил сам, не засчитывается вовсе ([session_v2.md](session_v2.md), «Неудача до аутентификации — тоже не неудача адреса»).

**Штрафуется только доказанная версия.** Версию, которую объявляет кадр без доказательства, — ответ на пробу без identity, v1-welcome до `auth_ok`, входящий v1-hello — посредник может вписать перед честным узлом: ниже нижней границы или с минимумом намного выше версии этой сборки. Такое заявление записывается в диагностику (`noteClaimedIncompatibleVersion`: последняя ошибка, наблюдённые версии, версия клиента) и на дозвоне откладывает следующую попытку к адресу — корректный ответ ниже минимума этого узла собственной задержкой адреса за старую версию (30 с с удвоением до 6 ч, [session_v2.md](session_v2.md)), всё прочее отступом повторов v2; оно не даёт ни score, ни неудачи, ни бана адреса или его IP, ни version lockout для identity, известной там, ни репортёра `update_available`. Отказ на входе сохраняет своё уведомление на соединении и транспортный `addBanScore`, которые привязаны к настоящему TCP-источнику — к его IP для внешнего источника, к самому соединению для loopback (§1a). Всё, что ниже, относится к версии, доказанной внутри сессии v2.

**Бан за несовместимую версию — фиксированное окно.** После `peerBanThresholdIncompatible / peerBanIncrementIncompatible` (4) наблюдений `penalizeOldProtocolPeer` банит адрес и его IP на `peerBanIncompatible` (24 ч). Пока этот бан действует, новое наблюдение того же пира обновляет только диагностику (последняя ошибка, наблюдённые версии, версия клиента, `LastIncompatibleVersionAt`): счётчик попыток, score, серия неудач, `BannedUntil` и запись бана IP в `bannedIPSet` не меняются. Вызыватели могут встретить забаненного пира снова — обработчик входящего hello, пока IP-blacklist его не поймал, дозвон восстановления (запасной путь `push_notice` пропускает забаненный адрес или хост, см. выше, но правило не опирается на гейт какого-либо вызывателя), — и ни один не приносит нового свидетельства; учёт каждого сдвигал бы бан вперёд, пока старый пир достижим. Поэтому правило живёт в самом штрафе и действует для всех путей, включая входящий. После окончания окна следующее наблюдение снова учитывается и заново взводит полный бан. «Внутри бана» определяется по окну, записанному при взведении бана (`peerHealth.IncompatibleBanUntil`), а не по `BannedUntil`: `BannedUntil` пишет и self-identity cooldown, и cooldown, наступивший после окончания бана за несовместимую версию, не должен глушить следующее наблюдение несовместимости. Записанное окно не персистится; при загрузке оно выводится из персистентных свидетельств — действующий `BannedUntil`, последняя ошибка которого — несовместимая версия, а счётчик попыток достиг порога. Вывод неточен в обе стороны, каждый раз не больше чем на одно окно: запись, чью последнюю ошибку во время бана перезаписал self-identity cooldown, восстанавливается без действующего бана за версию, поэтому после рестарта её следующее наблюдение несовместимости один раз заново взводит бан; а запись, чей `BannedUntil` self-identity cooldown продлил с T1 до T2 > T1, после чего наблюдение несовместимости вернуло последнюю ошибку, восстанавливает окно как T2 — запись бана IP всё равно истекает в T1, а наблюдения до T2 не учитываются.

Половина бана на весь IP — расширяющая эвристика, и совместимый сосед на том же IP её опровергает: успешная сессия с ним (`onCMSessionEstablished`, `markPeerConnected`) удаляет запись `bannedIPSet`. Бан адреса старого пира не трогается, а поскольку наблюдения внутри его окна не накапливаются, запись на весь IP не взводится заново до конца этого окна — первое наблюдение после него взводит оба.

### Диаграмма безопасности на уровне протокола

```mermaid
graph TB
    CMD["Входящая команда"] --> AuthCheck{"Требует аутент.?"}
    AuthCheck -->|Нет| Process["Обработать команду"]
    AuthCheck -->|Да| IsAuth{"isConnAuthenticated?"}
    IsAuth -->|Нет| Reject1["error: auth-required"]
    IsAuth -->|Да| IDCheck{"Привязка identity?"}
    IDCheck -->|Нет| Process
    IDCheck -->|Да| IDMatch{"recipient == peerIdentity?"}
    IDMatch -->|Да| Process
    IDMatch -->|Нет| Reject2["error: auth-required<br/>+ баллы бана"]

    RPC["HTTP /rpc/v1/frame"] --> TypeCheck{"Тип в CommandTable?"}
    TypeCheck -->|Да| Dispatch["Диспатч обработчику"]
    TypeCheck -->|Нет| Reject3["HTTP 400: unknown type"]

    style Reject1 fill:#ff6666
    style Reject2 fill:#ff6666
    style Reject3 fill:#ff6666
    style Process fill:#66ff66
    style Dispatch fill:#66ff66
```

**Диаграмма: Проверки безопасности на уровне протокола**

## Старение адресов

Старение адреса — компромисс доступности и ограниченности ресурсов, а не доказательство вины пира. Посредник может состарить честный адрес, срывая исходящие сессии; минимальное число попыток, давность, редкие повторы, ротация ранее работавших и вытеснение лишь при заполнении ограничивают расходы, но не доказывают злонамеренность адреса. Начальные пороги 3/6 ч и 10/7 суток и лимит 500 автоматических адресов — эксплуатационные параметры, не доказанные границы безопасности. Операторские/bootstrap и активные адреса защищены. Вытеснение не удаляет pin, привязки endpoint и запреты downgrade и не возвращает ранее защищённую identity к допуску v1. См. [peers.md](peers.md#старение-адресов-и-допуск-в-таблицу).
