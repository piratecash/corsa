# Datagram Commands

## English

Use [datagram diagnostics](../protocol/datagram.md) to inspect the local
transport. The probes and summary are read-only.

On Android and Desktop, open **Console** and enter `help`. The **Datagrams**
section lists the same commands. Enter them without `corsa-cli` or an HTTP
server. Replace `<peer>` with the contact's 40-character identity.

```text
explainDatagramSupport <peer>
datagramReachable <peer> dm
fetchDatagramSummary
```

After a reconnect, check support and the first hop separately. None of these
commands enables sending. If testing both directions, select `dm` on the
sender and `delivery_receipt` on the recipient, each for the other identity.

### setDatagramPeers

Only the local operator can change the selection. HTTP requires authenticated
loopback access. The command replaces one list in memory. All five lists
start empty and reset on restart. Selecting a peer does not send anything.

`setDatagramPeers <dtype> <identity[,identity...]|off>` takes the same two
strings as the JSON arguments `dtype` and `peers`. Use 40-character lowercase
hex identities. A missing, malformed, repeated or local identity rejects the
whole change. To clear a list, pass `off` explicitly.

```bash
corsa-cli setDatagramPeers delivery_receipt "$PEER_ID"
corsa-cli setDatagramPeers delivery_receipt off
corsa-cli setDatagramPeers dm_recovery "$PEER_ID"
corsa-cli setDatagramPeers dm_recovery off
corsa-cli setDatagramPeers dm "$PEER_ID"
corsa-cli setDatagramPeers dm off
```

| List | What the selection permits |
|---|---|
| `file_transfer` | File commands, including replies. File announcements remain messages. |
| `delivery_receipt` | First attempts for signed DM v1 receipts with the recipient's verified box key in contacts. Channel-bound replies stay on the original stream. |
| `dm_control` | First deletion requests and replies to datagram requests. Reactions are independent. |
| `dm` | Eligible signed DM v1 data messages. D4 remains the default. Receipt selection is independent. |
| `dm_recovery` | First `decrypt_failed` and eligible `layer_rejected` notices in encrypted `dm_control` datagrams. |

Each direction is configured separately. The destination must declare the type
on a proven direct session or, without a live direct connection, in its verified
identity record confirmed by the owner less than 24 hours ago.
Deletion requires `dm_delete_v1`. Recovery requires `dm_recovery_v1`.
`dm_recovery` names only a local list. It adds no wire type and grants no
permission to generate a notice. Without [confirmation](../protocol/datagram.md),
the existing transport remains in use. Neither a relay nor protocol 33 alone
can establish support.

### explainDatagramSupport

`corsa-cli explainDatagramSupport "$PEER_ID"` reads the local decision for
one non-local identity. The alias is `explain_datagram_support`. The command
requires the same loopback access as `setDatagramPeers`. It sends no probes,
starts no refresh and changes no counters. Use `datagramReachable` separately
to check the first hop.

The result contains `enabled` and one entry in `families` for each list above.
For example, `families.dm` can show a capable peer before opt-in.

```json
{"selected":false,"confirmed":true,"source":"direct_session","age_seconds":12,
 "fresh":true,"prefer_datagram":false,"fallback_reason":"not_selected"}
```

`selected` is local consent. `confirmed` requires positive endpoint evidence.
`source` is `direct_session`, `identity_record` or `none`. `age_seconds`
measures time since connection or owner confirmation and is null without a
usable timestamp. The age includes time spent asleep. The 24-hour limit
applies to owner confirmation of a record. A current negative declaration
also has `fresh=true`.
`prefer_datagram` combines selection and evidence before checking the
particular message, available keys, route and retry state.

`fallback_reason` is empty when preferred. Otherwise it reports `disabled`,
`not_selected`, `session_unsupported`, `record_unsupported`, `unconfirmed`,
`invalidated`, `expired` or `future_proof`. A preferred transport does not
guarantee delivery. Only the authenticated receipt can confirm a DM.

### fetchDatagramSummary

Diagnostics of the local plane: what the conveyor decided, what the
per-neighbour admission budget did, what the weighted class queue holds, what
the anti-replay cache refused, and the limits they all run on.

```bash
corsa-cli fetchDatagramSummary
```

Response:
```json
{
  "enabled": true,
  "endpoint": true,
  "transit": true,
  "dtypes": ["delivery_receipt", "dm", "dm_control", "file_transfer", "get_identity", "key_material", "post_identity", "push_identity"],
  "registered_dtypes": ["delivery_receipt", "dm", "dm_control", "file_transfer", "get_identity", "key_material", "post_identity", "push_identity"],
  "metrics": {
    "Observed": 128, "Accepted": 120, "Delivered": 40, "Forwarded": 80,
    "Answered": 0, "Dropped": 8,
    "UnknownDType": 6, "RefusedAnswers": 0,
    "ByMode": {"routed": {"Observed": 128, "Delivered": 40, "Forwarded": 80, "Answered": 0, "Dropped": 8}},
    "DropsByReason": {"unknown_dtype": 6, "admission": 2, "frame_too_large": 1},
    "ReverseEvents": {},
    "SendRefusals": {"missing_transit_capability": 3},
    "StartedAt": "2026-09-06T09:00:00Z",
    "ReadAt": "2026-09-06T09:31:44.512837401Z"
  },
  "admission": {"Admitted": 128, "RefusedBytes": 0, "RefusedFrames": 2},
  "queue": {"ControlFrames": 0, "BulkFrames": 0, "ControlBytes": 0, "BulkBytes": 0},
  "replay": {
    "Counters": {
      "Reserved": 128, "Duplicates": 3, "Committed": 125, "Released": 0,
      "StaleReleases": 0, "RejectedCapacity": 0, "RejectedNoisyPeer": 0,
      "EvictedNoisyPeer": 0, "ExpiredSwept": 61, "AbandonedReservations": 0
    },
    "Held": 64
  },
  "reverse": {"Held": 12, "LocalSlots": 3, "LocalRefusals": {"get_identity": 4}},
  "limits": {"Peer": {"BytesPerSecond": 1048576}, "Queue": {}, "Reverse": {}, "Replay": {}},
  "handlers": {
    "by_dtype": {
      "get_identity": {"request": {"calls": 40, "accepted": 38, "rejected": 1, "failed": 1, "panics": 0, "wall_ns": 5120000}},
      "push_identity": {"routed": {"calls": 0, "accepted": 0, "rejected": 0, "failed": 0, "panics": 0, "wall_ns": 0}}
    },
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512901733Z"
  },
  "local_senders": {
    "by_sender": {
      "identity_resolver": {"attempts": 12, "queued": 7, "no_route": 1, "failed": 0, "rejected": 4,
                            "gate_refused": 0, "quota_capped": 4, "slot_busy": 0, "expired": 0, "other_rejected": 0},
      "presence_prober":   {"attempts": 64, "queued": 64, "no_route": 0, "failed": 0, "rejected": 0,
                            "gate_refused": 0, "quota_capped": 0, "slot_busy": 0, "expired": 0, "other_rejected": 0},
      "identity_discovery": {"attempts": 0, "...": 0},
      "dm":                 {"attempts": 0, "...": 0},
      "dm_control":         {"attempts": 0, "...": 0},
      "delivery_receipt":   {"attempts": 0, "...": 0},
      "file_transfer":      {"attempts": 0, "...": 0},
      "key_material":       {"attempts": 0, "...": 0},
      "unattributed":       {"attempts": 0, "...": 0}
    },
    "started_at": "2026-09-06T09:00:00Z",
    "read_at": "2026-09-06T09:31:44.512903114Z"
  },
  "transport_selection": {
    "file_transfer": {"selected_peers":0,"unconfirmed":0,"queued":0,"fallback_no_route":0,"fallback_rejected":0,"failed":0},
    "delivery_receipt": {"selected_peers":0,"unconfirmed":0,"queued":0,"fallback_no_route":0,"fallback_rejected":0,"failed":0},
    "dm_control": {"selected_peers":0,"unconfirmed":0,"queued":0,"fallback_no_route":0,"fallback_rejected":0,"failed":0},
    "dm_recovery": {"selected_peers":0,"unconfirmed":0,"queued":0,"fallback_no_route":0,"fallback_rejected":0,"failed":0},
    "dm": {"selected_peers":0,"unconfirmed":0,"queued":0,"fallback_no_route":0,"fallback_rejected":0,"failed":0}
  },
  "file_transfer": {
    "outbound": {"canary_peers": 0, "file_command": {"chunk_response": 2}, "file_transfer": {},
                 "fallback_no_route": 0, "fallback_rejected": 0, "retries": 0, "next_hop_changes": 0,
                 "stalls": 0, "reachability_differences": 0},
    "file_command": {"accepted": 0, "rejected": 0, "failed": 0, "decrypt_failed": 0,
                     "first_chunks": 0, "first_chunk_ns": 0, "completed": 0, "completion_ns": 0},
    "datagram": {"accepted": 2, "rejected": 0, "failed": 0, "decrypt_failed": 0,
                 "first_chunks": 0, "first_chunk_ns": 0, "completed": 0, "completion_ns": 0},
    "untrusted": 0, "class_mismatch": 0, "unknown_mapping_or_sender": 0, "wrong_epoch": 0
  }
}
```

The response has **fifteen top-level keys**. Older builds may omit
`handlers`, `local_senders`, `transport_selection` or `file_transfer`. Missing sections indicate
that those counters were unavailable. Zero-valued entries of
`DropsByReason` and `ReverseEvents` are omitted, so a reason that has never fired
is absent rather than `0`.

| Field | Type | Description |
|---|---|---|
| `enabled` | bool | Always `true` in a successful response; the disabled case is a 503 |
| `endpoint` | bool | Whether this node advertises `mesh_datagram_v1`. The endpoint types are listed separately in `dtypes`. |
| `transit` | bool | Whether this node advertises `mesh_datagram_transit_v1` (full nodes only). Independent of `endpoint`: relaying a type it cannot read is what a transit node is for |
| `dtypes` | array | The types this build handles as an ENDPOINT — the value of the `dtypes` handshake field. Derived from the registry, so it can never claim a type the node has no handler for; empty here means the empty set really goes on the wire as `[]` (§6.1) |
| `registered_dtypes` | array | The types actually present in the registry. It always equals `dtypes`; the pair is published so a disagreement is visible at a glance |
| `metrics` | object | The conveyor's decision breakdown, per mode and per drop reason. Everything the layer refuses is refused silently on the wire, so this is the only place a drop is observable. Four reasons come from OUTSIDE the conveyor and move only `DropsByReason`, never `Observed`: `frame_too_large` is the `MaxFrameLine` gate, counted before the parser and kept apart from `malformed` so the gate is distinguishable from a parser refusal; `plane_not_negotiated` is a datagram that arrived on a connection whose handshake never established `mesh_datagram_v1` — it exists because §2 makes that refusal silent on the WIRE rather than invisible to the operator: without the counter a neighbour off the plane pushing frames at line rate is indistinguishable from ordinary load; `writer_refused` is a frame the writer turned away AFTER the class queue released it — the queue never puts such a frame back, so without the counter it would vanish from every number the node publishes; `writer_panicked` is the same loss to a writer that CRASHED instead of answering, kept apart because `writer_refused` is backpressure that rises with load while any non-zero `writer_panicked` is a defect in the adapter with a crash report waiting in the log. `unproven_sender`, in contrast, comes FROM the conveyor and does move `Observed`: the layer refused to let a §7 hook judge by a name the sender picked for itself |
| `metrics.SendRefusals` | object | **Capability-rollout telemetry**: sends the admission gates of the route scheduler (`docs/protocol/datagram.md` §4.4) REFUSED, keyed by which gate spoke — `missing_endpoint_capability` (the peer never advertised `mesh_datagram_v1`, so this plane does not exist for it), `missing_transit_capability` (it speaks datagrams but will not carry other nodes' frames), `unsupported_dtype` (the destination itself does not implement the type — a fact about the type, not about the transport rollout), `other` (a refusal this build cannot attribute; present so the slots sum to every refusal instead of a gate added later vanishing). Zero-valued slots are omitted. **The unit is one refused SEND, not one rejected candidate and not a failed delivery:** a send walks several candidates and may reject most of them before handing the frame to one that passes, so counting per candidate would make refusals track the length of the candidate list. The read-only route plan and the reachability probe reach the same verdicts by design and are NOT counted — otherwise opening a diagnostic would raise the number it was opened to read. Known gap: on the transit REQUEST plane the verdict is counted here but the drop reason stays `no_candidates`, because that plane has exactly one silent outcome for a transit frame
| `metrics.StartedAt` / `metrics.ReadAt` | string\|null | The period EVERY counter in this object describes: when this counter set began accumulating, and when it was read. **Both are needed to compare two readings.** `ReadAt` gives a rate its denominator; `StartedAt` says whether the two readings belong to the same run — the counters are cumulative and in-memory, so 100 refusals before a restart and 120 after look like a difference of 20 while describing two unrelated runs, and no comparison of the counters to themselves detects that (the second run may have passed the first). A pair of readings is admissible only when `ReadAt` strictly increases AND `StartedAt` is identical; otherwise discard the pair rather than subtract. `null` means the period is unknown — never read it as the year 1. Rendered with sub-second precision for the same reason `fetchRouteSummary.mode_selection.read_at` is: two reads inside one second are exactly what somebody watching a rollout produces
| `admission` | object | The per-neighbour §5 budget counters (admitted, refused for bytes, refused for frames, refused verifications) |
| `queue` | object | Current depth of the weighted class queue, per lane |
| `replay` | object | The base anti-replay cache: `Counters` (its lifetime counter set) and `Held` (records held right now, expired-but-retained included). This is the ONLY place the §5 fairness refusals surface — `RejectedNoisyPeer` and `EvictedNoisyPeer` say the cache refused or evicted the noisiest owner's record under pressure, `RejectedCapacity` that it was at its ceiling with nothing to reclaim, and `AbandonedReservations` that the watchdog reclaimed a pipeline branch which never reached commit or release (a non-zero value is a defect, not load). `Held` belongs beside them because a refusal reads differently against a full cache than against an empty one; the ceiling itself is `limits.Replay` |
| `reverse` | object | The reverse-state table: `Held` (open request records), `LocalSlots` (how many of the shared local-request slots are occupied — read against `limits.Reverse.PerUpstreamCap`) and `LocalRefusals` (per dtype, how many of THIS node's own requests that quota turned away). The table was absent from this summary entirely until the resource-measurement work, which made it the one component of the plane whose pressure could not be seen — and the only one whose overflow REFUSES instead of evicting. That distinction is why `LocalRefusals` is keyed by dtype: every locally originated exchange shares one bucket, so a busy subsystem can stop another from ever asking without exceeding a limit of its own, and a bare refusal count cannot name the victim. Transit refusals are deliberately NOT attributed this way — their dtype arrives from the wire, and a map keyed on it would let a stranger grow this node's memory one invented type name at a time; those are counted by `metrics.DropsByReason["reverse_slot_capped"]` instead |
| `limits` | object | The §5 numbers in force, so a reader never has to guess which build the counters came from |
| `handlers` | object | **What the type handlers did**, per registered dtype and mode: `by_dtype[<dtype>][<mode>]` with `calls`, `accepted`, `rejected`, `failed`, `panics`, `wall_ns`. One record per handler call on every plane (routed, request, response), taken after every gate — a frame dropped earlier is in `metrics.DropsByReason`, an unknown dtype only in `metrics.UnknownDType` (it never gets a key), and a transit frame only in `Forwarded`. `calls == accepted + rejected + failed` inside every reading; the unset handler outcome counts as `failed`; `panics` is the subset of `failed` the guard recovered from and is never added to the sum. **`wall_ns` is elapsed time, NOT CPU time**: nanoseconds from entering the handler to leaving it, including whatever it waited for (locks, disk, a channel). It is measured on Go's monotonic clock, so a wall-clock step (NTP) does not distort it, and on a panic it stops before the crash report is written, so the report's stack trace is not charged to the type. `Δwall_ns / Δcalls` is the mean call time. Every registered type has a row per declared mode from the start, so zero is a reading, not a missing key. **Relation to `metrics`** — the same calls cut by type, never summed with them: Σ `rejected` over all rows equals `metrics.DropsByReason["handler_rejected"]`, Σ `failed` equals `["handler_failed"]`, `accepted` of `routed` (and of `response`) equals that mode's `Delivered`, and `accepted` of `request` is at least `Delivered + Answered` of `request` (equal unless an answer was refused, whose drop reason other branches share). Session frames without a dtype are not covered. `started_at` / `read_at` follow the pair rule of `metrics.StartedAt`; `started_at` is the same instant |
| `local_senders` | object | **Every locally originated send, attributed to the subsystem that made it**: `by_sender[<sender>]` for `identity_resolver`, `presence_prober`, `identity_discovery`, `dm`, `dm_control`, `delivery_receipt`, `file_transfer`, `key_material` (requests of `RequestLayerKey`, `docs/protocol/layered-encryption.md` §17), plus `unattributed` (a call that named no sender — refused as `failed`, never charged to a real subsystem). First level is the outcome kind — `attempts == queued + no_route + failed + rejected` — and `rejected` splits by cause: `gate_refused` (an admission-gate verdict), `quota_capped` (the shared local request quota), `slot_busy` (the label already has a reverse record), `expired` (a routed frame whose send window had closed), `other_rejected` (a response the caller tried to originate, or the anti-replay cache refusing the frame's key) — `rejected == gate_refused + quota_capped + slot_busy + expired + other_rejected`. The identities hold exactly at rest; under live sends two fields may be one increment apart. **This is the isolation detector the shared quota needed**: the resolver and the presence prober both ask with `get_identity`, so `reverse.LocalRefusals` cannot say which of them filled the quota and which one it cut off — this block can. **Relation to other counters** — same events, other cuts, never summed: Σ `quota_capped` equals Σ `reverse.LocalRefusals` while the dtype map is under its 64-key cap; Σ `gate_refused` ≤ Σ `metrics.SendRefusals` (that one also counts transit refusals; equal on a node that carried none); `no_route` is in neither. "Queued" is not "delivered", and bytes are only in the transport totals. Transit has no sender and is not here. `started_at` / `read_at` follow the pair rule of `metrics.StartedAt` |
| `transport_selection` | object | Per list, `selected_peers` counts current identities without revealing them. `unconfirmed` counts support checks that failed, excluding passive diagnostics. `queued` counts handoffs, `fallback_no_route` and `fallback_rejected` count immediate switches, `failed` counts failed attempts without a second transport. |
| `file_transfer` | object | Local [file transfer](../protocol/file_transfer.md) counters since startup, without file IDs or peer identities. |

#### DM fallback to D4

`explainDatagramSupport` shows the current preference. To see why the
sender switched to D4, read `fetchDatagramSummary.transport_selection.dm`.
The following counters are omitted when zero.

| Counter | When it increments |
|---|---|
| `fallback_prepare` | Each time encoding or frame construction fails before submission, including the 64 KiB limit. |
| `fallback_no_receipt` | First D4 retry after a queued datagram received no receipt. |
| `fallback_uncertain` | First D4 retry after a datagram write with an unknown outcome. |

These are decisions to try D4. A lookup or write may still fail.
Further D4 retries of the same handoff do not increment the last two
counters. [Outbox recovery](../protocol/datagram.md) cannot identify
the previous transport, so it increments neither. For confirmed outcomes,
see [getDHTStats](routing.md).

For [encrypted receipts](../protocol/delivery.md), read
`handlers.by_dtype.delivery_receipt.routed` for inbound results and
`local_senders.by_sender.delivery_receipt` for outbound attempts.
In receive-only mode an ordinary acknowledgement does not increment the latter.

#### Reading the file counters

`outbound.file_command` and `outbound.file_transfer` count attempts by
action. Both can be `null` before the first send. With the default
`canary_peers = 0`, a datagram request can produce a D4 response.
`fallback_no_route` and `fallback_rejected` count switches to D4.
`retries`, `next_hop_changes` and `stalls` track retries of the same frame,
changes of next hop and stalled requests. `reachability_differences` counts
cases where D4 alone kept the combined probe positive.

`file_command` and `datagram` count incoming commands separately. The
manager reports `accepted`, `rejected` or `failed`. Decryption errors
are counted before dispatch in `decrypt_failed`. `untrusted` and
`class_mismatch` count datagram checks. `unknown_mapping_or_sender` and
`wrong_epoch` describe refusals across both transports.

For downloads started in this process, `first_chunk_ns` and `completion_ns`
sum elapsed nanoseconds from download start to the first accepted chunk
and final acknowledgement, respectively. Divide by `first_chunks` or
`completed` when nonzero. Each event belongs to the transport that carried it.

**Fields removed together with the durable half of the layer.** They are listed
because an old client may still look for them, and their absence is now
normative: `plane_ready`, `boot_generation`, `boot_generation_trusted`,
`quarantine`, `owed_profile_announcements`, `identity_publisher`,
`identity_publication_gap`, `identity_publication_converged`,
`identity_publication_unpublished`, and the `Stored` / `DuplicateNotified`
counters inside `metrics`. There is no recovery barrier, no boot generation, no
durable store and no profile registry behind them any more — the node does not
even create `datagram_boot.json` in its data directory.

### datagramReachable

Probe whether a datagram of a given type would find a first hop to the
destination right now.

```bash
corsa-cli datagramReachable <identity> <dtype>
```

| Argument | Required | Description |
|---|---|---|
| `identity` | yes | Destination peer Ed25519 fingerprint |
| `dtype` | **yes** | The datagram type. It decides the last-hop gate (§4.4, §6.1), and there is no "no particular type" to ask about — see the note below |

**There is no third argument.** `req_caps` used to be one, and both the argument
and the envelope field are gone: a path-wide capability requirement is what made
an old relay refuse a new endpoint protocol, and the only capability gate left is
the ROLE gate over `mesh_datagram_v1` / `mesh_datagram_transit_v1`, which reads
what the PEER advertises and nothing the frame carries.

Response:
```json
{
  "identity": "abc123...",
  "dtype": "push_identity",
  "reachable": false,
  "reason": "unsupported_dtype"
}
```

| Field | Type | Description |
|---|---|---|
| `reachable` | bool | Whether there is somebody to give the first hop to |
| `reason` | string | Present only when `reachable` is false. `no_route` — the routing table has nothing; `unsupported_dtype` — the destination is a live neighbour whose declared `dtypes` set omits this type (a node that declared no type omits every type); `missing_capability` — a candidate does not advertise one of the two ROLE capabilities of §6 |
| `missing_capability` | string | Present only with `reason: "missing_capability"`: the role capability the path was missing — `mesh_datagram_v1` or `mesh_datagram_transit_v1` |

**The two negatives are different facts, and that is why the reason is
published.** §6.1 makes a negative live answer about SUPPORT cancel a cached
`dtype` confirmation immediately — that is `unsupported_dtype`. A
destination that is merely off the routing table says nothing about support, and
acting on it would clear a good confirmation on every transient route loss.

**The guarantee is one-way.** `reachable: false` means a send performed at the
same moment over the same data would **not** have been queued — it would have
returned `no_route`, or a gate's `rejected`, the last-hop dtype gate included,
and `reason` names which of the two.
`reachable: true` promises nothing: the probe is TOCTOU by construction, the
route may disappear between the two calls, and no read-only interface can fix
that. It also proves nothing about the remote endpoint's support for the type
beyond what the last-hop gate can check for a direct peer.

The probe reads the **fresh** per-destination lookup, the same source a locally
originated send reads, so an action taken right after a route appears is not
answered with "unreachable" while the send would already work.

**`dtype` is mandatory, and the previous wording was wrong.** This page used to
call it optional and to say an absent one "exercises no last-hop gate". Nothing
implemented that reading: the query carries a `domain.DType`, an absent one is
the empty string, and the last-hop gate asks the destination's declared set
about that empty name — which is in no explicit set, so every
live neighbour answered `unsupported_dtype`. An operator was told a reachable
destination was unreachable, and told it with the one reason §6.1 makes
actionable.

Of the two honest fixes, only one is available at this boundary. Skipping the
gate for an explicitly unset type would need the LAYER to represent "no type" —
`datagram.ReachabilityQuery` carries a bare `domain.DType`, and whether a gate
applies is the layer's decision, not the RPC's. Until the layer exposes that
(an optional dtype on the query, or an exported "any type" sentinel the last-hop
gate honours), the command requires the type, which is also what the node's own
`DatagramReachable` has always documented.

#### The arguments must describe a datagram that can really be sent

Both diagnostics answer for **one concrete frame**, so the boundary accepts
exactly what the wire accepts and nothing more. The parsed arguments are
assembled into the routed frame a local send would put on the wire and handed to
the **same `Validate` that `RoutedFrameBuilder.Build` runs**; a frame that fails
it is answered with **400 Bad Request** carrying the wire's own refusal, instead
of a reachability verdict. A route reported for a frame that a real send drops
before the queue is not a diagnostic — it is a wrong answer with a next hop in
it.

What is left to refuse is the destination and the type: an identity that is not
40 lowercase hex or is the all-zero sentinel, a `dtype` outside
`[a-z0-9_]{1,64}`, and a `route_policy` that is neither `best` nor `explore`.

The fields neither command takes are filled with the values the **layer** fixes,
so the frame under validation is the one a send builds and not a lookalike:
`v`/`mode`/`ttl`/`max_ttl` are the origin constants of §2.1 and §4.1, `class` is
`control`, `src` and the auth block stand in for what the node's identity and key
supply, and `payload` is empty. The header has no optional field left to omit —
`req_caps` and `ext` are gone from the envelope — so the validated frame differs
from a real send only in the values the layer would have supplied.

### explainDatagramRoute

The ranked next-hop plan a real send would build — the datagram counterpart of
`explainFileRoute`.

```bash
corsa-cli explainDatagramRoute <identity> <dtype> [route_policy]
```

`dtype` is required for the same reason it is required on the probe: the plan is
built over the same gates.

`route_policy` is `best` (default) or `explore`; any other value is refused.
There is no `req_caps` argument, for the reason stated on the probe.

Response:
```json
{
  "route_policy": "best",
  "first_candidate_guaranteed": true,
  "candidates": [
    {
      "next_hop": "abc123...",
      "hops": 1,
      "protocol_version": 27,
      "connected_at": "2026-04-01T12:00:00Z",
      "uptime_seconds": 3600.5,
      "route_source": "direct",
      "discovery_plane": "mesh",
      "best": true
    }
  ]
}
```

| Field | Type | Description |
|---|---|---|
| `route_policy` | string | The policy the plan was built for |
| `first_candidate_guaranteed` | bool | `false` under `explore`: the rotation counter advances on a send, a read-only plan neither moves nor reserves it, and under concurrent sends of the same key "the next candidate" is not defined in advance. Only `best` promises that element 0 is what the send would try first |
| `candidates[].next_hop` | string | The neighbour the frame would be handed to |
| `candidates[].hops` | int | Distance to the destination; the direct session reports 1 |
| `candidates[].protocol_version` | int | The **normalized** ranking key: `min(reported, local)`. A peer claiming a higher version is capped rather than zeroed, so a staged rollout is not starved |
| `candidates[].connected_at` | string | When the chosen connection was established; omitted when unknown |
| `candidates[].uptime_seconds` | float | Derived from `connected_at`, clamped at zero so peer clock skew never renders as negative uptime |
| `candidates[].route_source` | string | **Trust axis**: how the route is proven — `direct`, `hop_ack`, `announcement` or `local`. Omitted together with `discovery_plane` when the resolver attributed nothing |
| `candidates[].discovery_plane` | string | **Plane axis**: which plane produced the route — `mesh` today, `overlay` once the structured overlay answers. It is not a trust rank and takes part in no ranking key |
| `candidates[].best` | bool | `true` only for index 0 |

The two attribution fields are **orthogonal and both rendered**. A hop found
through the overlay that turned out to be a live session reads
`"route_source": "direct"` together with `"discovery_plane": "overlay"`, and
neither fact is derivable from the other — which is the whole reason there are
two fields rather than one enum. They are omitted **together** when no resolver
attributed the route: an absent field is the honest rendering of "nobody said",
while filling in `mesh` would print a claim no plane ever made.

The metadata of each candidate describes **one concrete connection** — the one
the live send path would try first, outbound session preferred over inbound —
and comes from the same helper the send itself uses. It is never an aggregate
across a peer's sockets: ranking by the maximum version of one socket while the
bytes leave over another is a bug the file router already shipped once.

---

### Constructor-state observation

`getDatagramRuntimeState` (alias `get_datagram_runtime_state`) is a separate optional provider protected by actual socket loopback and mandatory RPC authentication. Missing providers are unavailable. Existing `fetchDatagramSummary`, reachability and route-plan behavior is unchanged.

The v1 object has exactly `version`, `identity`, `started_at`, `read_at`, `configured_enabled`, and `state`. State is `configured_off`, `initialized`, `initialization_failed`, or `unknown`. It describes the resolved request before construction and the actual constructor outcome, not Run readiness/health or a general configuration dump. Requested-on construction failure remains failure even though the effective flag is cleared to suppress advertisement. Default/uninitialized or contradictory state never becomes off. No paths, credentials, tokens or raw constructor errors are returned.

Sampling binds identity/start to an independently retained completed start receipt. Only configured-off with configured_enabled=false yields disabled without counters. Initialized requires complete diagnostics from the same incarnation; failure/unknown/old schema is unavailable. A raw enabled:false or HTTP503 alone is insufficient. ReadAt is diagnostic; same-incarnation immutable facts need no new age/skew rule. Existing lifecycle, ban freshness and strict counter gates remain mandatory. These observations do not admit a legacy comparison or resource measurement.

## Русский

Диагностические команды [слоя датаграмм](../protocol/datagram.md)
показывают состояние узла и доступность маршрутов без отправки пакетов.

На Android и Desktop откройте **Консоль** и введите `help`. Команды раздела
**Datagrams** работают без HTTP-сервера. Вводите их без `corsa-cli`.
Замените `<peer>` на идентификатор контакта из 40 символов.

```text
explainDatagramSupport <peer>
datagramReachable <peer> dm
fetchDatagramSummary
```

После переподключения проверьте отдельно поддержку у контакта и доступность
первого перехода. Эти команды не включают отправку. Для проверки в обе
стороны отправитель выбирает `dm` для получателя, а получатель выбирает
`delivery_receipt` для отправителя.

### setDatagramPeers

Для изменения списка через HTTP нужны локальное подключение и аутентификация.
Команда целиком заменяет один список в памяти. При каждом запуске все пять
списков пусты. Сам выбор контакта ничего не отправляет.

Синтаксис команды — `setDatagramPeers <dtype> <identity[,identity...]|off>`.
В JSON оба аргумента `dtype` и `peers` передаются строками. Идентификатор
состоит из 40 строчных шестнадцатеричных символов. Пропущенный, некорректный,
повторяющийся или собственный идентификатор отменяет всё изменение.
Для очистки одного списка передайте `off`.

```bash
corsa-cli setDatagramPeers dm_control "$PEER_ID"
corsa-cli setDatagramPeers dm_control off
corsa-cli setDatagramPeers dm_recovery "$PEER_ID"
corsa-cli setDatagramPeers dm_recovery off
corsa-cli setDatagramPeers dm "$PEER_ID"
corsa-cli setDatagramPeers dm off
```

| Список | Когда можно выбрать датаграмму |
|---|---|
| `file_transfer` | Файловые команды и ответы. Объявление файла остаётся обычным сообщением. |
| `delivery_receipt` | Первая отправка подписанной квитанции DM v1 при наличии проверенного ключа адресата в контактах. Привязанные к каналу ответы остаются в исходном потоке. |
| `dm_control` | Первая попытка удаления и ответ на датаграмму удаления. Реакции работают независимо. |
| `dm` | Личные сообщения DM v1 с обязательной подписанной квитанцией. По умолчанию работает D4. Квитанции выбираются отдельно. |
| `dm_recovery` | Первая отправка `decrypt_failed` и разрешённые уведомления `layer_rejected` в зашифрованных датаграммах `dm_control`. |

Каждый отправитель выбирает контакты отдельно. Получатель должен объявить тип
в подтверждённой прямой сессии или, если прямой связи нет, в своей проверенной
подписанной записи, подтверждённой владельцем менее 24 часов назад.
Удаление требует `dm_delete_v1`, уведомления требуют `dm_recovery_v1`.
`dm_recovery` обозначает только локальный список. Он не добавляет тип
на проводе и не даёт разрешения создавать уведомления.
Без подтверждения узел использует обычный транспорт. Номер протокола 33
и возможности посредника сами по себе ничего не подтверждают.

### explainDatagramSupport

`corsa-cli explainDatagramSupport "$PEER_ID"` показывает локальное решение
для одного удалённого контакта. Псевдоним команды — `explain_datagram_support`.
Доступ ограничен локальным интерфейсом, как у `setDatagramPeers`. Запрос
не обращается к сети, не обновляет подтверждения и не меняет счётчики.
Для проверки первого перехода используйте `datagramReachable`.

Ответ содержит `enabled` и по записи в `families` для каждого списка выше.
Например, в `families.dm` до включения отправки может быть такой результат.

```json
{"selected":false,"confirmed":true,"source":"direct_session","age_seconds":12,
 "fresh":true,"prefer_datagram":false,"fallback_reason":"not_selected"}
```

`selected` показывает локальный выбор, `confirmed` — подтверждённую поддержку
адресатом. `source` указывает источник (`direct_session`, `identity_record`
или `none`). `age_seconds` показывает возраст соединения или подтверждения
владельца с учётом времени сна устройства. Срок в 24 часа относится
к подтверждению записи владельцем. Если время неизвестно или некорректно,
возвращается null.
Актуальное отрицательное объявление тоже даёт `fresh=true`. `prefer_datagram`
учитывает выбор и подтверждение до проверки конкретного сообщения, ключей,
маршрута и состояния повтора.

При выборе датаграммы `fallback_reason` пуст. Иначе он содержит `disabled`,
`not_selected`, `session_unsupported`, `record_unsupported`, `unconfirmed`,
`invalidated`, `expired` или `future_proof`. Выбор транспорта не подтверждает
доставку сообщения. Для этого нужна проверенная квитанция.

### fetchDatagramSummary

Диагностика локальной плоскости: что решил конвейер, что сделал бюджет допуска
по соседям, что лежит во взвешенной классовой очереди, что отверг кэш
анти-реплея и на каких лимитах всё это работает.

```bash
corsa-cli fetchDatagramSummary
```

В ответе пятнадцать верхнеуровневых полей. Пример JSON приведён выше.
У старых сборок могут отсутствовать разделы `handlers`, `local_senders`,
`transport_selection` и `file_transfer`. Это означает, что измерений нет.

| Поле | Тип | Описание |
|---|---|---|
| `enabled` | bool | В успешном ответе всегда `true`; выключенная плоскость — это 503 |
| `endpoint` | bool | Объявляет ли узел `mesh_datagram_v1`. Поддерживаемые типы перечислены отдельно в `dtypes`. |
| `transit` | bool | Рекламирует ли узел `mesh_datagram_transit_v1` (только полные узлы). Независимо от `endpoint`: пересылать нечитаемый тип и есть работа транзита |
| `dtypes` | array | Типы, которые эта сборка обрабатывает как КОНЕЧНЫЙ УЗЕЛ, — значение поля `dtypes` в рукопожатии. Выводится из реестра, поэтому не может объявить тип, для которого нет обработчика; пусто здесь означает, что на провод уходит явный пустой массив `[]` (§6.1) |
| `registered_dtypes` | array | Типы, реально присутствующие в реестре. Всегда равно `dtypes`; пара публикуется, чтобы расхождение было видно сразу |
| `metrics` | object | Разбивка решений конвейера по режимам и причинам дропа. Всё, что слой отвергает, отвергается на проводе молча, поэтому это единственное место, где дроп вообще наблюдаем. Четыре причины приходят ИЗВНЕ конвейера и двигают только `DropsByReason`, но не `Observed`: `frame_too_large` — гейт `MaxFrameLine`, считается до парсера и держится отдельно от `malformed`, чтобы гейт отличался от отказа парсера; `plane_not_negotiated` — датаграмма, пришедшая по соединению, чьё рукопожатие не установило `mesh_datagram_v1`; она существует потому, что §2 делает такой отказ молчаливым НА ПРОВОДЕ, а не невидимым для оператора — без счётчика сосед вне плоскости, льющий кадры на скорости линка, неотличим от штатной нагрузки; `writer_refused` — кадр, который writer отверг УЖЕ ПОСЛЕ выдачи из классовой очереди: очередь такие кадры назад не кладёт, и без счётчика он исчезал бы изо всех публикуемых узлом чисел; `writer_panicked` — та же потеря, но writer не ответил, а УПАЛ; держится отдельно, потому что `writer_refused` — backpressure, растущий с нагрузкой, а любое ненулевое `writer_panicked` — дефект адаптера, к которому в логе уже лежит crash-report. `unproven_sender`, наоборот, приходит ИЗ конвейера и `Observed` двигает: слой не дал §7-хуку решать по имени, которое отправитель выбрал себе сам |
| `metrics.SendRefusals` | object | **Телеметрия раскатки capability**: отправки, которые ОТВЕРГЛИ гейты допуска планировщика маршрута (`docs/protocol/datagram.md` §4.4), с разбивкой по тому, какой гейт сработал — `missing_endpoint_capability` (пир не объявлял `mesh_datagram_v1`, для него этой плоскости не существует), `missing_transit_capability` (датаграммы понимает, но чужие кадры не носит), `unsupported_dtype` (сам получатель не реализует тип — факт про тип, а не про раскатку транспорта), `other` (отказ, который сборка не смогла атрибутировать; нужен, чтобы слоты складывались во все отказы, а гейт, добавленный позже, не исчезал). Нулевые слоты опускаются. **Единица — одна отвергнутая ОТПРАВКА, а не один отбракованный кандидат и не неудачная доставка:** отправка обходит несколько кандидатов и может отбраковать почти всех перед тем, как отдать кадр прошедшему, поэтому подсчёт по кандидатам заставил бы отказы следовать длине списка. Read-only план маршрута и проба достижимости приходят к тем же вердиктам по построению и НЕ считаются — иначе открытие диагностики поднимало бы число, ради которого её открыли. Известный пробел: на транзитной REQUEST-плоскости вердикт здесь считается, но причина дропа остаётся `no_candidates`, потому что у транзитного кадра на этой плоскости ровно один тихий исход
| `metrics.StartedAt` / `metrics.ReadAt` | string\|null | Период, который описывают ВСЕ счётчики этого объекта: когда этот набор начал накапливать и когда его прочитали. **Оба нужны, чтобы сравнить два замера.** `ReadAt` даёт скорости знаменатель; `StartedAt` говорит, относятся ли замеры к одному запуску — счётчики накопительные и живут в памяти, поэтому 100 отказов до рестарта и 120 после выглядят как разность 20, описывая при этом два несвязанных запуска, и никакое сравнение счётчиков с самими собой этого не обнаружит (второй запуск мог обогнать первый). Пара замеров допустима, только если `ReadAt` строго растёт И `StartedAt` совпадает; иначе пару отбрасывают, а не вычитают. `null` означает, что период неизвестен, — читать это как первый год нельзя. Отдаётся с долями секунды по той же причине, что и `fetchRouteSummary.mode_selection.read_at`: два чтения внутри одной секунды — ровно то, что производит внимательное наблюдение за раскаткой
| `admission` | object | Счётчики бюджета §5 по соседям (допущено, отказано по байтам, по кадрам, по проверкам подписи) |
| `queue` | object | Текущая глубина взвешенной классовой очереди по полосам |
| `replay` | object | Базовый кэш анти-реплея: `Counters` (счётчики за всё время жизни) и `Held` (сколько записей он держит прямо сейчас, включая истёкшие, но ещё удерживаемые). Это ЕДИНСТВЕННОЕ место, где видны отказы честности §5: `RejectedNoisyPeer` и `EvictedNoisyPeer` означают, что под давлением кэш отверг или вытеснил запись самого шумного владельца, `RejectedCapacity` — что он упёрся в потолок и освобождать было нечего, а `AbandonedReservations` — что сторож забрал ветку конвейера, не дошедшую ни до commit, ни до release (ненулевое значение здесь — дефект, а не нагрузка). `Held` стоит рядом потому, что отказ читается по-разному при полном и при пустом кэше; сам потолок — в `limits.Replay` |
| `reverse` | object | Таблица reverse-состояния: `Held` (открытые записи запросов), `LocalSlots` (сколько общих слотов локальных запросов занято — читать против `limits.Reverse.PerUpstreamCap`) и `LocalRefusals` (по dtype: скольким СОБСТВЕННЫМ запросам этого узла квота отказала). До работ по измерению ресурсов таблицы в этой сводке не было вовсе — она была единственным компонентом плоскости, чьё давление не видно, и единственным, чьё переполнение ОТКАЗЫВАЕТ, а не вытесняет. Из-за этого `LocalRefusals` и разложена по dtype: все локальные обмены делят один бакет, поэтому активная подсистема способна лишить другую возможности спросить, не превысив ни одного собственного лимита, а голый счётчик отказов не назовёт жертву. Транзитные отказы намеренно НЕ атрибутируются так же: их dtype приходит с провода, и карта с таким ключом позволила бы постороннему растить память узла по одному выдуманному имени за раз — они считаются через `metrics.DropsByReason["reverse_slot_capped"]` |
| `limits` | object | Действующие числа §5 — чтобы читателю не приходилось угадывать, из какой сборки счётчики |
| `handlers` | object | **Что сделали обработчики типов**, по зарегистрированному dtype и режиму: `by_dtype[<dtype>][<mode>]` с полями `calls`, `accepted`, `rejected`, `failed`, `panics`, `wall_ns`. Одна запись на вызов обработчика на любой плоскости (routed, request, response), после всех гейтов — кадр, отброшенный раньше, лежит в `metrics.DropsByReason`, неизвестный dtype — только в `metrics.UnknownDType` (ключа он не получает), транзитный кадр — только в `Forwarded`. `calls == accepted + rejected + failed` в каждом замере; неустановленный исход обработчика считается `failed`; `panics` — подмножество `failed`, перехваченное защитой, и в сумму не входит. **`wall_ns` — прошедшее время, а НЕ CPU**: наносекунды от входа в обработчик до выхода, включая всё, чего он ждал (блокировки, диск, канал). Измеряется по монотонным часам Go, поэтому шаг настенных часов (NTP) его не искажает, а при панике отсчёт останавливается до записи crash-report, и стек трейс отчёта типу не приписывается. `Δwall_ns / Δcalls` — среднее время вызова. У каждого зарегистрированного типа строка на каждый объявленный режим есть с самого начала, поэтому ноль — это замер, а не отсутствующий ключ. **Связь с `metrics`** — те же вызовы в разрезе по типу, с ними не складываются: Σ `rejected` по всем строкам равна `metrics.DropsByReason["handler_rejected"]`, Σ `failed` — `["handler_failed"]`, `accepted` режима `routed` (и `response`) равен `Delivered` этого режима, а `accepted` режима `request` не меньше `Delivered + Answered` режима `request` (равен, если ни один ответ не был отвергнут — его причина дропа общая с другими ветками). Сессионные кадры без dtype не покрываются. `started_at` / `read_at` — по правилу пары `metrics.StartedAt`; `started_at` — тот же момент |
| `local_senders` | object | **Каждая локально созданная отправка, приписанная подсистеме, которая её сделала**: `by_sender[<sender>]` для `identity_resolver`, `presence_prober`, `identity_discovery`, `dm`, `dm_control`, `delivery_receipt`, `file_transfer`, `key_material` (запросы `RequestLayerKey`, `docs/protocol/layered-encryption.md` §17) и строка `unattributed` (вызов без отправителя — отвергается как `failed` и никогда не приписывается реальной подсистеме). Первый уровень — вид исхода: `attempts == queued + no_route + failed + rejected`; `rejected` раскладывается по причине: `gate_refused` (вердикт гейта допуска), `quota_capped` (общая квота локальных запросов), `slot_busy` (у метки уже есть reverse-запись), `expired` (routed-кадр, у которого окно отправки уже закрылось), `other_rejected` (ответ, который вызывающий пытался создать сам, или отказ кэша анти-реплея по ключу кадра) — `rejected == gate_refused + quota_capped + slot_busy + expired + other_rejected`. Тождества точны в покое; под живыми отправками два поля могут разойтись на один инкремент. **Это детектор изоляции, которого не хватало общей квоте**: резолвер и prober присутствия спрашивают одним и тем же `get_identity`, поэтому `reverse.LocalRefusals` не скажет, кто из них забил квоту и кого она отрезала, — этот блок скажет. **Связь с другими счётчиками** — те же события в других разрезах, не складываются: Σ `quota_capped` равна Σ `reverse.LocalRefusals`, пока карта dtype не упёрлась в предел 64 ключей; Σ `gate_refused` ≤ Σ `metrics.SendRefusals` (там же и транзитные отказы; равенство — на узле без транзита); `no_route` нет ни там, ни там. «Поставлено в очередь» ≠ «доставлено», а байты есть только в транспортных итогах. У транзита отправителя нет, и здесь его нет. `started_at` / `read_at` — по правилу пары `metrics.StartedAt` |
| `transport_selection` | object | По каждому списку `selected_peers` показывает число адресатов без их ID. `unconfirmed` считает проверки без подтверждения поддержки, без пассивных диагностических запросов. `queued` означает постановку в очередь, `fallback_no_route` и `fallback_rejected` считают переходы на обычный путь, `failed` — ошибки без немедленной второй отправки. |
| `file_transfer` | object | Локальные счётчики [передачи файлов](../protocol/file_transfer.md) с момента запуска без идентификаторов файлов и контактов. |

#### Переход на D4 для личных сообщений

`explainDatagramSupport` показывает текущий выбор транспорта. Причины
перехода на D4 видны в `transport_selection.dm` команды `fetchDatagramSummary`.
Эти поля появляются при ненулевом значении.

| Счётчик | Когда увеличивается |
|---|---|
| `fallback_prepare` | При каждой ошибке кодирования или сборки кадра до передачи в очередь, включая превышение лимита 64 КиБ. |
| `fallback_no_receipt` | При первом повторе через D4, если после постановки датаграммы в очередь не пришла квитанция. |
| `fallback_uncertain` | При первом повторе через D4 после записи датаграммы с неизвестным результатом. |

Счётчики фиксируют решение попробовать D4. Поиск или запись ещё могут
завершиться ошибкой. Дальнейшие повторы через D4 не увеличивают два последних
счётчика. При [восстановлении очереди](../protocol/datagram.md) предыдущее
соединение и канал неизвестны, поэтому эти повторы тоже исключены.
Подтверждённые доставки показывает [getDHTStats](routing.md).

Для [зашифрованных квитанций](../protocol/delivery.md) результаты приёма
показаны в `handlers.by_dtype.delivery_receipt.routed`, а попытки отправки
в `local_senders.by_sender.delivery_receipt`. В режиме приёма обычный ответ
на `seen` не увеличивает счётчик отправленных датаграмм.

#### Как читать счётчики файлов

`outbound.file_command` и `outbound.file_transfer` считают попытки отправки
по командам. До первой попытки обе карты могут быть `null`. При штатном
`canary_peers = 0` узел может принять запрос датаграммой и ответить по D4.
`fallback_no_route` и `fallback_rejected` считают переходы на D4.
`retries`, `next_hop_changes` и `stalls` показывают повторы одного кадра,
смену следующего узла и зависшие запросы. `reachability_differences`
растёт, когда только D4 позволил считать контакт достижимым.

`file_command` и `datagram` раздельно считают входящие команды.
Менеджер возвращает `accepted`, `rejected` или `failed`. Ошибки
расшифровки учитываются до передачи менеджеру в `decrypt_failed`.
`untrusted` и `class_mismatch` относятся к датаграммам. Причины отказов
`unknown_mapping_or_sender` и `wrong_epoch` общие для обоих транспортов.

Для загрузок, запущенных в этом процессе, `first_chunk_ns` и
`completion_ns` суммируют время в наносекундах от начала загрузки до
первого принятого чанка и до итогового подтверждения соответственно.
Для среднего разделите сумму на `first_chunks` или `completed`, если
счётчик положительный. Событие относится к транспорту, которым оно пришло.

**Поля, снятые вместе с durable-половиной слоя.** Они перечислены потому, что
старый клиент может их ещё искать, и их отсутствие теперь нормативно:
`plane_ready`, `boot_generation`, `boot_generation_trusted`, `quarantine`,
`owed_profile_announcements`, `identity_publisher`, `identity_publication_gap`,
`identity_publication_converged`, `identity_publication_unpublished`, а также
счётчики `Stored` и `DuplicateNotified` внутри `metrics`. За ними больше не стоит
ни барьера восстановления, ни boot-поколения, ни durable-хранилища, ни реестра
профилей — узел даже не создаёт `datagram_boot.json` в data-dir.

### datagramReachable

Проба: найдётся ли прямо сейчас первый хоп для датаграммы указанного типа к
адресату.

```bash
corsa-cli datagramReachable <identity> <dtype>
```

| Аргумент | Обязателен | Описание |
|---|---|---|
| `identity` | да | Ed25519-отпечаток узла-адресата |
| `dtype` | **да** | Тип датаграммы. Он решает last-hop-гейт (§4.4, §6.1), и спрашивать «без конкретного типа» не о чем — см. замечание ниже |

**Третьего аргумента нет.** Им был `req_caps`, и ушли и аргумент, и поле
конверта: требование возможностей ко всему пути — ровно то, из-за чего старый
релей отказывал новому протоколу конечных узлов, а единственный оставшийся гейт
по возможностям — РОЛЕВОЙ, по `mesh_datagram_v1` / `mesh_datagram_transit_v1`, и
он читает то, что рекламирует ПИР, а не то, что несёт кадр.

| Поле ответа | Тип | Описание |
|---|---|---|
| `reachable` | bool | Есть ли кому отдать первый хоп |
| `reason` | string | Присутствует только при `reachable: false`. `no_route` — в таблице маршрутов ничего нет; `unsupported_dtype` — адресат живой сосед, но в его объявленном наборе `dtypes` этого типа нет (узел, не объявивший ни одного типа, не поддерживает ни один); `missing_capability` — кандидат не рекламирует одну из двух РОЛЕВЫХ возможностей §6 |
| `missing_capability` | string | Только при `reason: "missing_capability"`: ролевая возможность, которой не хватило пути, — `mesh_datagram_v1` либо `mesh_datagram_transit_v1` |

**Два отрицания — разные факты, поэтому причина публикуется.** §6.1 требует,
чтобы отрицательный live-ответ о ПОДДЕРЖКЕ немедленно отменял кэшированное
подтверждение `dtype` — это `unsupported_dtype`. Адресат, которого
просто нет в таблице маршрутов, о поддержке не говорит ничего, и реакция на него
стирала бы хорошее подтверждение при каждом дребезге маршрута.

**Гарантия односторонняя.** `reachable: false` означает, что отправка,
выполненная в тот же момент над теми же данными, **не была бы поставлена** —
вернула бы `no_route` либо `rejected` гейта, включая last-hop-гейт по типу, и
`reason` называет, какой именно из двух.
`reachable: true` не обещает ничего: проба — TOCTOU по построению, маршрут
может исчезнуть между двумя вызовами, и никакой read-only интерфейс этого не
устранит. Поддержку типа удалённым адресатом она тоже не доказывает — сверх
того, что для прямого пира даёт last-hop-гейт.

Проба читает **свежий** per-destination lookup — тот же источник, что и
локально созданная отправка, — поэтому действие пользователя сразу после
появления маршрута не получает «недостижим», когда отправка уже сработала бы.

**`dtype` обязателен, и прежняя формулировка была неверна.** Эта страница
называла его необязательным и утверждала, что при отсутствии last-hop-гейт «не
срабатывает». Ничто этого не реализовывало: запрос несёт `domain.DType`,
отсутствие — это пустая строка, а last-hop-гейт спрашивает объявленный набор
адресата про это пустое имя, которого нет ни в одном объявленном списке, —
поэтому любой живой сосед отвечал `unsupported_dtype`. Оператор получал
«недостижим» на достижимом пире, причём с той самой причиной, на которую §6.1
предписывает реагировать.

Из двух честных решений на этой границе доступно только одно. Пропуск гейта для
явно незаданного типа требует, чтобы «тип не задан» умел выражать САМ СЛОЙ:
`datagram.ReachabilityQuery` несёт голый `domain.DType`, и решение о
применимости гейта принадлежит слою, а не RPC. Пока слой этого не предоставил
(опциональный dtype в запросе либо экспортированный «любой тип», который
уважает last-hop-гейт), команда требует тип — ровно как всегда и было записано
в документации самого `DatagramReachable` на узле.

#### Аргументы обязаны описывать датаграмму, которую реально можно отправить

Обе диагностики отвечают про **один конкретный кадр**, поэтому граница
принимает ровно то, что принимает провод, и ничего сверх. Разобранные аргументы
собираются в тот routed-кадр, который положила бы на провод локальная отправка,
и передаются в **тот же `Validate`, который выполняет `RoutedFrameBuilder.Build`**;
кадр, его не прошедший, получает **400 Bad Request** с собственным отказом
провода внутри, а не вердикт о достижимости. Маршрут, сообщённый для кадра, который
реальная отправка отбросит ещё до очереди, — это не диагностика, а неправильный
ответ со следующим хопом внутри.

Отвергать здесь осталось адресата и тип: identity, не являющуюся 40 hex в нижнем
регистре или равную нулевому sentinel, `dtype` вне `[a-z0-9_]{1,64}` и
`route_policy`, не равную ни `best`, ни `explore`.

Поля, которых обе команды не принимают, заполняются теми значениями, которые
фиксирует **слой**, — чтобы под проверкой был кадр реальной отправки, а не
похожий на него: `v`/`mode`/`ttl`/`max_ttl` — константы origin из §2.1 и §4.1,
`class` — `control`, `src` и блок auth подставлены вместо того, что даёт
идентичность и ключ узла, `payload` пуст. Опускать в заголовке больше нечего —
`req_caps` и `ext` из конверта убраны, — поэтому проверяемый кадр отличается от
реальной отправки только теми значениями, которые подставил бы слой.

### explainDatagramRoute

Ранжированный план следующих хопов, который построила бы реальная отправка, —
датаграммный аналог `explainFileRoute`.

```bash
corsa-cli explainDatagramRoute <identity> <dtype> [route_policy]
```

`dtype` обязателен по той же причине, что и в пробе: план строится теми же
гейтами.

`route_policy` — `best` (по умолчанию) или `explore`; любое другое значение
отклоняется. Аргумента `req_caps` нет — по причине, названной в пробе.

| Поле | Тип | Описание |
|---|---|---|
| `route_policy` | string | Политика, под которую построен план |
| `first_candidate_guaranteed` | bool | `false` при `explore`: счётчик ротации двигается на ОТПРАВКЕ, read-only план его не трогает и не резервирует, а при конкурентных отправках одного ключа «следующий кандидат» вообще не определён заранее. Только `best` обещает, что элемент 0 — это то, что отправка попробует первым |
| `candidates[].next_hop` | string | Сосед, которому был бы передан кадр |
| `candidates[].hops` | int | Расстояние до адресата; прямая сессия отдаёт 1 |
| `candidates[].protocol_version` | int | **Нормализованный** ключ ранжирования: `min(reported, local)`. Пир, заявивший версию выше локальной, клампится, а не обнуляется, — иначе staged rollout голодал бы |
| `candidates[].connected_at` | string | Момент установления выбранного соединения; опускается, если неизвестен |
| `candidates[].uptime_seconds` | float | Производное от `connected_at`, зажатое снизу нулём, чтобы перекос часов пира не давал отрицательный аптайм |
| `candidates[].route_source` | string | **Ось доверия**: чем маршрут подтверждён — `direct`, `hop_ack`, `announcement` или `local`. Опускается вместе с `discovery_plane`, если резолвер не проставил атрибуцию |
| `candidates[].discovery_plane` | string | **Ось плоскости**: какая плоскость дала маршрут — сегодня `mesh`, `overlay` после появления структурного оверлея. Рангом доверия НЕ является и ни в один ключ ранжирования не входит |
| `candidates[].best` | bool | `true` только для индекса 0 |

Две оси атрибуции **ортогональны и рендерятся обе**. Хоп, найденный через
оверлей и оказавшийся живой сессией, отдаёт `"route_source": "direct"` вместе с
`"discovery_plane": "overlay"`, и ни один из фактов не выводится из другого —
ровно поэтому полей два, а не одно перечисление. Опускаются они **вместе**,
если атрибуцию не проставил никто: отсутствие поля — честный рендер «никто не
сказал», тогда как подставленный `mesh` был бы утверждением, которого ни одна
плоскость не делала.

Метаданные каждого кандидата описывают **одно конкретное соединение** — то,
которое живой путь отправки попробует первым (outbound-сессия приоритетнее
inbound), — и берутся из того же хелпера, которым пользуется сама отправка.
Это никогда не агрегат по всем сокетам пира: ранжирование по максимальной
версии с одного сокета, когда байты уходят по другому, — баг, который файловый
роутер уже однажды выпустил.

### Наблюдение constructor state

`getDatagramRuntimeState` (alias `get_datagram_runtime_state`) — отдельный optional provider с обязательными RPC auth и loopback реального сокета. Отсутствующий provider означает unavailable. Поведение существующих summary/reachability/route-plan не меняется.

Объект v1 содержит ровно `version`, `identity`, `started_at`, `read_at`, `configured_enabled`, `state`. State: `configured_off`, `initialized`, `initialization_failed` или `unknown`. Это resolved request до конструирования и результат реального конструктора, не Run readiness/health и не общий config dump. Requested-on failure остаётся failure, хотя effective flag очищается для подавления advertisement. Default/uninitialized и противоречия не становятся off. Пути, credentials, tokens и сырые ошибки конструктора не возвращаются.

Sampling связывает identity/start с независимо сохранённым завершённым start receipt. Только configured-off с configured_enabled=false даёт disabled без счётчиков. Initialized требует полных diagnostics той же incarnation; failure/unknown/старый schema означает unavailable. Сырого enabled:false или HTTP503 недостаточно. ReadAt диагностический: immutable facts той же incarnation не требуют нового age/skew правила. Существующие lifecycle, ban freshness и строгие counter gates обязательны. Это не допуск legacy-сравнения или ресурсных измерений.
