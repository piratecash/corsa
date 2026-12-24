# Identity records and on-demand identity lookup

## English

### Protocol 33 on mainnet

Local `xor` and `light` lookups use [D4](overlay_find_node.md) for a live identity record
and its layer key. If FIND_NODE times out, the resolver can use the existing
`get_identity` and `key_material` datagrams within the remaining time. It checks
the signed record, box key binding, advertised layer key and pin on both paths.
D4 key retrieval alone does not establish a contact relationship.

The native v2 record signs the body once under `corsa-mainnet` with the
`corsa-identity-record-v2` tag. Only v2 records are accepted on mainnet.
On first upgrade the node saves a `.pre-v33` copy of its old trust file,
preserves verified local contacts and advances the self sequence. Reading
earlier records from disk still checks both signatures if `mainnet_sig`
is present. A stored generation 1 key cannot authorize a new send.

### 1. Purpose and scope

This document is the normative specification of the **signed identity
record** — the self-certifying artifact through which a node publishes its
own key material — and of the discovery protocol built on top of the
datagram transport plane (`docs/protocol/datagram.md`).

Status of this revision: the record format, its verification, its merge
contract, its storage, the identity backup and the discovery datagram types
(`get_identity`, `post_identity`, `push_identity`, §6) are **implemented**.

This document states only the contract.

### 2. The signed record

A record is a **self-record only**: created and signed by the owner of the
identity. No other node can manufacture one — it lacks the private key,
hence the signature, the `issued_at` and the `seq`. Legacy key triples
(hello/welcome handshakes, v27 DM envelopes, `fetch_contacts`) never enter
record storage; they keep feeding the contact plane as before. Both planes
meet in the DM send path, not in the stores.

Protocol 33 uses this envelope on the wire and on disk. A contact link carries only the key triple.

```json
{
  "v": 2,
  "body": "base64url(body_bytes)",
  "sig": "base64url(ed25519(sk_owner, DOMAIN || body_bytes))"
}
```

`body_bytes` are the bytes of a JSON object, signed and transferred **as
is**; re-serialisation is forbidden anywhere on the path:

```json
{
  "address": "ab12…40hex",
  "pubkey": "base64 ed25519",
  "dm": true,
  "boxkey": "base64 x25519",
  "boxsig": "base64url sig(pubkey → boxkey binding)",
  "dtypes": ["get_identity", "post_identity"],
  "min_session": 2,
  "issued_at": 1780000000,
  "seq": 3,
  "layer_keys": [{"kind": 1, "gen": 2, "kid": "<43 chars base64url>"}]
}
```

Rules:

- **The signature covers the body bytes verbatim.** No JSON canonicalisation
  exists or is needed: what is signed is what travels. This is the whole
  "new fields without a network upgrade" mechanism — a node stores and
  forwards `body` without understanding new fields, and the signature stays
  valid.
- **Domain separation:**
  `DOMAIN = "corsa-identity-record-v2" || 0x00 || uint16be(len(network_id)) || network_id(UTF-8)`.
  The signature binds a record to one protocol network; the same triple on
  another network verifies as a different statement and fails.
- **DM opt-out:** `dm: false` means the box fields are ABSENT. Their
  presence alongside `dm: false` invalidates the record; their absence
  alongside `dm: true` (or an absent `dm`) does too.
- **`dtypes` is an optional list of names.** It declares the datagram types the
  owner handles (`docs/protocol/datagram.md` §6.1, mechanism 2). An absent
  field declares **no type** — exactly like an explicitly empty array, which
  additionally states "envelope yes, handlers no". There is no implied
  baseline. Wire contract: order insignificant, duplicates collapse, names
  `[a-z0-9_]` ≤ 64 chars, at most **8** elements counted before
  deduplication; a bounds breach drops the FIELD to its absent value, never
  the record. The handshake declaration always beats the record's. The owner
  never issues a record that breaks these bounds: a list of more than 8 names
  is an explicit error at issue time, because every receiver would read it as
  declaring no type at all.
  The `dm` entry in `dtypes` together with `dm=true` declares receipt of
  [direct message datagrams](datagram.md). The boolean alone does not.
  A sender needs current proof and an explicit [local selection](../rpc/datagram.md).
  The `delivery_receipt` type declares support for receiving [encrypted
  receipts](delivery.md). It leaves the normal outgoing transport unchanged.
  The registered `file_transfer` type declares that the owner accepts signed
  routed file commands. It does not change how the owner initiates transfers.
  Neither the protocol version nor `file_transfer_v1` implies this type.
- **`dm_delete_v1`** is an optional boolean. Only literal `true` with `dm=true`
  and `dm_control` in `dtypes` declares support for both [deletion commands
  and their replies](../dm-commands.md). A live session takes precedence and
  must itself declare the capability and the type. The flag is unnecessary for reactions.
- **`dm_recovery_v1`** declares encrypted `decrypt_failed` and `layer_rejected`
  support only with literal `true`, `dm=true` and `dm_control` in `dtypes`.
  This optional field is independent of `dm_delete_v1`. A changed declaration
  requires a new `seq`. [Send selection](datagram.md) requires live proof
  or a record confirmed by its owner less than 24 hours ago.
- **`min_session` is optional:** the lowest session version the owner
  accepts — `1` the legacy session, `2` the secure session v2
  ([session_v2.md](session_v2.md), "The minimum session version in the
  record"). An absent field states nothing, which is not the same as `1`;
  neither of them, however, is a permission to downgrade: a record that
  states `1`, or no longer states the field, removes no pin and no endpoint
  binding — protection once earned is never lowered by a record. A
  present field must be an integer from 1 to 255, or the record is malformed
  — it is the owner's signed word, and reading a broken one as "no
  statement" would quietly drop a downgrade guard; a version above the ones
  a build speaks is kept as stated. The owner never issues a value outside
  that range.
- **`layer_keys` is optional:** the layer keys the owner announces for the
  outer layer of a layered DM (`docs/protocol/layered-encryption.md` §17):
  `[{"kind": 1, "gen": 2, "kid": "<43 chars base64url>"}]`. An element names
  a key, it does not carry it: `kid` is SHA-256 of the encapsulation key,
  which a sender fetches with the `key_material` datagram and accepts only
  when it hashes to this `kid`. The field is signed like every body field
  and is read element by element; it never fails the record, but every
  outcome is explicit — "no keys" and "damaged" are different states,
  because the first lets a sender use the classic layer and the second does
  not:
  - absent — the owner announces no layer key: a record with `dm: false`, or
    one issued by a build that does not publish;
  - more than **512 B**, not a list, or an element whose `kind` is not an
    integer 0..255 — the whole field is damaged;
  - an element of a kind that announces no key here (the classic `kind 0`,
    a kind this build does not know) is skipped, so a newer owner may list
    kinds an older reader ignores;
  - an element of a known kind with a missing or invalid `gen` or `kid`, or
    a second element with the same `kind` and `gen`, damages that kind;
  - a `gen` above the newest one the build supports is kept and listed, the
    reader picks the newest supported one;
  - unknown fields inside an element are ignored; duplicate JSON keys
    inside an element reject the record like anywhere in the body.

  **This build issues the field** in every own record with `dm: true`: one
  element for its ML-KEM-768 key of generation 2 (`layered-encryption.md`
  §17, "Publication", for the condition and for rollback). It never issues an
  element a reader would count as damage.
- **Parsing:** duplicate JSON keys are a reject at every level (envelope and
  body). Unknown fields are ignored and their bytes preserved; the payload
  is never rebuilt.
- **Size caps, checked before everything else:** `body_bytes` ≤ **2048 B**
  (the authoritative budget — per-element maxima do not guarantee the total
  fits), the whole `{v, body, sig}` object ≤ **2900 B**.
- **Verification order:** caps → `pubkey` inside the body is an acceptable
  signing key (`docs/encryption.md`; a refusal is silent and costs the
  forwarder nothing) → `sig` against that `pubkey`
  → address is the fingerprint of `pubkey` → dm branch (box binding checked
  iff `dm` is true) → `address` equals the identity the caller expected
  (the lookup `dst`, the authenticated session identity of a push, the
  address from a `corsa:` link). The expected identity is mandatory: a
  record verified "against nobody" could occupy any slot.
- Format is JSON; the whole wire already is.

Nesting levels of the discovery plane (names differ on purpose, so no two
levels share a "payload" or a "v"):

```mermaid
flowchart TB
    D["datagram { type, v, mode, class, src, dst, ttl,\nroute_policy, dtype, payload, auth? }"]
    P["discovery-payload { v, … }  — schema per dtype"]
    R["record { v, body, sig }  — the signed envelope"]
    B["record-body { address, pubkey, dm, boxkey, boxsig,\ndtypes?, min_session?, layer_keys?, issued_at, seq }"]
    D -->|"payload = base64url(…)"| P
    P -->|"record"| R
    R -->|"body = base64url(…)"| B
```

Four nesting levels of the discovery plane; transit reads only the outermost one

### 3. Seq and merging

`seq` is a pure monotonic counter, incremented on every change of the
record. Time lives only in `issued_at` and takes no part in merging.
Seq 0 is reserved for "no record stored"; the first issued record carries
seq 1.

Merge contract (identical for every store):

| incoming vs stored | outcome | effect |
|---|---|---|
| no stored record | `inserted` | store |
| higher seq | `replaced` | store supersedes |
| lower seq | `stale` | silent no-op (legal reorder) |
| equal seq, identical body bytes | `duplicate` | silent no-op |
| equal seq, different body bytes | `conflict` | keep stored, log; owner must issue a new seq |

Seq issuance is atomic and strictly ordered: **reserve seq → persist the
record atomically → only then publish**. A crash between publish and
persist would otherwise resurrect a different body under an already-seen
seq — a false conflict at every receiver.

Clock skew is never a reject: `issued_at` from the future is logged and the
record accepted — merging is by seq, and refusing would only cut off an
honest node with a wrong clock.

### 4. Who holds records

Transit holds nothing — it never opens the payload. Records live at three
kinds of nodes:

- **The owner** — the self-record, built at start, persistent seq. It is
  re-issued (seq+1) whenever the running build would state something
  different — a binary upgrade **or rollback** included:
  - key material (`pubkey`, `boxkey`, `boxsig`);
  - dm policy;
  - the declared `dtypes` set;
  - `min_session`;
  - the `layer_keys` statement: its presence and, when declared, the listed
    keys and the damaged kinds. This build announces its key of generation
    2 whenever the record has `dm: true`, so a stored own record without
    the field, with another kid or with a damaged field is re-issued with
    the build's own; a build that does not publish — the one a node is
    rolled back to — re-issues a record that carries the field without it.

  An unchanged build re-uses the stored record with no seq churn. The owner is the ONLY node entitled to
  answer a `get_identity` addressed to it.
- **Direct peers of the owner (session memory)** — via the initial
  `push_identity` of a session (next stage); for their own use only.
- **The interlocutor (disk)** — verified records of identities the node
  talks to: a trust-store category, keyed `(network_id, address)`, survives
  restart. The composite key is what keeps a record from another network
  out of the slot.

Disk storage is the trust store file (`trust-<port>.json`, schema version
2): record rows carry the `{v, body, sig}` triple verbatim plus the key
halves. A record accepted with a higher seq is also the **seq-gated
replacement** path for pinned contact keys: the owner's own signed word may
change what TOFU refuses to, and it clears the address's conflict marker.
A keyless (`dm: false`) record empties the contact's box fields. Deleting a
contact deletes its records. A legacy contacts-only file migrates in place
on first save; a torn record row is skipped with a log, never fatal.

Only the owner's and the interlocutors' records are on disk. A record of
anybody else — a session peer's initial push, a lookup answer for a target
that is not a contact — is the session-memory class and lives in a
memory-only cache under a fixed budget: 4 096 records, 4 MiB priced at the
structural size plus the signed bytes and key strings each entry holds,
24 h from acceptance, oldest accepted evicted first. It never touches the
disk, so a stream of never-seen identities costs bounded memory and no
I/O — an earlier build persisted every one of them, and a relay carried
the records of every peer it had ever held.

Neither the TTL nor the budget may drop the record of an identity the node
is **currently talking to or asking about**: the records of identities
with a live session, and of the targets of open lookups, are held against
both. That set is the cache's correctness boundary rather than a
performance choice — the record IS the seq floor, and a floor that
disappears under a live peer would let that peer's own earlier record, the
predecessor of a revocation, merge as `inserted` and bring a withdrawn box
key back. A plain lookup cannot supply the floor itself: `min_seq` starts
at zero and only recovery flows raise it, so while an answer is awaited
the cached record is what the answer is checked against.

The set is maintained by the **events themselves**, not sampled: the hold
is taken inside the very step that makes the session or the lookup real —
the same critical section that counts the session, the same one that opens
the resolution — and released by its counterpart. It has to be, because a
periodically sampled set is stale exactly where it matters: a session that
comes up between two samples would be unprotected for the rest of the
interval, its own `push_identity` arrives within milliseconds of the
session, and a single unrelated import into a full cache in that window
takes the floor away. Holds are counted, because the two sources overlap
and outlive each other independently — a peer may hold several sessions,
and a lookup for the same address can still be open when the last of them
closes. The maintenance pass recomputes the holds from the live sources
and replaces them, so a hold whose release was missed, or a release that
ran twice, survives at most one pass.

An eviction does not consult the set and then delete — it deletes INSIDE
it, with the check and the removal in one critical section. Asking first
and removing afterwards leaves the interleaving where the hold is taken in
between and the record is deleted under a session that is by then live,
and re-reading the answer only narrows that gap. When a hold loses the
race outright, the record was already gone when the session began, which
is the ordinary state of a node that has never met the peer — what must
not happen is a floor disappearing from under a session that already had
one. The maintenance pass carries a generation for the same reason: it
installs its recomputed holds only if nothing pinned or released while it
was gathering them, so a session that opened during the gather is never
overwritten by counts that predate it.

The set is bounded by what fills it — live sessions and open lookups — so
a fully protected cache exceeds its budget by that working set and no
more, and reports it (`identity_record_cache_protected`).

What the cache gives up when an unprotected entry ages out or is evicted
is the seq gate for an identity the node has stopped talking to, which the
freshness rules of §6.1 and the target proof cover — the only party that
can present a record of an address over a session or in a lookup answer is
its owner. Trusting an identity promotes its cached record to the disk set;
forgetting an address drops its record from either. A file written by a
build that persisted session-peer records loads without those rows and is
rewritten without them on the first save; contacts and their records are
untouched. The cache reports its count, bytes, evictions and expirations in
`getResourceBreakdown` (`knowledge/identity_record_cache*`).

### 5. Identity backup

When an older local identity file has no X25519 key, loading derives one
from the Ed25519 seed using the same derivation as seed-only restore.
The upgrade keeps the signing identity and its record sequence floor.
Files that already contain an X25519 key use the stored key.

The identity file keeps both private keys. The versioned **full backup**
carries both keys plus the record seq:

```json
{
  "version": 1,
  "private_key": "base64 ed25519",
  "box_private_key": "base64 x25519",
  "address": "40hex (integrity cross-check)",
  "record_seq": 3
}
```

Import restores both keys exactly; the address is re-derived and checked
against the stored one; `record_seq` is a FLOOR — the first record issued
after a restore starts above it. An unknown backup version is a typed
reject.

If the backup belongs to the running signing identity, local restore
also preserves the running node's known floor and issued self-record
sequence. A repeated restore before restart also preserves the floor
from the installed identity file when that file can be checked and its
signing key matches. The reply reports the floor saved with the restored identity.
A backup used on a different node can still predate records already
known to peers.

The user surface is the LOCAL-ONLY RPC pair `identity_backup` /
`identity_restore` (console commands `identityBackup <name>` /
`identityRestore <name> [prior-record-name]`). Three separate promises hold here, each
enforced by code rather than by convention:

**Key material never crosses the RPC boundary.** Both frames carry a
`backup_name`; restore can also carry a `prior_record_name`. The reply
carries the backup name, address, saved floor and warnings.

When recovering on another node, place the newest available prior signed
self-record as a JSON `{v, body, sig}` object in that node's backup directory
and supply its file name. The record must fit the 2900-byte wire cap and
verify for the restored signing identity and the configured protocol
network. Only its sequence can raise the floor. Explicitly supplied
evidence that cannot be read or verified causes restore to fail before
replacement. Without the optional file, restore uses the floors available
from the backup and local identity state. When switching away from the
running signing identity without a prior record, the reply warns that
peers may reject the restored sequence. The operator can retry with a
newer backup or a signed record. The warning also appears alongside the
derived box-key warning when both apply.

**The caller never picks a path.** The name selects a file inside the
node's own backup directory — `<data dir>/identity-backups`, derived from
`config.Node.EffectiveIdentityBackupDir` — and nothing else. A
caller-supplied path would be a write-anywhere primitive on backup and a
read-anywhere primitive on restore, which no amount of authentication
makes safe to expose. Names are whitelisted (`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`),
so `/`, `\`, `..`, absolute paths, leading dots and leading dashes are
rejected before anything is touched; DOS device names (`con`, `nul`,
`com1`…) are rejected separately, because on Windows they resolve to the
device regardless of directory or extension.

Three escapes are closed, and none covers another. The NAME cannot leave
the directory (whitelist). The DIRECTORY cannot be somewhere else: it is
resolved through `EvalSymlinks` and compared against the resolved data dir
**before** the mode is changed or any file is opened — resolving a path and
then trusting the result is not a check, and doing it after the `chmod`
means the `chmod` already relaxed someone else's directory. An ENTRY inside
it cannot point out: every entry is `Lstat`-checked, so a planted link is
refused rather than followed. The reply returns the name, never an absolute
path — and neither do the errors: `os` reports `*fs.PathError` with the
absolute file name in it, so a request for a missing backup used to answer
with the node's data directory.

The temp file a backup lands through is unique (`os.CreateTemp`) and
prefixed `.corsa-secret-`, a shape the name whitelist rejects. Deriving it
as `<name>.tmp` put a service name in the same space as a user's: writing a
backup called `recovery` deleted an existing backup named `recovery.tmp` as
a stale temp, with no concurrency involved. Orphans left by a crash are
swept by that same prefix — safe to delete precisely because no valid
backup can carry it.

**"Local-only" is a policy, not a comment.** Both commands are registered
with `rpc.TransportLoopbackOnly`, so an HTTP caller must arrive on a
loopback socket AND the listener must require credentials. The check reads
the REAL socket peer address, never a forwarding header — those are
written by the client. The loopback test alone answers "is the caller on
this machine?"; the credential requirement answers "is the caller this
user", since every other local process is also on this machine. In-process
callers (the desktop console) are unaffected: they never pass through the
HTTP layer.

The backup itself lands through a FRESH owner-only temp file (0600 via
`O_EXCL`; on Windows additionally an owner-only protected DACL, since NTFS
ignores mode bits) followed by an atomic rename: a pre-existing wider-mode
target never sees a single secret byte, and the renamed file keeps the
temp's restricted access whatever the old file's mode was. The backup
directory is created 0700 and re-tightened on every call, because
`MkdirAll` leaves an existing directory's mode alone and a readable
directory hands out the file names. Restore replaces the identity FILE and answers
`restart_required` — the running node keeps its in-memory identity until
the app restarts. A restore input that is not a JSON object takes the
legacy bare-Ed25519 branch, and the reply then carries `box_key_derived`
with the §5 warning verbatim; a malformed or future-version JSON backup is
the typed reject, never silently retried as a legacy key.

The Desktop console and `corsa-cli` display the restore response as JSON.
Check `restart_required`, `record_seq` when present, and any `warning`.
For `corsa-cli`, connect to the authenticated local RPC listener.
Restore leaves the installed identity file in place if the selected
sequence floor has no successor.

The **legacy branch** — import from a bare Ed25519 private key — is
preserved: the address survives, but the box key is derived from the seed
and may differ from the randomly generated original. The restored value
carries an explicit flag (`BoxKeyDerived`) and the UI must warn: the
address is kept, the encryption key changes.

Identity and trust-store files are written via write-temp-then-rename: a
crash mid-write must never leave a truncated key file.

#### Export a prior record from a surviving node

Use the donor's trust-store file, configured by `CORSA_TRUST_STORE_PATH`
or stored as `trust-<port>.json` in its data directory by default. The
donor must still have a persisted record for the recovery address and
network. A record present only in its session cache is unavailable by
this method.

```sh
donor_trust=/path/to/trust-64646.json
recovery_address=your_40_hex_identity
recovery_network=corsa-mainnet
record=$(jq -cse --arg network "$recovery_network" --arg address "$recovery_address" '
if length != 1 or (.[0] | type) != "object" then
  error("expected one trust snapshot")
else
  [.[0].records[]? | select(.network == $network and .address == $address)]
  | if length != 1 then error("expected one matching persisted record")
    else .[0] | {v, body, sig}
    end
end
' -- "$donor_trust") &&
  (umask 077; set -C; printf '%s' "$record" > prior.json)
```

Transfer only `prior.json` to the recovery node's backup directory and
run `identityRestore backup.json prior.json`. Restore verifies the
signature and uses the result as a lower bound. A donor's record may be
older than a record held elsewhere.

### 6. Discovery datagram types

Discovery owns no wire command: it registers three `dtype`s on the datagram
plane (`docs/protocol/datagram.md`) and describes only their payloads. All
three are declared in the handshake `dtypes` field and in the self-record.

| `dtype` | `mode` | `class` | payload cap | meaning |
|---|---|---|---|---|
| `get_identity` | `request` | `control` | 512 B | key lookup; `dst` is the identity sought, `src` is the one-shot attempt label |
| `post_identity` | `response` | `control` | 3276 B | the owner's answer over the reverse state; pairs with `get_identity` |
| `push_identity` | `routed`, `ttl = 1` | `control` | class cap | the sender's own record to a session peer; mandatory transport `auth` |

The `cached_identity` type does not exist and will not: the product
decision resolved its open question by dropping it. Its original mechanism —
an intermediate node answering from its own cache — died with the transit
interceptors, and the addressed endpoint-to-endpoint rebuild was judged not
worth a temporary subprotocol: an old-network transit already carries the
lookup to the addressee untouched, so the authoritative path works across
the mixed era as is, and the era itself is covered by the untouched
`fetch_contacts` epidemic and `corsa:` links until the bridge retires
behind a new mandatory protocol floor.

**Only the addressee answers.** Transit never opens the payload; a direct
peer of the target that holds the target's record from an initial push must
forward a `get_identity` addressed past it, never answer.

**`get_identity` payload** (`{v, required?, min_seq?, target_proof?, sealed?,
requester?, requester_issued_at?, requester_sig?}`): `v` is mandatory and
strictly 1; an addressee that does not understand `v` or any name in
`required` stays SILENT — there is no refusal frame, silence is cured by the
initiator's retry. `min_seq` is checked by the initiator on the received
record, never by the answerer. Setting `target_proof` obliges the builder to
also list `"target_proof"` in `required`. The requester triple is opt-in and
all-or-nothing: a requester without a well-formed signature and issue time
drops the whole payload; the target rejects the signature outside ±5 minutes
and dedups attempt labels for the window's length.
`requester_sig = ed25519(sk, "corsa-lookup-requester-v1" || 0x00 ||
uint16be(len(net)) || net || attempt_id(20) || issued_at(u64be) ||
requester(20) || dst(20))` — addresses signed as raw bytes.

**Signed receipt capability.** A DM sender can ask for
`signed_direct_receipts_v1` in `required` along with `target_proof`.
An endpoint with active DM receipt support answers with the ordinary
target proof. The sender verifies the proof against the exact feature
request, recipient identity and box key selected for the message. An
older recipient stays silent for the unknown requirement. A stored
identity record or an answer to an ordinary lookup alone does not
confirm support for this request.

**Live record question.** To learn what a contact's own node says its
record is right now — the layered-encryption choice needs that
([layered-encryption.md](layered-encryption.md) §18) — a node sends one
`get_identity` with `target_proof` and nothing else in `required`: on the
wire an ordinary lookup, which every build with identity lookup answers.
The asker registers the fresh label before the frame leaves, and its
post_identity authorizer checks the answer against that question — a
record of the target, with the target's proof over the label, the exact
request bytes and the record — before the answer may claim a reverse
slot; the check has no side effect. A proved answer is merged into the
trust store like any verified record and is a live answer only while it
is the best record the store holds. A relayed or stored record is never
one. The question is awaited 2 seconds; no answer is no signal.

**`sealed` — the liveness-probe claim.** Optional, opaque to transit, and it is
what separates a presence probe from a public lookup. A request WITHOUT it is
answered exactly as described above; a request WITH it is answered only if the
claim verifies, and met with silence otherwise — not a refusal, which would
confirm the identity exists. Its absence therefore changes nothing for any
existing initiator, and the identity resolver does not send one.

The field is the byte concatenation `ephemeral_pub(32) || nonce(12) ||
ciphertext`, an X25519+AES-GCM box to the target's box key under the label
`"corsa-liveness-probe-v1|" || dst`. The plaintext is
`{asker, epoch, token}` — the asker's 40-hex fingerprint, the epoch number, and
the 16-byte reciprocity token. The asker is INSIDE the ciphertext rather than
in the `requester` triple on purpose: a plaintext requester would publish the
pair (asker, target) to every hop, which is a stronger leak than the `routed`
mode this plane avoids for exactly that reason.

`token = HMAC-SHA256(K, epoch_u64be || attempt_id(20))[0:16]` where
`K = HKDF-SHA256(ikm = X25519(sk_asker, pk_target), salt = net,
info = "corsa-liveness-token-v1|" || net || asker || target)[0:32]`, addresses
in 40-hex form. Both sides derive the same `K` from the mirror key pair.
`epoch = floor(unix_seconds / 600)`; the verifier accepts the current epoch and
both neighbours, because neither clock is negotiated. The direction is in
`info`, so an A→B token does not verify as B→A; `net` is in both salt and
`info`, so a claim captured on one network does not verify on another; and the
**`attempt_id` is inside the MAC**, so a claim is good for exactly one request —
without that binding a transit could copy the ciphertext into a `get_identity`
of its own, with a fresh label, and harvest proofs for the rest of the epoch
window.

The target verifies by looking the claimed asker up in its OWN contacts, taking
that contact's stored box key and recomputing the token. A stranger cannot
produce it, and one contact cannot borrow another's name — the MAC is keyed by
the asker's private key, which they do not hold. Byte vector:
`internal/core/protocol/liveness_token_test.go`. Full contract: `presence.md`.

**`post_identity` payload** (`{v, record, target_proof?}`): the record is
mandatory and embeds as a plain JSON object.
`target_proof = ed25519(sk_target, "corsa-target-proof-v1" || 0x00 ||
uint16be(len(net)) || net || attempt_id(20) || sha256(request_payload_bytes)
|| sha256(record_body || record_sig))`. The proof binds the answer to one
attempt (no replay), one question (the hash of the very request bytes the
initiator stored for that attempt) and one record (no swap under a valid
proof). Only the initiator verifies it; an invalid proof costs the attempt
and earns no ban — the neighbour may be an honest transit of somebody
else's garbage. Byte-exact test vectors for both signatures are pinned in
`internal/core/protocol/identity_discovery_test.go`.

**`push_identity`** (`{v, record}`) rides the signed routed plane with
`ttl = 1`. Right after auth each side of a datagram-capable session sends
its record (the initial push); a peer that does not declare the plane or
the type is skipped silently, and an enqueue fault on a capable session
closes it — the reconnect handshake redistributes the record. Acceptance is
gated by the authorization hook BEFORE any replay slot is taken, at the
strongest level the direction offers: the verified frame signer must equal
the address inside the record, and the identity the session presents must
equal it too. Session auth is one-way (initiator → responder), so on a
dialled session the presented identity is the session's established claim
rather than a proof — refusing there would refuse the mandatory initial
push on half of every exchange; where the direction did prove the
neighbour, the check is exactly the design's session rule. Merge outcomes:
higher seq replaces, duplicate and stale are silent no-ops, a same-seq
conflict closes the session (the owner must bump seq), and a second
rate-limit breach (floor: one push per minute per session, keyed by
peer + connection so a reconnect's mandatory initial push never inherits
a previous session's violations) inside one window
closes it too. Records received from session peers are held as the
design's session memory — the bounded memory-only cache of §4 — and never
persisted; the seq gate and the §6.1 confirmation-freshness rules of the
transport spec cover the staleness this introduces.

**The initiator engine** (single-flight per target, cooldown 30 s after a
terminal): phase 1 sends at t = 0/1/4/12/32 s with a fresh 20-byte label
per attempt, then a 45 s final wait ends at t = 77 s in the
`interactive_timeout` progress flag; phase 2 retries on 30 s → 1 m → 2 m →
5 m → 11 m (ceiling), capped by `CORSA_IDENTITY_LOOKUP_BG_ATTEMPTS`
(default 20) and a 7-day task lifetime. Every attempt demands
`target_proof`. A network attempt leaves only when routing reaches the
target; a gated tick still kicks the rate-limited `route_query_v1`
machinery. The first send uses `route_policy: best`; retries switch to
`explore` and avoid the previous first hop. At most 5 attempt windows
(60 s each) are open per resolution; the global send-slot cap of 3 is held
only for the synchronous enqueue. Durable intents — rows
`(target, reason, created_at, attempts)` in `identity-intents-<port>.json`
(env: `CORSA_IDENTITY_INTENTS_PATH`) — carry refcount semantics: closing
one reason cancels nothing while others live, and phase 2 reseeds from
this table alone after a restart. A verified answer terminates the
resolution on merge outcomes inserted / replaced / duplicate; stale,
conflict and a record below `min_seq` keep it running.

**Legacy bridge.** `fetch_contacts` behaviour on the wire is unchanged;
the surface and its sync legs are marked deprecated
(`TODO(fetch-contacts-floor)`) and retire only when nothing is left to
bridge, per recipient or behind a new mandatory floor — never on a
telemetric share. The per-recipient retirement is in force at session
setup: the fetch that every new session used to pay is skipped when the
peer's welcome declared both `push_identity` and `get_identity` and this
node is itself a discovery endpoint — a fact about declared features, read
from the dtype set fixed for the session (§6.1), never inferred from a
version number. With such a peer the initial push has delivered its own
record and any other identity is one addressed lookup away; what the bulk
fetch added on top was third-party key material learned before anybody
asked, which is the accumulation the bounded knowledge maps were carrying.
A peer that declares neither type, or an absent field, still gets the
epidemic. The targeted recovery legs — the sender-key sync a keyless DM
triggers, the fresh-dial `syncPeer` — are not part of this gate: they fetch
for one named sender, on demand.

#### 6.1 Why the request type is visible, and what padding cannot do

A liveness probe carries a sealed reciprocity claim (§6, `sealed`) and a plain
lookup does not. It is tempting to hide the difference by padding both payloads
to one length. **That does not work here, and the reason is worth writing down
so it is not attempted again.**

The datagram layer does not encrypt — "confidentiality of the content is the
type's job" (docs/protocol/datagram.md §3.6) — and the link below it carries
JSON lines over a plain socket. So a transit hop does not have to infer anything
from a length: it parses the payload and reads whether `sealed` is there. A
passive observer on the same link reads it too. Equalising sizes leaves both
exactly as informed as before, while adding hundreds of bytes to every lookup.

Two things WOULD close it, and both are larger than a padding change:

- **An always-present, indistinguishable field.** Every request carries a
  `sealed` blob — a real claim for a contact, an opaque dummy of the same length
  for a public lookup — so a hop sees one shape either way. This needs a
  protocol floor bump: a target that predates it answers an unopenable claim
  with SILENCE (§6, the gate), so a new node's public lookup to an old one would
  simply vanish.
- **An opaque payload.** If the payload is sealed to the destination, the hop
  has nothing to read. This is the "collapse the application dtypes into opaque
  ones" decision, which touches every protocol on the layer and not just
  discovery.

Padding becomes meaningful only once one of those lands, because only then is
there a hidden variable for a length to leak. Until then the honest statement is
the one in §7 of docs/protocol/presence.md: a transit that can see `dtype`
already knows this is discovery traffic, and it can also see which kind.

What is NOT leaked, and needs no padding: the answer's size does not report the
contact gate's verdict, because the gate does not answer at all when it refuses.
Its two outcomes are "an answer" and "silence", not two lengths.

### 7. RPC and UI

The local RPC is synchronous and uninterruptible, so it never blocks on the
network: `resolve_identity {address}` starts (or joins — single-flight per
target) the lookup and returns `{resolution_id, state}` immediately. State
changes are published on `ebus` as `identity.resolution.changed`, carrying
the FULL four-axis state every time:

- **usable** — "keys applicable right now"; flipped by the first
  provisional source (epidemic, corsa: link), unblocks sending, terminates
  nothing;
- **lifecycle** — `pending → active → succeeded | cancelled | exhausted`,
  plus the progress flags `interactive_timeout` and `no_route`;
  `exhausted` with `usable=true` is a valid outcome;
- **authority** — `none → provisional → authoritative`; only the owner's
  signed record grants the last step;
- **dm_available** — `unknown | true | false`, from the record alone.

The lost-event insurance: the node retains the last state per resolution
(terminals for 60 s), and `resolve_identity_status {resolution_id}` reads
it. A terminal arms a 30 s cooldown that defers the next resolution's first
ATTEMPT — the operation itself opens immediately with a fresh id. The
console `resolveIdentity` command is the ONE place a synchronous wait is
allowed: it polls the status up to 8 s for a terminal or the usable flip.

UI: opening a chat with a keyless identity kicks `resolve_identity`; send
unblocks at `usable ∧ dm_available ≠ false`; a keyless send answers the
typed "keys not known yet" error and the composer keeps the draft. The
actionable states reach the status line: the interactive timeout with its
corsa:-link hint, no-route progress, success, exhaustion without keys and
an authoritative DM opt-out ("does not accept direct messages").

### 8. DM recovery after a key rotation

On protocol 33, a recipient that verifies a new message but cannot open
its classic or inner copy drops it before the inbox, history, deduplication and client events,
including on a node without a database. There is no receipt or `decrypt_failed`
notice. A readable message with the same reference can still be accepted.

Without a receipt the author cannot distinguish a stale key from an interrupted
connection. The message remains `sent`. Ordinary messages without a TTL have
no attempt limit. The retry interval grows to eleven minutes, and after
twenty seconds without a receipt the next message can use the queue slot.
Silence does not trigger re-encryption or a change in protection.

The recovery flow below concerns previously stored rows and notices from
compatible builds.

**Typed failure classes.** The dm-v1 decrypt distinguishes three sentinel
classes, and only one may start network recovery: `malformed` (broken
bytes/JSON/version) and `auth-failed` (address mismatch, bad signature)
prove nothing about who sent them — a notice would be spendable slander;
`sealed-unreadable` (envelope authenticated, neither sealed part opens) is
the CONFIRMED crypto-fail. All three decrypt surfaces — the live event,
the sidebar previews and the history load — report through ONE entry point
into the recovery manager; entry requires `recipient == self ∧ sender ≠
self`. A missing sender key is its own class: it kicks the key lookup and
the row re-decrypts locally on the next read, no notice. Local errors
(RPC, SQLite, IO) are ordinary retries, never recovery.

**Durable state.** Per-row marks live in the chatlog's `metadata` JSON
column (`decrypt_failed`, `decrypt_state: pending_notice → waiting_retry →
recovered | expired`, `superseded_by`, `retry_root_id`, and
`layer_open_outcome` — what the flagging reader learned about the outer
layer, written in the same statement as the flag and copied into the
notice; see [layered-encryption.md](layered-encryption.md) §16) — the store's
documented no-migration path; the per-peer job table
(`decrypt_recovery_jobs`) and the monotonic established facts
(`peer_established`) are new SQLite tables in the same database. Jobs are
per-peer (a key generation cannot be computed from an unreadable row),
carry the notice ladder (30 s → 11 m), park in `waiting_retry` for 24 h —
freeing their slot — and live at most 7 days. The seven-day clock is a
HARD deadline with an IMMUTABLE anchor: a durable per-peer cycle row,
created at the cycle's first confirmed failure (seeded from the rows' own
`decrypt_flagged_at`) and deleted only when the cycle truly ends — every
row recovered, or the deadline expired them all; the no-live-rows check
and the close are ONE transaction, so a fresh failure racing the close
keeps the anchor. Eviction never touches it, so a re-admitted orphan inherits the ORIGINAL clock; deriving from
the live rows instead would let a flood roll the clock forward by
recovering the oldest row before each eviction. Expiry reaches every live
row in one statement — not a workset-sized prefix — so neither eviction
churn nor flood volume can extend the network work past first-failure +
7 days. A restart resumes notice retries; it never restarts lookups.

**The exchange.** The receiver first refreshes the sender's keys through
the proof-bearing lookup — a notice encrypted to a stale key would vanish
silently. Both the notice and the sender's re-send are gated on a
consumable proof grant bound to THIS recovery's OWN lookup: each leg opens
(or joins) the resolution itself and remembers its id, only that
resolution's authoritative-successful completion opens the gate, and the
grant is consumed by the one action that asked — the next attempt asks the
network again instead of riding a result that may predate yet another
rotation. The gate is PER CONSUMER: the receiver-leg job and every
sender-leg retry root arm their own entry — under bilateral rotation both
may wait on the same resolution, and neither may ride a proof of the
other's older question. The completion must also prove a FRESH question:
the resolver numbers attempts with a monotonic generation counter (never
the wall clock — a clock step must not re-validate an old question or
wedge new ones), the arm reply carries the counter's current value as the
consumer's watermark, the terminal state names the generation of the
attempt whose proven answer closed the resolution, and a consumer's gate
opens only when that generation exceeds ITS OWN watermark — a joined
resolution may have asked its question before the decrypt failure
existed, and a proof of that question says nothing about the keys after
it. There is no freshness window and no credit for foreign completions:
an authoritative result some other flow obtained answered a question
asked BEFORE this failure, and provisional key knowledge — gossip, header
contacts, a `push_identity` from a third session — never opens the gate
at all, because it is exactly the kind of knowledge whose staleness
caused the failure. The gate does not depend on
the (deliberately lossy) event bus either: every scheduler pass re-polls
armed-but-ungranted proofs through `resolve_identity_status` and re-drives
every queued sender-side re-send, so a dropped event or a terminal landing
in the arming window costs one tick, never a stall. With the gate open the
receiver sends the `decrypt_failed {message_id}` control DM. The
sender validates the notice against ITS OWN chatlog row (`sender = self`,
`recipient =` the authenticated envelope sender; the re-send recipient is
NEVER taken from the notice), refreshes the target's keys, decrypts its
own sealed copy (plaintext exists nowhere on disk; a lost own box key
means manual fallback) and re-sends under a NEW message id with `retry_of`
inside the encrypted part — the old id sits in the receiver's dedup. The
sender-side terminal — the original's supersede link and the
replacement's chain stamp — commits in ONE transaction, and a failed
write is retried by the scheduler (the queue entry survives, no second
send) until it lands: a half-written or dropped terminal would return the
original to ordinary retry racing its own replacement and reset the chain
budget. A crash cannot lose the terminal either: the replacement id is
minted BEFORE the send and recorded in a durable resend intent (no
intent, no send), so the scheduler's reconciliation checks the one NAMED
row instead of searching — present, the terminal is written and the
intent settles; absent, the activation sweep RESTORES the sender task and
re-sends under the SAME pre-minted id, which the receiver's dedup absorbs
when the lost send actually left; an intent whose peer never resolves
ages out at the cycle lifetime. The intents ARE the sender-side bounded
backlog of the quota model: admission caps them at 3 per peer and shares
the global 200-slot bound with the established reservation (unknown peers
evicted first by LRU, an established intent never evicted for an unknown
newcomer, refusal only when every slot is established), a repeated notice
for an admitted root returns the CANONICAL intent — the stored id, never
a divergent fresh one — and ACTIVE re-sends draw on the same 20-slot
active pool as the receiver batch (queued re-sends occupy their slots
before the batch is sized), established first, unknown capped at half.
In-flight work is never an eviction victim — queued re-send roots AND
peers with a running notice attempt are protected, the protection
snapshot and the eviction are one serialized decision with every
activation, and each send attempt runs under a per-root CLAIM: a
concurrent expiry or cleanup is deferred until the claim drops, the
durable intent is re-checked inside the claim (a stale task whose root
was re-admitted under a fresh id retires without sending and without
touching the new incarnation's intent), so a replacement can never go
out without its crash insurance and never under a diverged id. The
seven-day age-out reaches only a re-send that was NEVER sent
(unreachable peer): one whose replacement already left owes a terminal
DEBT — moved out of the active pool entirely (pure DB retries hold no
network slot) and retried until it commits, never expired; a debt whose
original row no longer exists settles, since nothing is left to
supersede; after a restart an intent whose replacement row exists is
RESTORED as a debt through the same flow — never re-treated as a waiting
re-send that would re-prove and re-transmit an id already on the wire.
Every admission and every activation runs through one gate, and
candidates of BOTH legs are served in ONE order — every established
candidate ahead of any unknown one, and WITHIN each class both legs
interleaved least-recently-served (a never-served job ranks by its
admission time, the same clock the intents use), executed in exactly the
computed order, with a selected re-send not event-runnable until its
position comes — so unknown work of one leg can never outrank
established work of the other and a constant stream of due jobs cannot
starve older re-sends. An evicted row always names its peer, so the peer's lookup
reasons are released even when the row belonged to a crashed
predecessor nothing had restored yet. The chain budget counts by
`retry_root_id`, so fresh ids cannot reset it. The
receiver honours `retry_of` only for a row that is really flagged, from
the same authenticated author, addressed to itself and not yet superseded;
acceptance supersedes the original, collapses its unread count (the
replacement counts once) and closes the job when no flagged rows remain.
Acceptance — like the decrypted-incoming established fact — fires at the
DECRYPT chokepoint every read path shares (the live event, the history
load, the previews): a replacement landing in a background conversation,
or first read after a restart, closes recovery exactly like one in the
open chat. Those paths race each other, so the "still flagged, not yet
superseded" precondition is re-checked INSIDE the supersede transaction:
exactly one acceptance writes the link, the losers back off untouched.

**Quotas.** Active work is slot-limited (20 global) with at least half the
pool reserved for ESTABLISHED contacts; established is a strict, monotonic
per-peer fact set once by a qualifying event — the user's own outgoing
message, a successfully decrypted incoming DM, or a manual import — never
by a chatlog row or header contact alone, both of which exist before
decryption. The outgoing fact fires at the SendDirectMessage chokepoint
every send surface shares — composer, RPC, file transfer — and a
database that predates the fact table is backfilled at open from the
history's outgoing rows, so long-standing real contacts never start as
Sybil-evictable unknowns. A Sybil flood can occupy at most the unknown
half; a real contact's recovery starts within one scheduling pass. The pass serves
jobs least-recently-first, and a job that could not act (its proof grant
has not landed yet) still advances its served stamp — the head of the
queue rotates to the back instead of occupying its slot pass after pass
while the tail waits out the whole 7-day lifetime. Admission itself is
bounded too: receiver jobs and sender resend intents together stay under
200 — ONE shared backlog, not 200 per leg — with the reservation applied
there as well (unknown peers own at most half the backlog, rotating by
LRU at their share) and the per-peer bound counted across both tables
(one peer's job plus its intents never exceed 3 rows), enforced
transactionally at
report time — a report over the cap evicts the oldest NON-established job
to make room, and is refused outright when every slot is held by an
established contact, so unreadable-envelope floods cannot grow the job
table without bound. An eviction (like any job close) reports its victim,
whose recovery-typed lookup reasons are cancelled; the victim's row FLAGS
stay, and an orphan-reconciliation sweep at the start of every pass
re-admits flagged-but-jobless peers — necessary because the row flag
suppresses repeat reports, so no later report would retry the admission on
its own. The sweep admits into FREE slots only and never evicts: an
evicting sweep over a backlog fuller than the cap would rotate jobs in and
out every pass, resetting each victim's creation time and 7-day lifetime
and starving the whole table of attempts — only a fresh failure report may
displace an older unknown job.

### 9. corsa: links and QR

The offline channel for the original scenario — an identity handed over
outside the network:

```
corsa:<address>?v=1&net=<network_id>&pk=<b64url ed25519>&bk=<b64url x25519>&bs=<b64url boxsig>
```

The offline importer accepts saved v1
links labelled `gazeta-devnet` or `corsa-mainnet`. Both require the complete
key checks and use the same local contact store under `corsa-mainnet`.
Own and verified peer links use `corsa-mainnet` for QR codes and clipboard export.
Signed records still require their exact ID.

Import is the same verify-then-import (fingerprint, box binding), fully
offline. `v` is mandatory and strictly 1 — an unknown version is a reject,
never read as v1; unknown parameters are ignored (additive growth). `net`
is mandatory with no legacy netless form: the triple itself is
network-neutral (the box signature does not cover the network), so the
parameter is an explicit label, not a cryptographic binding — a mismatch
with the node's network is a reject with a plain explanation. Parser
bounds: the whole URI ≤ 2 KiB before any decoding; the raw query is split
on `&` and `=` FIRST and names/values are percent-decoded separately (a
decoded `%26` must never become a separator); canonical duplicate names
are a reject. The link is ~230–260 bytes — QR version ~10–11 at level M,
an ECC choice about physical damage, not forgery: the signature catches
substitution but cannot repair scuffed modules. The QR encoder is
dependency-free (`internal/core/qrcode`, byte mode, level M, versions
1–14), pinned by an independent from-the-spec decoder in its tests.

UI: "Share contact" at the own profile renders the QR and copies the link;
a link pasted into the identity search or the composer imports the contact
at once — the composer never sends the keys as chat text. A bare 40-hex
keeps working through the lookup. The same link OPENED from outside the
app — clicked in a browser, tapped in another messenger — takes that same
verify-then-import path: the `corsa:` scheme is claimed on every platform
this repository ships, and the link is one member of a family that routes
by kind. See [../deeplinks.md](../deeplinks.md).

---

## Русский

### Протокол 33 в основной сети

Узлы `xor` и `light` запрашивают актуальную запись и ключ дополнительного слоя через
[D4](overlay_find_node.md). При тайм-ауте FIND_NODE узел может за оставшееся время
использовать датаграммы `get_identity` и `key_material`. На обоих путях проверяются
подпись записи, привязка ключа box, объявленный ключ дополнительного слоя и его
прежняя привязка. Само получение ключей через D4 не подтверждает взаимность контакта.

Запись v2 содержит одну подпись тела с ID `corsa-mainnet` и меткой
`corsa-identity-record-v2`. Узел принимает из основной сети только записи v2.
При первом обновлении узел сохраняет копию прежнего файла доверия с суффиксом
`.pre-v33`, оставляет проверенные контакты и увеличивает номер собственной записи.
При чтении старых записей с диска при наличии `mainnet_sig` проверяются обе подписи.
Сохранённый ключ первого поколения нельзя использовать для новой отправки.

### 1. Назначение и границы

Этот документ — нормативная спецификация **подписанной identity-записи** —
самосертифицируемого артефакта, которым узел публикует собственные ключи, —
и discovery-протокола поверх транспорта датаграмм
(`docs/protocol/datagram.md`).

Статус ревизии: формат записи, её верификация, merge-контракт, хранение,
backup identity и типы датаграмм discovery (`get_identity`, `post_identity`,
`push_identity`, §6) **реализованы**.

Здесь — только контракт.

### 2. Подписанная запись

Запись — только **self-record**: создана и подписана владельцем identity.
Никакой другой узел изготовить её не может — нет приватного ключа, а значит
нет подписи, `issued_at` и `seq`. Легаси-тройки (hello/welcome, v27-конверты
DM, `fetch_contacts`) в record-хранилище не попадают — они, как и раньше,
питают контакт-плоскость. Обе плоскости сходятся в пути отправки DM, а не в
хранилищах.

Протокол 33 использует этот конверт в сети и на диске. Ссылка контакта содержит только тройку ключей.

```json
{
  "v": 2,
  "body": "base64url(body_bytes)",
  "sig": "base64url(ed25519(sk_owner, DOMAIN || body_bytes))"
}
```

`body_bytes` — байты JSON-объекта, подписываются и передаются **как есть**,
ре-сериализация запрещена на всём пути:

```json
{
  "address": "ab12…40hex",
  "pubkey": "base64 ed25519",
  "dm": true,
  "boxkey": "base64 x25519",
  "boxsig": "base64url sig(pubkey → boxkey binding)",
  "dtypes": ["get_identity", "post_identity"],
  "min_session": 2,
  "issued_at": 1780000000,
  "seq": 3,
  "layer_keys": [{"kind": 1, "gen": 2, "kid": "<43 символа base64url>"}]
}
```

Правила:

- **Подпись накрывает байты body как есть.** Канонизации JSON нет и она не
  нужна: подписанное равно переданному. Это и есть механика «новые поля без
  обновления сети»: узел хранит и пересылает `body`, не понимая новых полей,
  подпись остаётся валидной.
- **Domain separation:**
  `DOMAIN = "corsa-identity-record-v2" || 0x00 || uint16be(len(network_id)) || network_id(UTF-8)`.
  Подпись привязывает запись к одной протокольной сети; та же тройка в
  другой сети — другое утверждение, и подпись не сходится.
- **DM opt-out:** `dm: false` означает, что box-полей нет. Их присутствие
  при `dm: false` — невалидная запись; их отсутствие при `dm: true` — тоже.
- **`dtypes` — необязательный список имён.** Он объявляет типы
  датаграмм, которые владелец принимает (`docs/protocol/datagram.md` §6.1,
  механизм 2). Отсутствие поля не объявляет **ни одного** типа — ровно как
  явный пустой массив, который дополнительно означает «конверт понимаю,
  обработчиков нет». Подразумеваемого baseline нет. Wire-контракт: порядок
  не значим, дубликаты схлопываются, имена `[a-z0-9_]` ≤ 64 символов, не
  более **8** элементов, считая по проводу до дедупликации; нарушение
  границ роняет ПОЛЕ к отсутствующему значению, а не запись. Рукопожатие
  всегда приоритетнее записи. Владелец никогда не выпускает запись, нарушающую
  эти границы: список из более чем 8 имён — явная ошибка при выпуске, потому
  что любой получатель прочитал бы его как отсутствие объявленных типов.
  Тип `dm` в списке `dtypes` вместе с `dm=true` объявляет приём
  [датаграмм личных сообщений](datagram.md). Одного `dm=true` недостаточно.
  Отправителю нужны актуальное подтверждение и явный [выбор адресата](../rpc/datagram.md).
  Тип `delivery_receipt` объявляет приём [зашифрованных квитанций](delivery.md).
  Штатный способ отправки при этом сохраняется.
  Тип `file_transfer` в записи означает готовность принимать подписанные
  файловые датаграммы. Он не меняет исходящий транспорт владельца.
  Номер протокола и `file_transfer_v1` сами по себе эту поддержку не подтверждают.
- **`dm_delete_v1`** — необязательное логическое поле. Только значение `true`
  вместе с `dm=true` и типом `dm_control` в `dtypes` подтверждает поддержку
  [удаления и ответов](../dm-commands.md). Если есть прямая сессия, проверяются
  её собственные объявления типа и возможности. Для реакций этот признак не нужен.
- **`dm_recovery_v1`** подтверждает поддержку зашифрованных `decrypt_failed`
  и `layer_rejected` только при значении `true`, `dm=true` и `dm_control`
  в списке `dtypes`. Поле необязательно и независимо от `dm_delete_v1`.
  Изменение объявления требует нового `seq`. Для [отправки](datagram.md)
  нужна подтверждённая сессия или запись, которую владелец подтвердил
  менее 24 часов назад.
- **`min_session` необязателен:** наименьшая версия сессии, которую
  владелец принимает, — `1` legacy-сессия, `2` защищённая сессия v2
  ([session_v2.md](session_v2.md), «Минимальная версия сессии в записи»).
  Отсутствие поля ничего не утверждает, и это не то же самое, что `1`;
  но ни то ни другое не разрешает понижение: запись, заявившая `1` или
  переставшая заявлять поле, не снимает ни pin, ни привязку endpoint —
  однажды полученная защита записью не понижается.
  Присутствующее поле обязано быть целым от 1 до 255, иначе запись
  malformed: это подписанное слово владельца, и прочитать испорченное как
  «нет утверждения» значило бы тихо снять защиту от понижения; версия выше
  тех, что знает сборка, сохраняется как заявлена. Владелец значение вне
  этого диапазона не выпускает.
- **`layer_keys` необязателен:** ключи слоя, которые владелец объявляет для
  внешнего слоя многослойного DM (`docs/protocol/layered-encryption.md` §17):
  `[{"kind": 1, "gen": 2, "kid": "<43 символа base64url>"}]`. Элемент
  называет ключ, а не несёт его: `kid` — SHA-256 ключа инкапсуляции, который
  отправитель получает датаграммой `key_material` и принимает, только если
  его хеш равен этому `kid`. Поле подписано, как любое поле body, и читается
  поэлементно; запись из-за него никогда не отвергается, но каждый исход
  явный — «ключей нет» и «повреждено» — разные состояния: первое позволяет
  отправителю использовать классический слой, второе нет:
  - поля нет — владелец не объявляет ключей слоя: запись с `dm: false` или
    выпущенная сборкой, которая не публикует;
  - больше **512 Б**, не список или элемент, у которого `kind` — не целое
    0..255, — повреждено всё поле;
  - элемент вида, для которого здесь ключи не объявляются (классический
    `kind 0`, неизвестный сборке вид), пропускается, чтобы более новый
    владелец мог перечислять виды, которые старый читатель игнорирует;
  - элемент известного вида без `gen` или `kid` или с недопустимым
    значением, а также второй элемент с теми же `kind` и `gen` повреждают
    этот вид;
  - `gen` выше новейшего, поддерживаемого сборкой, сохраняется в списке,
    читатель выбирает новейший поддерживаемый;
  - неизвестные поля внутри элемента игнорируются; дублирующиеся ключи JSON
    внутри элемента отвергают запись, как везде в body.

  **Эта сборка выпускает поле** в каждой собственной записи с `dm: true`:
  один элемент для своего ключа ML-KEM-768 поколения 2 (условие и откат —
  `layered-encryption.md` §17, «Публикация»). Элемент, который читатель счёл
  бы повреждением, она не выпускает никогда.
- **Парсинг:** дублирующиеся ключи JSON — reject на всех уровнях (конверт и
  body). Неизвестные поля игнорируются, байты сохраняются, payload не
  пересобирается.
- **Лимиты, проверяются до всего остального:** `body_bytes` ≤ **2048 Б**
  (авторитетный бюджет — поэлементные максимумы не гарантируют, что сумма
  влезет), объект `{v, body, sig}` целиком ≤ **2900 Б**.
- **Порядок верификации:** cap-ы → `pubkey` из body — допустимый ключ
  подписи (`docs/encryption.md`; отказ молчаливый и переславшему ничего не
  стоит) → `sig` этим ключом `pubkey` → адрес есть отпечаток `pubkey` →
  ветвление по dm (binding проверяется только при `dm: true`) → `address` совпадает с ожидаемой identity (dst lookup-а,
  аутентифицированная identity сессии у push-а, адрес из `corsa:`-ссылки).
  Ожидаемая identity обязательна: запись, проверенная «ни против кого»,
  могла бы занять любой слот.
- Формат — JSON: весь wire уже JSON.

Уровни вложенности discovery-плоскости (имена различаются намеренно — ни на
каких двух уровнях нет второго «payload» или второго «v»):

```mermaid
flowchart TB
    D["datagram { type, v, mode, class, src, dst, ttl,\nroute_policy, dtype, payload, auth? }"]
    P["discovery-payload { v, … }  — схема по dtype"]
    R["record { v, body, sig }  — подписанный конверт"]
    B["record-body { address, pubkey, dm, boxkey, boxsig,\ndtypes?, min_session?, layer_keys?, issued_at, seq }"]
    D -->|"payload = base64url(…)"| P
    P -->|"record"| R
    R -->|"body = base64url(…)"| B
```

Четыре уровня вложенности discovery-плоскости; транзит читает только внешний

### 3. Seq и слияние

`seq` — чистый монотонный счётчик, инкремент при каждом изменении записи.
Время живёт только в `issued_at` и в merge не участвует. Seq 0
зарезервирован за «записи нет»; первая выпущенная запись несёт seq 1.

Merge-контракт (одинаков для каждого хранилища):

| входящая против хранимой | исход | эффект |
|---|---|---|
| хранимой нет | `inserted` | сохранить |
| seq больше | `replaced` | хранимая замещается |
| seq меньше | `stale` | тихий no-op (законный реордер) |
| seq равен, байты body идентичны | `duplicate` | тихий no-op |
| seq равен, байты различаются | `conflict` | хранимая остаётся, лог; владелец обязан выпустить новый seq |

Выдача seq атомарна, порядок строгий: **зарезервировать seq → атомарно
персистнуть запись → только затем публиковать**. Иначе крах между
публикацией и записью воскресил бы после рестарта другой body под уже
виденным seq — ложный конфликт у каждого получателя.

Clock skew не является причиной отказа: `issued_at` из будущего логируется,
запись принимается — merge идёт по seq, а отказ отрезал бы честную ноду с
ушедшими часами.

### 4. Кто держит записи

Транзит не держит ничего — он не открывает payload. Записи живут у трёх
категорий узлов:

- **Владелец** — self-record, строится при старте, persistent seq.
  Перевыпускается (seq+1) всякий раз, когда работающая сборка заявила бы
  иное, — включая апгрейд **и откат** бинарника:
  - ключи (`pubkey`, `boxkey`, `boxsig`);
  - dm-политика;
  - объявленный набор `dtypes`;
  - `min_session`;
  - утверждение `layer_keys`: его наличие, а если поле объявлено — перечисленные
    ключи и повреждённые виды. Эта сборка объявляет свой ключ поколения 2
    всякий раз, когда в записи `dm: true`, поэтому хранимая собственная
    запись без поля, с другим kid или с повреждённым полем перевыпускается
    с ключом сборки; сборка, которая не публикует, — та, на которую узел
    откатили, — перевыпускает запись с полем без него.

  Неизменная сборка переиспользует хранимую запись без churn-а seq. Владелец — ЕДИНСТВЕННЫЙ узел, вправе ответить на
  адресованный ему `get_identity`.
- **Прямые пиры владельца (память сессии)** — через initial `push_identity`
  сессии (следующий этап); только для собственного пользования.
- **Инициатор-собеседник (диск)** — верифицированные записи identity, с
  которыми есть диалог: категория trust store, ключ `(network_id, address)`,
  переживает рестарт. Составной ключ и есть то, что не пускает запись из
  другой сети в слот.

Дисковое хранилище — файл trust store (`trust-<port>.json`, версия схемы
2): строки записей несут тройку `{v, body, sig}` verbatim плюс половины
ключа. Запись, принятая с большим seq, — это одновременно и **seq-gated
замена** запиненных ключей контакта: собственное подписанное слово владельца
вправе менять то, в чём TOFU отказывает, и снимает конфликт-маркер адреса.
Keyless-запись (`dm: false`) очищает box-поля контакта. Удаление контакта
удаляет его записи. Легаси-файл (только контакты) мигрирует на месте при
первом сохранении; порванная строка записи пропускается с логом и не
фатальна.

На диске лежат только записи владельца и собеседников. Запись кого угодно
ещё — initial push пира сессии, ответ на lookup цели, которая не контакт, —
это класс session memory, и живёт она в memory-only кэше с фиксированным
бюджетом: 4 096 записей, 4 MiB по цене структуры плюс подписанные байты и
строки ключей каждой записи, 24 ч от принятия, первой вытесняется самая
давно принятая. Диска кэш не касается, поэтому поток никогда не виденных
identity стоит ограниченную память и ноль I/O — прежняя сборка персистила
каждую из них, и relay носил записи всех пиров, что у него когда-либо были.

Ни TTL, ни бюджет не вправе удалить запись identity, с которой узел
**говорит прямо сейчас или о которой спрашивает**: записи identity с живой
сессией и целей открытых lookup'ов защищены от обоих. Это граница
корректности кэша, а не оптимизация — запись И ЕСТЬ seq-floor, и floor,
исчезнувший под живым пиром, позволил бы собственной более ранней записи
этого пира, предшественнику отзыва, смержиться как `inserted` и вернуть
отозванный box-ключ. Сам lookup floor не даёт: `min_seq` стартует с нуля и
поднимается только recovery-потоками, поэтому пока ответ ждут, именно
кэшированная запись — то, против чего ответ проверяется.

Множество ведут САМИ СОБЫТИЯ, а не периодический снимок: удержание берётся
внутри того самого шага, который делает сессию или lookup реальными — в той
же критической секции, что считает сессию, и в той же, что открывает
resolution, — и снимается парной операцией. Иначе нельзя: периодически
снимаемое множество устаревает ровно там, где это важно — сессия,
поднявшаяся между снимками, осталась бы незащищённой до конца интервала, её
собственный `push_identity` приходит через миллисекунды после сессии, и один
посторонний импорт в заполненный кэш в этом окне уносит floor. Удержания
считаются, потому что два источника пересекаются и переживают друг друга
независимо: у пира может быть несколько сессий, а lookup по тому же адресу
может быть ещё открыт, когда закрылась последняя из них. Maintenance-проход
пересчитывает удержания по живым источникам и заменяет их, поэтому
удержание с пропущенным release — или release, отработавший дважды, —
живёт не дольше одного прохода.

Вытеснение не спрашивает множество, а затем удаляет — оно удаляет ВНУТРИ
него, проверка и удаление идут одной критической секцией. Схема «спросить,
потом удалить» оставляет интерливинг, в котором удержание берётся между
этими шагами, и запись удаляется под сессией, которая к этому моменту уже
живая; перечитывание ответа лишь сужает щель. Если удержание проигрывает
гонку полностью, запись пропала ещё до начала сессии — это обычное
состояние узла, никогда не встречавшего пира; чего быть не должно —
исчезновения floor'а ИЗ-ПОД сессии, у которой он уже был.
Maintenance-проход несёт поколение по той же причине: он ставит свои
пересчитанные удержания, только если за время сбора никто не брал и не
снимал защиту, — сессия, открывшаяся во время сбора, не будет затёрта
счётчиками, которые старше её.

Множество ограничено тем, что его наполняет — живыми сессиями и открытыми
lookup'ами, — поэтому полностью защищённый кэш превышает свой бюджет ровно
на этот рабочий набор и не более, и сообщает об этом
(`identity_record_cache_protected`).

Что кэш отдаёт при старении или вытеснении незащищённой записи — seq-гейт
для identity, с которой узел говорить перестал, и это покрывают правила
свежести §6.1 и target proof: единственный, кто может предъявить запись
адреса по сессии или в ответе на lookup, — её владелец. Доверие identity поднимает её
кэшированную запись в дисковый набор; забывание адреса удаляет запись
откуда бы то ни было. Файл, записанный сборкой, персистившей записи пиров
сессий, загружается без этих строк и при первом сохранении переписывается
без них; контакты и их записи не трогаются. Кэш отдаёт число записей, байты,
вытеснения и истечения в `getResourceBreakdown`
(`knowledge/identity_record_cache*`).

### 5. Backup identity

При загрузке старого локального файла identity без ключа X25519
ключ выводится из Ed25519 seed тем же способом, что при восстановлении
из одного seed. Обновление сохраняет подписывающую identity и нижнюю
границу номера записи. Если ключ X25519 уже есть в файле, используется он.

Файл identity хранит оба приватных ключа. Versioned **full backup** несёт
оба ключа плюс seq записи:

```json
{
  "version": 1,
  "private_key": "base64 ed25519",
  "box_private_key": "base64 x25519",
  "address": "40hex (перекрёстная проверка целостности)",
  "record_seq": 3
}
```

Импорт восстанавливает оба ключа в точности; адрес выводится заново и
сверяется с сохранённым; `record_seq` — НИЖНЯЯ граница: первая запись после
восстановления выпускается выше неё. Неизвестная версия backup-а — типизированный
reject.

Если backup относится к ключу подписи работающего узла, локальное
восстановление также сохраняет известную узлу границу и номер уже
выпущенной собственной записи. Повторное восстановление до перезапуска
сохраняет границу из установленного файла identity, если файл прошёл
проверку и ключ подписи совпадает. Ответ сообщает сохранённую границу.
При восстановлении на другом узле копия всё ещё может предшествовать
записям, известным пирам.

Пользовательская поверхность — ТОЛЬКО-ЛОКАЛЬНАЯ RPC-пара
`identity_backup` / `identity_restore` (консольные команды
`identityBackup <name>` / `identityRestore <name> [prior-record-name]`). Здесь держатся три
отдельных обещания, и каждое закреплено кодом, а не договорённостью.

**Ключевой материал не пересекает границу RPC.** Оба фрейма несут
`backup_name`. При восстановлении можно передать `prior_record_name`.
Ответ сообщает имя backup, адрес, сохранённую границу и предупреждения.

При переносе на другой узел положите самую свежую доступную подписанную
запись владельца в каталог бэкапов этого узла. Файл содержит JSON-объект
`{v, body, sig}` размером до 2900 байт. Подпись проверяется для
восстановленного ключа и сети протокола. Из записи используется только
номер, который может поднять нижнюю границу. Если явно указанный файл
не читается или запись не проходит проверку, восстановление останавливается
до замены identity. Без этого аргумента применяются границы из backup
и доступного локального состояния. Если после выбранной границы нельзя
выпустить следующий номер, установленный identity-файл сохраняется.
При переходе на другой ключ подписи
без записи ответ предупреждает, что пиры могут отклонить восстановленный
номер. Оператор может повторить восстановление с более свежим backup
или подписанной записью. Для legacy-восстановления это предупреждение
выводится вместе с предупреждением о производном box-ключе.

Если исходный узел недоступен, возьмите запись из trust store узла,
который успел сохранить её на диск. Укажите адрес восстанавливаемой
identity и сеть, затем перенесите только `prior.json` в каталог бэкапов
и выполните `identityRestore backup.json prior.json`. Запись из
session cache на диске отсутствует, а сохранённая запись может
уступать по номеру записи у другого пира.
[Команда выгрузки сохранённой записи](#export-a-prior-record-from-a-surviving-node).

**Путь выбирает не вызывающий.** Имя выбирает файл внутри собственного
каталога бэкапов узла — `<data dir>/identity-backups`, выведенного из
`config.Node.EffectiveIdentityBackupDir`, — и больше ничего. Путь из
запроса был бы примитивом «записать куда угодно» при backup-е и «прочитать
что угодно» при restore, и никакая аутентификация не делает такое
безопасным. Имена проходят белый список
(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`), поэтому `/`, `\`, `..`, абсолютные
пути, ведущая точка и ведущий дефис отвергаются до любого касания диска;
DOS-имена устройств (`con`, `nul`, `com1`…) отвергаются отдельно — на
Windows они разрешаются в устройство независимо от каталога и расширения.

Закрыты три побега, и ни один не покрывает другой. ИМЯ не может выйти из
каталога (белый список). КАТАЛОГ не может оказаться в другом месте: он
резолвится через `EvalSymlinks` и сравнивается с разрешённым data dir
**до** смены прав и до открытия любого файла — разрешить путь и затем
довериться результату не является проверкой, а сделать это после `chmod`
значит, что `chmod` уже поменял права чужому каталогу. ЗАПИСЬ внутри не
может указывать наружу: каждая проверяется `Lstat`-ом, подложенная ссылка
отвергается, а не разыменовывается. В ответе возвращается имя, а не
абсолютный путь — и в ошибках тоже: `os` отдаёт `*fs.PathError` с
абсолютным именем файла внутри, поэтому запрос несуществующего бэкапа
раньше отвечал data-каталогом узла.

Временный файл, через который ложится бэкап, уникален (`os.CreateTemp`) и
имеет префикс `.corsa-secret-` — форму, которую белый список имён
отвергает. Схема `<имя>.tmp` ставила служебное имя в то же пространство,
что и пользовательское: запись бэкапа `recovery` удаляла существующий
бэкап `recovery.tmp` как устаревший временный, и конкурентность для этого
не требовалась. Осиротевшие после краха файлы подметаются по тому же
префиксу — удалять по нему безопасно ровно потому, что валидный бэкап его
иметь не может.

**«Local-only» — это политика, а не комментарий.** Обе команды
зарегистрированы с `rpc.TransportLoopbackOnly`: HTTP-вызов обязан прийти с
loopback-сокета И слушатель обязан требовать учётные данные. Проверяется
РЕАЛЬНЫЙ socket-адрес пира, а не заголовки проксирования — их пишет сам
клиент. Проверка loopback отвечает только на вопрос «вызывающий на этой
машине?»; требование аутентификации отвечает на «вызывающий — это тот
пользователь», потому что любой другой локальный процесс тоже на этой
машине. Внутрипроцессные вызовы (десктопная консоль) не затронуты: они не
проходят через HTTP-слой.

Сам backup ложится через СВЕЖИЙ owner-only временный файл (0600 через
`O_EXCL`; на Windows дополнительно защищённый owner-only DACL — NTFS
игнорирует mode-биты) с последующим атомарным rename: существующий файл с
более широкими правами не видит ни одного секретного байта, а
переименованный файл сохраняет ограниченный доступ временного, каким бы ни
был режим старого. Каталог бэкапов создаётся с 0700 и ужимается при каждом
вызове: `MkdirAll` не трогает права существующего каталога, а читаемый
каталог раздаёт имена файлов. Restore заменяет ФАЙЛ identity и отвечает
`restart_required` — работающий узел держит in-memory identity до
перезапуска приложения. Вход restore, не являющийся JSON-объектом, идёт по
легаси-ветке голого Ed25519-ключа, и ответ тогда несёт `box_key_derived` с
предупреждением §5 дословно; порченый или будущей версии JSON-backup —
типизированный reject, а не тихая перепопытка как легаси-ключ.

Консоль Desktop и `corsa-cli` показывают ответ восстановления в JSON.
Проверьте `restart_required`, поле `record_seq`, если оно есть, и
предупреждение `warning`. Для `corsa-cli` используйте локальный RPC
с аутентификацией.

**Легаси-ветка** — импорт из одного Ed25519-ключа — сохранена: адрес
переживает восстановление, но box-ключ деривируется из seed-а и может не
совпасть со случайно сгенерированным исходным. Восстановленное значение
несёт явный флаг (`BoxKeyDerived`), и UI обязан предупредить: адрес
сохранится, ключ шифрования сменится.

Файлы identity и trust store пишутся через write-temp-then-rename: крах
посреди записи не должен оставить усечённый файл ключей.

### 6. Типы датаграмм discovery

У discovery нет своей wire-команды: он регистрирует три `dtype` на плоскости
датаграмм (`docs/protocol/datagram.md`) и описывает только их payload-ы. Все
три объявляются в поле `dtypes` рукопожатия и в self-record.

| `dtype` | `mode` | `class` | cap payload | смысл |
|---|---|---|---|---|
| `get_identity` | `request` | `control` | 512 Б | запрос ключей; `dst` — искомая identity, `src` — одноразовый ярлык попытки |
| `post_identity` | `response` | `control` | 3276 Б | ответ владельца по reverse-состоянию; парный к `get_identity` |
| `push_identity` | `routed`, `ttl = 1` | `control` | cap класса | своя запись пиру сессии; обязательный транспортный `auth` |

Типа `cached_identity` нет и не будет: продуктовое решение закрыло его
открытый вопрос выпилом. Исходный механизм — ответ промежуточного узла из
собственного кэша — умер вместе с транзитными перехватчиками, а пересборка
адресным endpoint-to-endpoint запросом признана не стоящей временного
подпротокола: транзит старой сети и так доносит lookup до адресата не
глядя, поэтому authoritative-путь работает сквозь смешанную эру как есть, а
саму эру покрывают нетронутая эпидемика `fetch_contacts` и `corsa:`-ссылки
— до выпила моста за новым обязательным протокольным floor-ом.

**Отвечает только адресат.** Транзит не открывает payload; прямой пир цели,
держащий её запись от initial push, обязан переслать чужой `get_identity`,
а не ответить.

**Payload `get_identity`** (`{v, required?, min_seq?, target_proof?,
requester?, requester_issued_at?, requester_sig?}`): `v` обязателен и строго
1; адресат, не понимающий `v` или имя из `required`, обязан МОЛЧАТЬ —
фрейма отказа нет, тишина лечится ретраем инициатора. `min_seq` проверяет
инициатор по полученной записи, никогда не ответчик. Установка
`target_proof` обязывает билдера включить `"target_proof"` в `required`.
Тройка requester опциональна и неделима: requester без валидной подписи и
времени роняет весь payload; цель отвергает подпись вне окна ±5 минут и
держит дедуп ярлыков на длину окна.
`requester_sig = ed25519(sk, "corsa-lookup-requester-v1" || 0x00 ||
uint16be(len(net)) || net || attempt_id(20) || issued_at(u64be) ||
requester(20) || dst(20))` — адреса подписываются сырыми байтами.

**Поддержка подписанных квитанций.** Отправитель DM может включить
`signed_direct_receipts_v1` в `required` вместе с `target_proof`.
Адресат с активной поддержкой квитанций отвечает обычным target proof.
Отправитель сверяет доказательство с точным запросом возможности,
identity и box-ключом, выбранным для сообщения. Старый адресат молчит
при неизвестном требовании. Сохранённой записи identity или ответа на
обычный lookup недостаточно для подтверждения поддержки.

**Живой вопрос о записи.** Чтобы узнать, какую запись собственный узел
контакта называет своей прямо сейчас, — это нужно выбору послойного
шифрования ([layered-encryption.md](layered-encryption.md) §18), — узел
отправляет один `get_identity` с `target_proof` и больше ничем в
`required`: на проводе это обычный lookup, на который отвечает любая
сборка с поиском идентичности. Спрашивающий регистрирует новую метку до
отправки кадра, и его авторизатор post_identity сверяет ответ с этим
вопросом — запись цели, доказательство цели над меткой, точными байтами
запроса и записью — до того, как ответ займёт обратный слот; проверка
побочных эффектов не имеет. Доказанный ответ сливается в хранилище
доверия как любая проверенная запись и считается живым, только пока это
лучшая запись в хранилище. Пересланная или сохранённая запись живым
ответом не бывает никогда. Вопрос ждёт 2 секунды; отсутствие ответа —
не сигнал.

**`sealed` — заявка liveness-пробы.** Опциональна, непрозрачна для транзита, и
именно она отделяет пробу присутствия от публичного lookup. Запрос БЕЗ неё
отвечается ровно так, как описано выше; запрос С ней отвечается, только если
заявка проверилась, иначе — молчание, а не отказ: отказ подтвердил бы, что
идентичность существует. Поэтому её отсутствие ничего не меняет ни для одного
существующего инициатора, и резолвер identity её не отправляет.

Поле — байтовая конкатенация `ephemeral_pub(32) || nonce(12) || ciphertext`,
X25519+AES-GCM бокс на box-ключ цели под меткой
`"corsa-liveness-probe-v1|" || dst`. Открытый текст — `{asker, epoch, token}`:
40-hex отпечаток спрашивающего, номер эпохи и 16-байтовый токен взаимности.
Спрашивающий назван ВНУТРИ шифротекста, а не в тройке `requester`, намеренно:
открытый requester опубликовал бы пару (спрашивающий, цель) каждому хопу —
утечка сильнее, чем у режима `routed`, которого эта плоскость избегает ровно
поэтому.

`token = HMAC-SHA256(K, epoch_u64be || attempt_id(20))[0:16]`, где
`K = HKDF-SHA256(ikm = X25519(sk_asker, pk_target), salt = net,
info = "corsa-liveness-token-v1|" || net || asker || target)[0:32]`, адреса в
40-hex форме. Обе стороны выводят один и тот же `K` из зеркальной пары ключей.
`epoch = floor(unix_seconds / 600)`; проверяющий принимает текущую эпоху и обе
соседние, потому что часы сторон не согласуются. Направление входит в `info`,
поэтому токен A→B не проверяется как B→A; `net` входит и в salt, и в `info`,
поэтому заявка, перехваченная в одной сети, не проверится в другой; **`attempt_id`
входит в MAC**, поэтому заявка годится ровно для одного запроса — без этого
транзит скопировал бы шифротекст в собственный `get_identity` со своим label и
собирал бы proof до конца окна эпох.

Цель проверяет так: ищет названного спрашивающего в СВОИХ контактах, берёт
сохранённый box-ключ этого контакта и пересчитывает токен. Чужой изготовить его
не может, и один контакт не может воспользоваться именем другого — MAC ключуется
приватным ключом спрашивающего, которого у него нет. Байт-вектор:
`internal/core/protocol/liveness_token_test.go`. Полный контракт: `presence.md`.

**Payload `post_identity`** (`{v, record, target_proof?}`): запись
обязательна и вкладывается обычным JSON-объектом.
`target_proof = ed25519(sk_target, "corsa-target-proof-v1" || 0x00 ||
uint16be(len(net)) || net || attempt_id(20) || sha256(request_payload_bytes)
|| sha256(record_body || record_sig))`. Доказательство привязывает ответ к
одной попытке (нет реплея), одному вопросу (хеш тех самых байт запроса,
сохранённых инициатором для попытки) и одной записи (нет подмены под
валидным доказательством). Проверяет его только инициатор; невалидное
доказательство стоит одной попытки и не даёт ban — сосед мог быть честным
транзитом чужого мусора. Байт-точные тест-векторы обеих подписей закреплены
в `internal/core/protocol/identity_discovery_test.go`.

**`push_identity`** (`{v, record}`) едет по подписанной routed-плоскости с
`ttl = 1`. Сразу после auth каждая сторона datagram-способной сессии шлёт
свою запись (initial push); пир, не объявивший плоскость или тип,
пропускается молча, а ошибка enqueue на способной сессии закрывает её —
handshake реконнекта разнесёт запись заново. Приём гейтится авторизационным
хуком ДО занятия анти-реплей-слота, на сильнейшем уровне, который даёт
направление: верифицированный подписант кадра обязан совпасть с адресом
внутри записи, и предъявляемая сессией identity — тоже. Session-auth
односторонний (инициатор → ответчик), поэтому на набранной сессии
предъявленная identity — установленный клейм сессии, а не доказательство;
отказ там отверг бы обязательный initial push на половине каждого обмена; на
направлении с доказанным соседом проверка — ровно сессионное правило
дизайна. Исходы merge: больший seq замещает, duplicate и stale — тихие
no-op, конфликт одинакового seq закрывает сессию (владелец обязан бампнуть
seq), повторное нарушение rate-limit (пол: один push в минуту на сессию,
ключ — пир + соединение, чтобы обязательный initial push после реконнекта
не наследовал нарушения прошлой сессии) в одном окне — тоже закрытие. Записи от пиров сессий держатся как
session memory дизайна — ограниченный memory-only кэш §4 — и не
персистятся; вносимую этим несвежесть покрывают seq-гейт и правила свежести
подтверждений §6.1 транспортной спеки.

**Движок инициатора** (single-flight на цель, cooldown 30 с после
терминала): фаза 1 шлёт на t = 0/1/4/12/32 с со свежим 20-байтовым ярлыком
на попытку, затем финальное ожидание 45 с завершается на t = 77 с
прогресс-флагом `interactive_timeout`; фаза 2 ретраит по 30 с → 1 м → 2 м →
5 м → 11 м (потолок), с капом `CORSA_IDENTITY_LOOKUP_BG_ATTEMPTS` (default
20) и жизнью задачи 7 дней. Каждая попытка требует `target_proof`. Сетевая
попытка уходит только при достижимой цели; загейченный тик всё равно пинает
rate-limited машинерию `route_query_v1`. Первая отправка идёт с
`route_policy: best`; ретраи переключаются на `explore` и избегают прошлого
первого хопа. Одновременно открыто не более 5 окон попыток (по 60 с);
глобальный cap отправок 3 держится только на время синхронного enqueue.
Durable-намерения — строки `(target, reason, created_at, attempts)` в
`identity-intents-<port>.json` (env: `CORSA_IDENTITY_INTENTS_PATH`) — несут
refcount-семантику: снятие одной причины ничего не отменяет, пока живы
другие, и фаза 2 после рестарта пересеивается только из этой таблицы.
Верифицированный ответ завершает resolution на исходах merge inserted /
replaced / duplicate; stale, conflict и запись ниже `min_seq` оставляют её
работать.

**Легаси-мост.** Поведение `fetch_contacts` на проводе не меняется;
поверхность и sync-ноги помечены deprecated (`TODO(fetch-contacts-floor)`)
и выпиливаются только когда мостить станет некого — per-recipient либо за
новым обязательным floor, никогда по телеметрической доле. Per-recipient
отказ действует при установке сессии: fetch, который платила каждая новая
сессия, пропускается, когда welcome пира объявил и `push_identity`, и
`get_identity`, а этот узел сам является discovery-endpoint'ом — факт об
объявленных функциях, читаемый из набора dtypes, фиксированного на сессию
(§6.1), а не выведенный из номера версии. С таким пиром initial push уже
доставил его собственную запись, а любая другая identity — в одном
адресном lookup; что массовый fetch добавлял сверх этого — ключи третьих
лиц, выученные до того, как их кто-то спросил, то есть ровно то накопление,
которое несли ограниченные knowledge-карты. Пир, не объявивший ни одного из
типов, или отсутствующее поле — по-прежнему получает эпидемию. Адресные
ноги восстановления — sync ключей отправителя по DM без ключей, fresh-dial
`syncPeer` — под этот гейт не попадают: они запрашивают одного названного
отправителя по требованию.

#### 6.1 Почему тип запроса виден и чего паддинг не может

Liveness-проба несёт запечатанную заявку взаимности (§6, `sealed`), обычный
lookup — нет. Соблазнительно спрятать разницу, дополнив обе нагрузки до одной
длины. **Здесь это не работает, и причину стоит записать, чтобы не попробовали
снова.**

Слой датаграмм не шифрует — «конфиденциальность содержимого — задача типа»
(docs/protocol/datagram.md §3.6), — а канал под ним везёт JSON-строки по
обычному сокету. Поэтому транзитному хопу ничего не нужно выводить из длины: он
разбирает нагрузку и видит, есть ли там `sealed`. Пассивный наблюдатель на том
же канале видит то же самое. Выравнивание размеров оставляет обоих ровно так же
осведомлёнными, добавляя при этом сотни байт к каждому lookup.

Закрыли бы это две вещи, и обе крупнее, чем правка паддинга:

- **Всегда присутствующее неразличимое поле.** Каждый запрос несёт блок
  `sealed` — настоящую заявку для контакта, непрозрачную пустышку той же длины
  для публичного lookup, — и хоп видит одну и ту же форму в обоих случаях. Это
  требует поднятия порога протокола: цель, которая старше этого правила,
  отвечает на нераскрываемую заявку МОЛЧАНИЕМ (§6, гейт), поэтому публичный
  lookup нового узла к старому просто исчезал бы.
- **Непрозрачная нагрузка.** Если нагрузка запечатана на адресата, хопу нечего
  читать. Это решение «схлопнуть прикладные dtype в непрозрачные», затрагивающее
  все протоколы слоя, а не только discovery.

Паддинг обретает смысл только после одного из этих шагов: лишь тогда появляется
скрытая переменная, которую длина могла бы выдать. До тех пор честная
формулировка — та, что в §7 docs/protocol/presence.md: транзит, видящий `dtype`,
и так знает, что это трафик discovery, а заодно видит и какого он рода.

Что НЕ утекает и паддинга не требует: размер ответа не сообщает вердикт
контакт-гейта, потому что при отказе гейт не отвечает вовсе. Его два исхода —
«ответ» и «молчание», а не две длины.

### 7. RPC и UI

Локальный RPC синхронный и непрерываемый, поэтому на сеть он не блокируется
никогда: `resolve_identity {address}` запускает (или присоединяется —
single-flight на цель) lookup и немедленно возвращает `{resolution_id,
state}`. Смены состояния публикуются в `ebus` топиком
`identity.resolution.changed`, каждый раз с ПОЛНЫМ состоянием четырёх осей:

- **usable** — «ключи применимы прямо сейчас»; переключается первым же
  provisional-источником (эпидемика, corsa:-ссылка), разблокирует отправку,
  ничего не завершает;
- **lifecycle** — `pending → active → succeeded | cancelled | exhausted`,
  плюс прогресс-флаги `interactive_timeout` и `no_route`; `exhausted` при
  `usable=true` — валидный исход;
- **authority** — `none → provisional → authoritative`; последний шаг даёт
  только подписанная запись владельца;
- **dm_available** — `unknown | true | false`, только из записи.

Страховка от потерянного события: нода удерживает последнее состояние
resolution (терминалы 60 с), его читает `resolve_identity_status
{resolution_id}`. Терминал взводит cooldown 30 с, который откладывает
первую ПОПЫТКУ следующей resolution — сама операция открывается сразу со
свежим id. Консольная `resolveIdentity` — единственное место синхронного
ожидания: она опрашивает статус до 8 с до терминала или включения usable.

UI: открытие чата с keyless-identity пинает `resolve_identity`; отправка
разблокируется по `usable ∧ dm_available ≠ false`; keyless-отправка
получает типизированную ошибку «ключи ещё не получены», черновик остаётся в
композере. Действенные состояния доходят до статусной строки: interactive
timeout с подсказкой про corsa:-ссылку, прогресс no-route, успех,
исчерпание без ключей и authoritative-отказ от DM («не принимает личные
сообщения»).

### 8. DM-recovery при смене ключей

На протоколе 33 получатель отбрасывает новое подлинное сообщение, если
не может открыть классическую или внутреннюю копию. Даже на узле без БД оно не попадает во входящие,
историю и список принятых сообщений. Клиент не получает события, автору
не отправляются квитанция и `decrypt_failed`. Читаемую копию с тем же
идентификатором можно принять позже.

Без квитанции автор не отличит устаревший ключ от обрыва связи. Статус остаётся
`sent`. Для обычных сообщений без срока действия число попыток не ограничено.
Интервал повторов растёт до 11 минут. Через 20 секунд без квитанции очередь
пропускает следующее сообщение. Молчание не запускает повторное шифрование
или смену уровня защиты.

Описанное ниже восстановление относится к ранее сохранённым строкам
и уведомлениям от совместимых сборок.

**Типизированные классы ошибок.** Расшифровка dm-v1 различает три
sentinel-класса, и лишь один запускает сетевой recovery: `malformed`
(битые байты/JSON/версия) и `auth-failed` (несовпадение адресов, плохая
подпись) не доказывают ничего об отправителе — notice был бы разменной
клеветой; `sealed-unreadable` (конверт аутентифицирован, ни одна
sealed-часть не открылась) — ПОДТВЕРЖДЁННЫЙ крипто-fail. Все три
поверхности расшифровки — live-событие, превью сайдбара, загрузка истории
— репортят через ОДНУ точку входа менеджера; вход только при
`recipient == self ∧ sender ≠ self`. Отсутствующий ключ отправителя — свой
класс: он пинает lookup, и строка расшифруется локально при следующем
чтении, без notice. Локальные ошибки (RPC, SQLite, IO) — обычный retry,
не recovery.

**Durable-состояние.** Построчные пометки живут в JSON-колонке `metadata`
чатлога (`decrypt_failed`, `decrypt_state: pending_notice → waiting_retry
→ recovered | expired`, `superseded_by`, `retry_root_id` и
`layer_open_outcome` — что помечающий читатель узнал о внешнем слое;
пишется тем же оператором, что и пометка, и копируется в уведомление; см.
[layered-encryption.md](layered-encryption.md) §16) — штатный
безмиграционный путь хранилища; per-peer-таблица задач
(`decrypt_recovery_jobs`) и монотонные established-факты
(`peer_established`) — новые SQLite-таблицы той же базы. Задачи —
per-peer (поколение ключа из нечитаемой строки не вычислить), несут
notice-лесенку (30 с → 11 м), паркуются в `waiting_retry` на 24 ч —
освобождая слот — и живут не более 7 дней. Семидневные часы — ЖЁСТКИЙ
дедлайн с НЕИЗМЕНЯЕМЫМ якорем: durable per-peer строка цикла, создаваемая
при первом подтверждённом сбое цикла (сеется из `decrypt_flagged_at`
самих строк) и удаляемая только когда цикл действительно закончился —
все строки восстановлены либо дедлайн их истёк; проверка отсутствия живых
строк и закрытие — ОДНА транзакция, так что свежий сбой наперегонки с
закрытием сохраняет якорь. Вытеснение её не трогает,
поэтому повторно принятый orphan наследует ИСХОДНЫЕ часы; вывод из живых
строк позволил бы флуду катить часы вперёд, восстанавливая старейшую
строку перед каждым вытеснением. Истечение достигает каждой живой строки
одним statement-ом — не префиксом размера workset — так что ни ротация
вытеснений, ни объём флуда не продлевают сетевую работу дальше «первый
сбой + 7 дней». Рестарт продолжает notice-retry и никогда не
перезапускает lookup.

**Обмен.** Получатель сначала освежает ключи отправителя через lookup с
доказательством — notice, зашифрованный устаревшим ключом, пропал бы
молча. И notice, и повторная отправка гейтятся расходуемым proof-грантом,
привязанным к СОБСТВЕННОМУ lookup-у этого recovery: каждая нога сама
открывает (или присоединяется к) резолюции и запоминает её id, гейт
открывает только authoritative-успешное завершение именно этой резолюции,
и грант расходуется тем единственным действием, которое его запросило —
следующая попытка снова спрашивает сеть, а не едет на результате, который
мог опередить очередную ротацию. Гейт — ПО ПОТРЕБИТЕЛЯМ: задача
receiver-ноги и каждый retry-root sender-ноги взводят собственную запись —
при двусторонней ротации оба могут ждать одну резолюцию, и ни один не
вправе ехать на доказательстве более старого вопроса другого. Завершение
обязано доказывать и СВЕЖИЙ вопрос: резолвер нумерует попытки монотонным
счётчиком поколений (не wall-clock — скачок часов не должен ни
ревалидировать старый вопрос, ни заклинить новые), ответ на взвод несёт
текущее значение счётчика как watermark потребителя, терминальное
состояние называет поколение попытки, чей доказанный ответ закрыл
резолюцию, и гейт потребителя открывается только когда это поколение
превышает ЕГО СОБСТВЕННЫЙ watermark — резолюция, к которой
присоединились, могла задать вопрос до сбоя расшифровки, и доказательство
того вопроса ничего не говорит о ключах после него. Окна свежести нет,
чужие завершения не засчитываются: authoritative-результат другого потока
отвечал на вопрос, заданный ДО этого сбоя, а provisional-знание ключей —
gossip, контакты из заголовков, `push_identity` из третьей сессии — гейт
не открывает вовсе, потому что именно несвежесть такого знания и вызвала
сбой. От (намеренно lossy) шины событий гейт тоже не зависит: каждый
проход планировщика заново опрашивает взведённые, но не выданные
доказательства через `resolve_identity_status` и заново гонит все
отложенные повторные отправки sender-ноги, так что потерянное событие или
терминал, попавший в окно взвода, стоит один тик, а не вечный стоп. С
открытым гейтом получатель шлёт control-DM `decrypt_failed {message_id}`. Отправитель
валидирует notice по СВОЕЙ строке чатлога (`sender = self`, `recipient =`
аутентифицированный отправитель конверта; получатель повтора НИКОГДА не
берётся из notice), освежает ключи цели, расшифровывает собственную
sealed-копию (plaintext нигде не хранится; утрата своего box-ключа —
ручной fallback) и повторяет отправку НОВЫМ message id с `retry_of`
внутри шифруемой части — старый id сидит в дедупе получателя. Терминал
sender-стороны — supersede-ссылка оригинала и chain-штамп повтора —
коммитится ОДНОЙ транзакцией, а неудавшаяся запись повторяется
планировщиком (запись очереди живёт, второй отправки нет), пока не ляжет:
полузаписанный или брошенный терминал вернул бы оригинал в обычный retry
наперегонки с собственным повтором и сбросил бы бюджет цепочки. Падение
процесса терминал тоже не теряет: id повтора минтится ДО отправки и
записывается в durable resend-intent (нет intent-а — нет отправки),
поэтому реконсиляция планировщика проверяет одну ИМЕНОВАННУЮ строку, а не
ищет — есть строка: терминал дописан, intent закрыт; нет строки:
активационный свип ВОССТАНАВЛИВАЕТ задачу отправителя и повторяет
отправку под ТЕМ ЖЕ пред-минченным id, который дедуп получателя
поглощает, если потерянная отправка на самом деле ушла; intent, чей пир
так и не резолвится, стареет по сроку цикла. Intents И ЕСТЬ ограниченный
sender-backlog квотной модели: приём ограничивает их 3 на пира и общим
лимитом 200 слотов с established-резервированием (unknown вытесняются
первыми по LRU, established-intent никогда не вытесняется ради unknown,
отказ — только когда все слоты established), повторный notice по уже
принятому root-у возвращает КАНОНИЧЕСКИЙ intent — сохранённый id, а не
расходящийся свежий, — а АКТИВНЫЕ повторы берут из того же пула 20
активных слотов, что и receiver-batch (отложенные повторы занимают свои
слоты до расчёта размера batch-а): established первыми, unknown не больше
половины. In-flight работа никогда не жертва вытеснения — защищены и
root-ы отложенных повторов, И пиры с идущей notice-попыткой; снимок
защиты и вытеснение сериализованы с каждой активацией одним решением, а
каждая попытка отправки идёт под per-root CLAIM-ом: конкурентное
истечение или очистка откладываются до сброса claim-а, durable intent
перепроверяется внутри него (stale-задача, чей root переприняли под
свежим id, отступает без отправки и не трогая intent нового воплощения)
— повтор не может уйти ни без crash-страховки, ни под разошедшимся id.
Семидневное старение достаёт только НЕ отправленный повтор (недостижимый
пир); тот, чей повтор уже ушёл, должен терминал — ДОЛГ, вынесенный из
активного пула целиком (чистые DB-ретраи сетевой слот не держат) и
ретраящийся до коммита, никогда не истекающий; долг, чей оригинал
удалён, закрывается — замещать больше нечего; после рестарта intent, чей
replacement-строка существует, ВОССТАНАВЛИВАЕТСЯ долгом через тот же
поток — и никогда не трактуется как ожидающий повтор, который заново
доказывал бы и переотправлял уже ушедший id. Каждый приём и каждая
активация идут через один гейт, и кандидаты ОБЕИХ ног обслуживаются в
ЕДИНОМ порядке — каждый established-кандидат раньше любого unknown, а
ВНУТРИ класса обе ноги чередуются по least-recently-served и исполняются
ровно в вычисленном порядке, — так что unknown-работа одной ноги не
может обогнать established-работу другой, а постоянный поток due-jobs не
может заморить старые повторы (никогда не обслуженный job ранжируется
временем приёма — теми же часами, что и intents, — а выбранный повтор
не event-runnable, пока не подошла его позиция). Вытесняемая строка всегда называет своего
пира, поэтому lookup-reasons пира снимаются даже когда строка
принадлежала упавшему процессу и никем не была восстановлена. Бюджет
цепочки считается по `retry_root_id`, свежие id его не обнуляют.
Получатель принимает `retry_of` только для строки, которая действительно
флагнута, от того же аутентифицированного автора, адресована ему и ещё не
замещена; приём замещает оригинал, схлопывает его счётчик непрочитанных
(повтор считается один раз) и закрывает задачу, когда флагнутых строк не
осталось. Приём — как и established-факт расшифрованного входящего —
срабатывает в чекпойнте РАСШИФРОВКИ, общем для всех путей чтения (живое
событие, загрузка истории, превью): повтор, пришедший в фоновый чат или
прочитанный после рестарта, закрывает recovery так же, как в открытом.
Эти пути гоняются друг с другом, поэтому предикат «ещё флагнута и не
замещена» перепроверяется ВНУТРИ транзакции замещения: ссылку пишет ровно
один приём, проигравшие отступают, не тронув строк.

**Квоты.** Активная работа ограничена слотами (20 глобально), и не менее
половины пула зарезервировано за ESTABLISHED-контактами; established —
строгий монотонный факт per-peer, ставится один раз квалифицирующим
событием — своё исходящее сообщение, успешно расшифрованный входящий DM
или ручной импорт — и никогда строкой чатлога или контактом из заголовка:
оба появляются до расшифровки. Исходящий факт срабатывает в чекпойнте
SendDirectMessage, общем для всех поверхностей отправки — композер, RPC,
передача файлов, — а база, созданная до появления таблицы фактов,
засеивается при открытии из исходящих строк истории, так что давние
реальные контакты никогда не стартуют Sybil-вытесняемыми unknown-ами.
Sybil-флуд занимает максимум «неизвестную» половину; recovery реального
контакта стартует в пределах одного прохода планировщика. Проход обслуживает задачи в порядке «дольше всех не
обслуживалась — первой», и задача, которая не смогла действовать (её
proof-грант ещё не пришёл), всё равно продвигает свою отметку
обслуживания — голова очереди уходит в хвост, а не занимает слот проход
за проходом, пока хвост пережидает весь 7-дневный срок. Ограничен и сам
приём: receiver-задачи и sender-intents вместе не превышают 200 — ОДИН
общий backlog, а не 200 на ногу, — с тем же резервированием и там
(unknown-пиры владеют максимум половиной backlog-а, ротация по LRU в
пределах своей доли) и per-peer-границей через обе таблицы (job пира плюс
его intents — не более 3 строк), и лимит проверяется
транзакционно в момент report — репорт сверх лимита вытесняет самую
старую задачу НЕ-established-контакта, а когда все слоты заняты
established-контактами — отклоняется, поэтому флуд нечитаемыми конвертами
не растит таблицу задач неограниченно. Вытеснение (как и любое закрытие
задачи) сообщает жертву, и её lookup-reasons типа recovery отменяются;
ФЛАГИ строк жертвы остаются, и orphan-reconciliation-свип в начале
каждого прохода заново принимает флагнутых пиров без задачи — это
необходимо, потому что флаг строки подавляет повторные report-ы, и сам по
себе ни один поздний report приём бы не повторил. Свип принимает ТОЛЬКО в
свободные слоты и никогда не вытесняет: вытесняющий свип над backlog-ом
полнее лимита ротировал бы задачи туда-сюда каждый проход, сбрасывая
жертвам created_at и 7-дневный срок и лишая попыток всю таблицу — сдвинуть
более старую unknown-задачу может только свежий report о сбое.

### 9. corsa:-ссылки и QR

Офлайн-канал исходного сценария — identity, переданная вне сети:

```
corsa:<address>?v=1&net=<network_id>&pk=<b64url ed25519>&bk=<b64url x25519>&bs=<b64url boxsig>
```

Локальный импорт поддерживает сохранённые ссылки v1
с метками `gazeta-devnet` и `corsa-mainnet`. Обе проходят полную проверку
ключей и попадают в одно хранилище контактов под ID `corsa-mainnet`.
Для своих и проверенных чужих контактов QR-код и копируемая ссылка используют `corsa-mainnet`.
Исключение действует только для метки в ссылке. Подписанные записи требуют
точного совпадения ID.

Импорт — тот же verify-then-import (отпечаток, box-binding), полностью
офлайн. `v` обязателен и строго 1 — неизвестная версия отвергается и
никогда не читается как v1; неизвестные параметры игнорируются (аддитивный
рост). `net` обязателен, безсетевой легаси-формы нет: сама тройка
network-нейтральна (boxsig сеть не покрывает), поэтому параметр — явная
маркировка, а не криптографическая привязка; несовпадение с сетью узла —
reject с понятным объяснением. Границы парсера: URI целиком ≤ 2 КиБ до
любого декодирования; сырая query-строка СНАЧАЛА сплитится по `&` и `=`, и
только затем имена и значения декодируются по отдельности (декодированный
`%26` не должен стать разделителем); канонические дубли имён — reject.
Ссылка ~230–260 байт — QR версии ~10–11 на уровне M; выбор ECC — про
физическое повреждение кода, не про подделку: подпись ловит подмену, но не
восстанавливает затёртые модули. QR-энкодер — без зависимостей
(`internal/core/qrcode`, byte-mode, уровень M, версии 1–14), закреплён
независимым декодером-из-спеки в его тестах.

UI: «Поделиться контактом» у своего профиля рендерит QR и копирует ссылку;
ссылка, вставленная в поиск identity или композер, импортирует контакт
сразу — композер никогда не отправит ключи как текст сообщения. Голый
40-hex продолжает работать через lookup. Та же ссылка, ОТКРЫТАЯ снаружи
приложения — нажатая в браузере или другом мессенджере, — идёт тем же
путём verify-then-import: схема `corsa:` заявлена на всех платформах,
которые собирает этот репозиторий, а сама ссылка — один член семейства,
маршрутизируемого по типу. См. [../deeplinks.md](../deeplinks.md).
