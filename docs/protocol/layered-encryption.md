# Layered encryption: layer keys and the profile 1 outer layer

## English

### Protocol 33 on mainnet

Mainnet requires protocol 33. Both signed copies of a layered DM use `mp2.`.
ML-KEM keys (generation 2), KIDs, the HPKE context and v2 receipts use
`corsa-mainnet`. A generation-one pin still prevents a downgrade. The sender
needs a verified current key to send under the layer. The prior contact
policy and pins are imported transactionally on first write.

#### Local history and upgrade

Before upgrading, stop Corsa and back up the profile. Storage version 0011
marks the new history format. Restore the entire backup to roll back.
Each endpoint verifies the original signature and opens its own copy before
accepting a new DM. An unreadable incoming DM gets no history row or delivery
confirmation. The sender retains the signed transport envelope only while
delivery needs it. Relays do not archive transit messages as their own.

A `hist1.` row holds one local copy protected by X25519/AES-GCM and ML-KEM-768
on mainnet generation 2, including for classic transport. The original level
of protection, receipt policy and fingerprint travel inside the encrypted
record. The owner signs the full message reference and sealed copy under a
local domain. This authenticates local storage. Independent verification of
the original sender's signature requires the original envelope. A local
record cannot be sent as a DM or used to select a new receipt fingerprint.

Before retries start, startup processes existing rows in batches. It reads
`lp1.` and `mp1.` with the original keys, then seals, reopens and compares
the local copy before replacing the unchanged row. Unknown or unreadable
old data stays intact for recovery. Unconfirmed generation-one sends become
undeliverable (`no_signed_receipt`) instead of replaying obsolete bytes.
Current sends keep their exact bytes until settled. Pending `pd1.` rows
are resealed as `pd2.` with the same protection decision. The prefix tables
below also describe historical encodings for import.

### 1. Status

**Read and sent.** This page fixes the byte-level contract of the post-quantum outer layer: how a
layer key is derived from the identity, how the ciphertext context is built, how the sealed result
is encoded, and how a direct-message envelope of profile 1 is built and read (§11–§14). The code
implementing it lives in `internal/core/domain/layer.go`, `internal/core/identity/layer.go`,
`internal/crypto/layered` and `internal/core/directmsg`.

- **Reading is on.** The node and the application read every `dm-v1` envelope through one
  `EnvelopeReader` bound to the node's network: a profile-1 message addressed to this node, or the
  author's own copy, is admitted, stored and shown like a classic one, and is confirmed only by a
  signed receipt (§15).
- **Sending is on in Desktop and the SDK.** Every direct message the application sends passes one
  protection gate, which seals it under both layers to the contact's pinned key, classic where the
  contact has no layer, or holds it (§19). Control DMs, receipts and envelopes a client hands the
  node ready-made over RPC are not gated and stay classic ([encryption.md](../encryption.md)).
- **A refusal settles the message.** A final refusal (§15) sends the author a `layer_rejected`
  control DM (§16). The author verifies it, settles the message `undeliverable(layer_rejected)` and
  stops its delivery (§20, "Terminal status on the author's side").
- **Decrypt recovery knows the layer.** A `decrypt_failed` notice names what the recipient learned
  about the outer layer, and the author never answers a notice about a layered message with a
  classic re-send (§16). A notice without the outcome — sent by a build that cannot read the layer —
  settles every layered message still sent to that contact `undeliverable(unreadable_by_recipient)`
  and marks the contact downgraded (§20). A live answer of the contact's own node without the layer,
  above the seq the requirement was set at — a lookup's answer or its `push_identity` over its own
  session — does the same (§18, §20).
- **Layer keys are published and can be fetched.** A node that accepts direct messages announces
  its layer key of generation 2 in the `layer_keys` field of its own identity record, answers the
  `key_material` datagram with that key, and can fetch a contact's key by the kid of the contact's
  record (§17). The send path stores a contact's announced key as the cached key of its
  requirement (§18, §19).
- **The schema.** Migration `0010` adds the two delivery statuses
  of a layered send — `awaiting_key` (held until the recipient's layer key is known) and
  `undeliverable` (terminal, with its reason) — and the per-contact layer requirement with its
  write-once key pins ([storage.md](../storage.md), [chatlog.md](../chatlog.md)). Status changes
  follow one transition table instead of a rank. The send path writes the requirement tables (§19).
  A plain text message the gate holds is stored as an `awaiting_key` row (§20). `undeliverable` is
  written with `no_signed_receipt` by the limit on unsigned receipts, with `pending_open_failed`,
  `recipient_refused_dm` and `file_missing` by the queue of pending messages, and with `layer_rejected` and
  `unreadable_by_recipient` by the author's settlement of its recipient's notices (§20). The migration is irreversible
  for an installation.
- **The decision is called by the send path.** The merge rules of a contact's layer requirement,
  the choice between both layers, classic and holding a message, the requirement repository and the
  node's resolution of a contact's key are what the gate runs on (§18, §19). The stop of delivery at
  a terminal status is called by the limit on unsigned receipts and by the author's settlement of a
  notice (§20).
- **Pending messages wait in a queue per recipient.** A plain text message sent through the router
  (the Desktop composer, the RPC `sendDm`) or `DesktopClient.SendDirectMessage` that the gate holds
  is sealed locally into an `awaiting_key` row instead of failing — from every send path: the router,
  `DesktopClient.SendDirectMessage`, the SDK's `SendDirectMessage`, file announces and the recovery
  re-send. The router drains each recipient's queue head first once the key is known and puts every
  envelope into its row in place through the node's replacement door (§20). Only other commands
  still get `ErrLayerKeyPending` while messages to the recipient wait, so nothing overtakes them.
- **Unsigned direct receipts have a limit.** An unsigned delivered receipt for a
  `layered_strict` message is refused (§15) and, over the recipient's proved session, counted; at
  the limit the message settles `undeliverable(no_signed_receipt)`, its delivery stops, and a late
  signed receipt still moves it to delivered (§20). Desktop shows a terminal status as "not
  delivered" or "not sent" by whether the message reached the network, and names the reason in the
  message menu (§21).
- Metadata keys new on disk: the receipt policy key of a stored message (§15),
  `layer_open_outcome` of a row flagged unreadable (§16), which recovery also back-fills on a row
  an older build flagged without it, the tally of unsigned receipts with the reason of a settled
  row, `unreadable_reported` on a confirmed row its recipient reported unreadable afterwards and
  `pending_decision` of a pending row (§20), and `classic_reason`, `layer_key_conflict` and
  `send_without_layer` of an own row (§21) ([chatlog.md](../chatlog.md)). The identity file and the backup format are unchanged.

Every value on this page is nevertheless frozen from now on: the test vectors listed in §9 pin it,
because once a node starts reading `lp1.` data, the history it stores is readable only with exactly
this derivation and this context.

### 2. Model

A message is encrypted in **layers**. A layer is an independent bytes-to-bytes transformation with
its own **kind** and its own source of keys; it knows nothing about what is inside or outside it.

| Kind | Name | Keys |
| --- | --- | --- |
| `0` | classic | the existing `dm-v1` encryption (X25519 + AES-256-GCM), keyed by the identity record's box key |
| `1` | ML-KEM-768 | HPKE with ML-KEM-768, keys derived from the identity seed per generation (§3) |

A **profile** is an entry of a closed registry: an ordered list of layers (innermost first) and the
prefix that marks it on the wire. Profiles are identified, not ranked.

| Profile | Layers (innermost first) | Wire prefix |
| --- | --- | --- |
| `1` | `[kind 0, kind 1]` | `lp1.` |

Any other profile number is invalid. The **layer index** of a kind is its zero-based position in the
profile's list: in profile 1, kind 0 has index 0 and kind 1 has index 1.

A message has two encrypted **copies**, identified by **role**: `1` — the recipient's copy,
`2` — the author's own copy. Zero is not a role.

A **generation** (`gen`) is the index of a derived layer key: an unsigned integer, the first is 1,
the protocol range is `1 ≤ gen ≤ 2^32`. Each build accepts generations up to its compile-time
constant `MaxSupportedLayerGen` (currently **2**), independent of what the identity publishes. A
generation outside the protocol range is malformed; one above `MaxSupportedLayerGen` is a
well-formed value this build does not read. Both are refused before any key is derived.

### 3. Layer key derivation (kind 1)

```
seed_gen = HKDF-SHA-256(
    IKM  = Ed25519 seed (32 bytes, the private key's seed),
    salt = "corsa-layer-keygen-salt-v1",
    info = "corsa-layer-keygen-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ kind(1) ∥ kem_id(u16be) ∥ gen(u64be),
    L    = 64)
dk  = ML-KEM-768 decapsulation key from the 64-byte FIPS 203 seed seed_gen (d ∥ z)
ek  = dk's encapsulation key, 1184 bytes
kid = SHA-256(ek), 32 bytes
```

- `network` is the node's network id as UTF-8 bytes: non-empty, valid UTF-8, no byte order mark,
  at most 65 535 bytes; its length prefix counts bytes, not characters.
- `kind` is `0x01`; `kem_id` is the HPKE KEM identifier of ML-KEM-768, `0x0041`. Both are in the
  context, so a different algorithm yields independent keys.
- The key is built from the FIPS 203 seed format, not from the HPKE draft's `DeriveKeyPair`: a
  change of the draft must not change `ek` or `kid`.
- The source is the Ed25519 **seed**, not the signing scalar and not the X25519 box key. HKDF-Extract
  with a constant salt is HMAC(salt, seed); it shares no computation with Ed25519 signing (SHA-512)
  or with the box key derivation (HMAC keyed by `corsa-box-key-derivation-v1`).
- Every copy of the same identity derives the same key for the same `(network, kind, gen)`; the
  key is never stored, only recomputed.

**What leaves the identity.** Only `ek` and `kid` (the public projection `LayerPublicKey`:
`kind`, `gen`, `ek`, `kid`) and the plaintext of a successful open. `seed_gen`, the ML-KEM key, the
HPKE private key built on it (whose serialisation is `seed_gen` itself) and the HKDF PRK never leave
the package and are not cached.

The text form of a `kid` is unpadded base64url, exactly 43 characters, zero trailing bits; any
other spelling — padding, line breaks, the standard alphabet — is refused, so one id has exactly
one spelling. The all-zero id is never valid.

The JSON form of a public layer key (`LayerPublicKey`) is

```
{"kind":1,"gen":1,"ek":"<standard base64 with padding>","kid":"<43 characters of base64url>"}
```

Decoding is fail-closed: a decoded key must pass the same checks as a constructed one — a
registered `kind`, `gen` in the protocol range, a non-empty `ek`, and `kid = SHA-256(ek)` — or the
decoder returns that error. A key read from the network is untrusted input until then.

### 4. HPKE suite

Base mode of HPKE (RFC 9180) with KEM ML-KEM-768 (`0x0041`, draft-ietf-hpke-pq), KDF HKDF-SHA256,
AEAD AES-256-GCM, empty AAD, a single seal per context. `enc` is the ML-KEM ciphertext, 1088 bytes.

Base mode does **not** authenticate the sender. Authorship of a message remains the job of the
message signature; the outer layer only decides who can read.

### 5. Ciphertext context `H`

```
H = tag ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ profile(1) ∥ layer_index(1) ∥ kind(1)
    ∥ from(20) ∥ to(20) ∥ role(1) ∥ gen(u64be) ∥ kid(32) ∥ ephemeral(32) ∥ nonce(12)
info = SHA-256(H)
```

| Field | Value |
| --- | --- |
| `tag` | the subsystem's tag; direct messages use `corsa-layer-data-v1`. Each subsystem that adopts the layer gets its own tag, so one subsystem's ciphertext never opens in another |
| `network` | as in §3 |
| `profile`, `layer_index`, `kind` | the profile number, the zero-based index of the layer in it, the layer kind |
| `from`, `to` | the 20-byte binary author and recipient addresses |
| `role` | `1` recipient's copy, `2` author's copy |
| `gen`, `kid` | the generation and id of the key the copy is sealed to |
| `ephemeral`, `nonce` | the inner layer's X25519 ephemeral public key and AES-GCM nonce of the same copy |

Only authenticated values enter `H`: `from`, `to`, `ephemeral` and `nonce` are covered by the
message signature, `kind` and `gen` are inside the signed blob, and the network, profile, layer
index, role and `kid` are local state of the reader. A value an intermediary could change would let
it make an honest recipient refuse an honest message.

`kid` never travels: the recipient derives its own key for the blob's `gen` and builds `H` from
that key's id, so a blob sealed to any other key fails to open. `info` is the hash of `H` rather
than `H` itself because RFC 9180 allows implementations to bound the length of `info`.

### 6. Blob and the `lp1.` text form

```
blob = kind(1) ∥ gen(u64be) ∥ enc(1088) ∥ outer
outer = AES-256-GCM seal of the inner ciphertext (inner ciphertext ∥ 16-byte tag)
data  = "lp1." ∥ base64url-without-padding(blob)
```

A reader accepts `data` only if all of the following hold, and refuses it before any key is derived
otherwise:

1. it starts with the profile's prefix (`lp1.`, case-sensitive, nothing before it);
2. the rest is canonical unpadded base64url: no padding, no line breaks, no characters outside the
   URL alphabet, zero trailing bits;
3. the decoded blob is at least `1 + 8 + 1088 + 16 = 1113` bytes;
4. `kind` is the profile's outer layer (kind 1 for profile 1);
5. `gen` is in `1 … MaxSupportedLayerGen` of the reading build.

A blob that passes these checks but does not open — another recipient, another context, corrupted
`enc` or `outer` — is a separate failure class from a malformed blob.

### 7. Size

The outer layer adds exactly **1113 bytes** (`1 + 8 + 1088 + 16`) to the inner ciphertext, before
base64url and the four-byte prefix. The text form of a copy is
`4 + ceil((len(inner) + 1113) · 4 / 3)` characters.

### 8. Security notes

- **The seed must never leak.** There is no forward secrecy: whoever holds the Ed25519 seed (for
  example from a backup) can derive every generation and read every stored message.
- **Passive adversary.** The layer protects against recording traffic now and breaking X25519 later.
  Key authenticity still rests on Ed25519; a quantum adversary with active access could substitute
  a key it controls.
- **The KEM comes from a draft standard.** The test vectors of §9 are a hard gate on every Go
  toolchain update: if the derivation or HPKE changes, the gate fails, and the old implementation is
  vendored rather than the new one accepted.
- The signing key cannot move into an HSM or any store that does not expose the seed: the layer
  needs the seed.

### 9. Test vectors and executable checks

| File | Pins |
| --- | --- |
| `internal/core/identity/testdata/layer_keygen_golden.json` | Ed25519 seed + network → HKDF `info`, `seed_gen`, `ek`, `kid` (ASCII and non-ASCII network) |
| `internal/crypto/layered/testdata/layer_open_golden.json` | a full context → `H`, `info`, and a fixed `enc`/`outer` that must keep opening to the stored inner bytes |
| `internal/core/identity/testdata/hpke-pq-mlkem768.json` | the published draft-ietf-hpke-pq vector for `kem_id 0x0041` (copied from Go's `crypto/hpke` testdata with its licence): key from seed, decapsulation, key schedule, exports. Its AEAD is AES-128-GCM, so the AES-256-GCM pairing is covered by the golden vectors |

The golden files were generated once and are never regenerated; the HKDF output and `H` in them
were cross-checked against an independent implementation.

**Historical compatibility tests.** Rows about v2.6.72 and step 3 below
describe earlier builds. Mainnet protocol 33 rejects those peer versions.

**End to end and across versions.** In the tests named `TestLayered…` and `TestLayerKeys…` the
message is sealed by a test helper, which fixes its key; everything after the seal is the production
path. The tests named `TestGated…` send through the protection gate and the recipient's queue — the
send path end to end (§19, §20).

| Test | Pins |
| --- | --- |
| `TestLayeredDMLifecycleOverDirectSession` (`internal/core/node`) | two nodes of this build on one direct session: the author fetches the recipient's key over `key_material` by the kid the recipient's record announces, seals to it, the recipient reads the text under profile 1, signed `delivered`, `seen` and `seen_ack` complete, and the author reads its own copy back under profile 1 and `layered_strict` after a restart |
| `TestLayeredDMAcrossReleasedRelay` (build tag `interop`) | the same exchange between two nodes of this build whose only peer is v2.6.72: the release forwards `key_material` in both directions, the `lp1.` envelope and the signed receipts, and the two nodes never touch each other |
| `TestLayeredDMToReleasedRecipient` (build tag `interop`) | v2.6.72 as the recipient: it declares no `key_material`, so `RequestLayerKey` ends with `ErrLayerKeyNotReceived`; an `lp1.` message sealed to it anyway is stored as one it cannot read and answered with an unsigned `delivered`, which the author refuses — the message stays pending and keeps its retry |
| `TestLayerKeysRecordThroughReleasedNode` (build tag `interop`) | v2.6.72 and a record with `layer_keys`: the release merges it from `push_identity` and keeps the session, writes body and signature to its trust store byte for byte, and a third node of this build that reaches the owner only through the release resolves the same bytes, with the same kid (§17) |
| `TestLayerKeysRecordAcrossReleasedRelay` (build tag `interop`) | two nodes of this build behind v2.6.72: the author resolves the recipient's record through the release, fetches the key named by its `layer_keys` over `key_material`, and delivers an `lp1.` message with signed receipts |
| `TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered` (build tag `interop`) | v2.6.72 stores the layered envelope, but its direct reference-only receipt leaves the author's retry active |
| `TestGatedClassicMarkSendsHeldMessageToReleasedRecipient` (build tag `interop`, `node_test`) | the protection gate and the recipient's queue against v2.6.72 that cannot be reached when the message is written: the message waits (`layer_unknown`, the one-off classic offered) and nothing is sent; the "classic until it has keys" mark sends it classic at once, noted `contact_marked_classic`, and once the release comes up it stores an envelope a classic-only reader opens |
| `TestGatedLayeredDMToStepThreeRecipient` (build tag `interop`, `node_test`) | the step-3 recipient (`CORSA_INTEROP_BIN_LAYER_STEP3`) can open the message. Its v1 receipt cannot confirm this envelope |
| `TestGatedClassicDMFromStepThreeSenderAndLayeredReply` (build tag `interop`, `node_test`) | the current node reads a classic message from step 3 and sends a layered reply that step 3 can open |
| `TestGatedSendAfterStepThreeContactRolledBackToRelease` (build tag `interop`, `node_test`) | after step 3 rolls back to v2.6.72, a live higher-sequence record without layer keys settles both outstanding messages as `unreadable_by_recipient`. The next message waits for a decision |
| `TestLayeredDMArtifactsCarryNoSecret` (`internal/core/rpc`) | two running nodes with their databases, clients, routers and RPC tables: the answers of `sendDm`, the mark and release commands and the history commands, the `lp1.` envelopes inside them (decoded), both identity records, every table and file of both data directories (`pd1.` rows, metadata), the protection view and the send echo under every format verb, and every log line at trace level carry no signing key, seed, box key, layer key PRK or `seed_gen` (the ML-KEM decapsulation key in its 64-byte form) and no pending seal key, in any encoding, the decimal one included |

**Older recipients.** v2.6.72 can store a layered message without opening it. Its direct signature
covers only the reference. The step-3 build can open the message but uses the same old signature.
Neither signature confirms a layered envelope in this release. A v2.6.72 intermediary can still forward
a protected receipt between upgraded endpoints. Classic messages keep their existing receipt rules.
A relayed receipt or a rejected v1 signature does not advance the unsigned receipt counter (§20).
Delivery may stay pending through the retry budget.

A released `corsa-node` does not run the application's decrypt recovery, so it never sends
`decrypt_failed`; a released application does, without `layer_open_outcome`, and that notice is
read as Absent (§16). How to run the release checks:
[session_v2.md](session_v2.md#running-the-compatibility-check-against-released-builds).

### 10. Code

- `internal/core/domain/layer.go` — `LayerKind`, `LayerGeneration`, `MaxSupportedLayerGen`,
  `LayerKeyID`, `LayerPublicKey`, `LayerProfileID`, `LayerRole`, the network segment encoder.
- `internal/core/identity/layer.go` — `(*Identity).LayerEncapsulationKey`, `(*Identity).OpenLayer`.
- `internal/crypto/layered` — `H`, `Seal`, `Open`, blob parsing; opening goes through the `Opener`
  interface, which the identity implements. `Open` does not bound the size of its input: the size
  belongs to the message that carries it and is checked by the caller first (§12).
- `internal/core/directmsg` — the profile-1 envelope: `EncryptLayeredForMessage`, `EnvelopeReader`,
  `ClassicEnvelopeReader`, `InspectEnvelope`, `SealedUnreadableOutcome` (§11–§14, §16).
  `EncryptLayeredForMessage` has exactly one production caller, the seal of the protection gate
  (`sealLayeredDM`, §19), and `TestLayeredSendHasOneProductionCaller` keeps it so: a second caller
  anywhere in the module fails it. Tests of other packages use it to build real layered envelopes.
- `internal/core/node/layer_rejection.go` — the refused-envelope set and the notice budget (§16).
- `internal/core/domain/layer_keys.go` — `LayerKeyAnnouncement`, `RecordLayerKeys` and its states,
  `DecideLayerKeyPin` (§17).
- `internal/core/protocol/key_material.go` — the `key_material` payloads;
  `internal/core/protocol/identity_record_layer_keys.go` — reading `layer_keys` (§17).
- `internal/core/node/layer_key_exchange.go` — answering `key_material` and `RequestLayerKey` (§17).
- `internal/core/node/self_record.go` — the `layer_keys` policy of the build and the own record that
  states it; `internal/core/protocol/identity_record_layer_keys.go` also issues the field (§17).
- `internal/core/service/dm_router_layer_recovery.go` — the author's side of `layer_rejected` and of
  `decrypt_failed` about a layered message (§16); `dm_router_terminal_status.go` — the terminal
  statuses they set, the stop of delivery and the announcement (§20).
- `internal/core/domain/contact_layer_requirement.go`, `layer_key_resolution.go` — the requirement,
  its pins, `LayerKeyRequest` and `LayerKeyResult` (§18).
- `internal/core/layerrequirement` — the requirement repository (§18, [storage.md](../storage.md)).
- `internal/core/service/contact_layer_requirement_rules.go`, `contact_layer_requirement_recorder.go`,
  `dm_protection_decision.go` — the merge rules, their application to the store, the choice of
  protection (§18).
- `internal/core/node/layer_key_resolver.go` — `VerifiedRecord`, `EnsureLayerKey`, `OwnLayerKey`,
  `LayerNetwork`; `internal/core/node/delivery_stop.go` — `StopOutgoingDelivery` (§18).
- `internal/core/domain/pending_dm.go`, `internal/core/identity/pending.go` — the decision snapshot
  and the seal of a pending message; `internal/core/node/store_mode.go`, `own_dm_replacement.go`,
  `unsigned_receipt_limit.go` — the store modes, the replacement door and the limit on unsigned
  receipts; `internal/core/service/message_store_adapter.go` — their store side (§20).
- `internal/core/service/dm_protection.go`, `dm_protection_lookups.go` — the protection gate and its
  one resolution per contact; `desktop_dm_protection.go` — the gate the client is built with;
  `dm_router_layer_wait.go` — the router's wait outside the wipe barrier (§19).
- `internal/core/domain/contact_classic_mark.go`, `internal/core/rpc/contact_layer_commands.go`,
  `sdk/contact_layer.go` — the "classic until it has keys" mark across the RPC and the SDK (§18).
- `internal/core/domain/classic_send_reason.go`, `own_send_note.go`, `layer_wait_reason.go`,
  `send_without_layer.go`, `layer_release.go`, `undeliverable_reason.go` — what the author is shown
  and may choose; `internal/core/chatlog/own_send_note.go` — the note stored with an own row;
  `internal/core/service/contact_protection_view.go`, `own_message_note.go`,
  `contact_layer_release.go`, `dm_router_resend_without_layer.go`, `dm_router_classic_mark_end.go`,
  `peer_doorbell.go`; `internal/core/rpc/contact_layer_release_commands.go`;
  `internal/app/desktop/pq_*.go`, `upgrade_notice.go` — the interface (§21).

Every failure is a sentinel error, distinguishable with `errors.Is`; the text is for humans.

| Error | Meaning |
| --- | --- |
| `domain.ErrInvalidLayerKind`, `ErrInvalidLayerGeneration`, `ErrUnsupportedLayerGeneration`, `ErrInvalidLayerKeyID`, `ErrInvalidLayerPublicKey`, `ErrInvalidLayerProfile`, `ErrInvalidLayerRole` | a field value is malformed; `ErrUnsupportedLayerGeneration` is a well-formed generation above `MaxSupportedLayerGen` |
| `identity.ErrUnsupportedLayerKind` | a registered kind without a derived key (the classic kind) |
| `identity.ErrLayerSigningKeyMissing` | the identity has no complete Ed25519 private key to derive from |
| `domain.ErrLayerCiphertextRejected` | the contract of every layer key holder: the ciphertext did not open under a key the holder does have. Any other failure of the holder is its own (§13) |
| `identity.ErrLayerOpen` | the HPKE open under the derived key failed; wraps `domain.ErrLayerCiphertextRejected` |
| `layered.ErrLayerBindingInvalid` | the caller's context cannot be encoded (tag, profile, role, network, zero address) |
| `layered.ErrLayerKeyInvalid` | `Seal` cannot seal to the recipient key |
| `layered.ErrLayerBlobInvalid` | `data` is not a well-formed blob (§6) |
| `layered.ErrLayerOpenFailed` | a well-formed blob did not open; wraps `identity.ErrLayerOpen` |
| `layered.ErrLayerOpenerFailed` | the key holder failed on its own side: no opener, no complete signing key, a key it cannot derive. Says nothing about the blob |
| `directmsg.ErrLayerEnvelopeInvalid`, `ErrLayerReaderUnavailable`, `ErrEnvelopeTooLarge`, `ErrLayeredSendInvalid` | the envelope classes of §13 and the sending refusals of §11 |
| `protocol.ErrKeyMaterialMalformed`, `ErrKeyMaterialVersionUnsupported`, `ErrKeyMaterialOpMismatch`, `ErrKeyMaterialKindUnsupported` | a `key_material` payload is refused (§17) |
| `node.ErrLayerKeyChannelUnavailable`, `ErrLayerKeyRequestInvalid`, `ErrLayerKeyRequestsBusy`, `ErrLayerKeyRequestFailed`, `ErrLayerKeyNotReceived` | `RequestLayerKey` returned no key (§17); `ErrLayerKeyRequestFailed` is this node failing to form a request, not the caller's mistake |
| `directmsg.ErrMessageTimeMissing` | a seal was asked for a message without `created_at`: no seal reads a clock of its own (§19) |
| `service.ErrLayerKeyPending`, `ErrDMProtectionUnavailable`, `ErrClassicRefusedForRequiredLayer` | the gate sealed nothing: the message is held, the client has no gate, or a classic-only seal was asked for a contact that requires the layer (§19) |
| `domain.ErrContactLayerRequired`, `ErrContactLayerMarkUnavailable` | the "classic until it has keys" mark was refused: the contact's layer is required, or the client has no gate to keep it in (§18); the SDK re-exports them as `sdk.ErrContactLayerRequired`, `sdk.ErrContactLayerMarkUnavailable`, and `service.ErrLayerKeyPending` as `sdk.ErrLayerKeyPending` |
| `identity.ErrPendingOpenFailed`, `ErrPendingContextInvalid`, `ErrPendingSigningKeyMissing`, `domain.ErrInvalidPendingDMDecision`, `protocol.ErrStoreDiscarded` | a pending message did not open for its row, names no row, has no key to derive from, or carries no decision; a replacement found its row gone (§20) |
| `domain.ErrSendWithoutLayerRefused`, `ErrHeldMessageNotFound`, `ErrResendWithoutLayerNotOffered`, `ErrContactLayerNotRequired`, `ErrLayerReleasePreviewStale`, `ErrInvalidLayerReleaseToken`, `ErrInvalidClassicSendReason`, `ErrInvalidUndeliverableReason`, `ErrInvalidLayerWaitReason` | the author's choices of §21 were refused: sending without the layer is not allowed by the policy, the message no longer waits, the resend is not offered for its reason; the release names a contact that is not required, a state that changed since the preview, or no valid token; a stored or decoded reason is not one of its values |

### 11. Direct-message envelope of profile 1

The envelope is the unchanged `dm-v1` envelope of [encryption.md](../encryption.md): `version`,
`from`, `to`, the `recipient` and `sender` copies `{ephemeral, nonce, data}`, and the Ed25519
`signature` over all of them. Profile 1 changes only what the copies contain.

- **Inner plaintext.** The `dm-v1` JSON with `signed_receipts: true` and a mandatory `message_ref`
  `{topic: "dm", id, sender, recipient}`. Profile 1 carries only the `dm` topic; a control command is
  refused at sealing time. `created_at` is supplied by the caller, not read from a clock inside the
  package.
- **Each copy, independently.** The inner layer is the `dm-v1` seal (a fresh X25519 ephemeral key,
  a 12-byte nonce, AES-256-GCM, label `corsa-dm-v1`). Its ciphertext is then sealed by the outer
  layer (§4–§6) with the context: tag `corsa-layer-data-v1`, the network, profile 1, `from`, `to`,
  the copy's role (`1` recipient's copy, `2` author's copy), and the inner ephemeral key and nonce
  of **that** copy. The recipient's copy is sealed to the recipient's layer key; the author's copy
  to the author's own key, which must equal the key the author derives itself for that generation.
  `ephemeral` and `nonce` stay as in `dm-v1`; `data` becomes the `lp1.` text (§6).
- **Signature last.** The `dm-v1` signature is computed after both copies are filled, so it covers
  the outer layer. A relay that does not know the layer verifies and forwards the envelope as any
  other `dm-v1`.
- A message to oneself still has two copies under two roles, sealed to the same key.
- **Size.** The encoded body is measured after sealing and must not exceed 65 536 bytes
  (`MaxRelayMessageBodyBytes`); otherwise nothing is produced (`ErrEnvelopeTooLarge`). The length
  depends only on the length of the inner JSON: 17 137 bytes give a body of 65 535, 17 138 give
  65 538 and are refused (the classic limit is 18 253). Multibyte and escaped characters count by
  their encoded length.

### 12. Classification and reading order

**Classification** works on the parse whose signature was verified, never on the raw bytes: the
prefix lies inside base64url(JSON). Classic `data` is unpadded base64url, whose alphabet has no
`.`, so a `.` in a copy's `data` marks a layered copy, and the text up to and including the first
`.` must be a registered profile prefix.

| Recipient copy | Author copy | Result |
| --- | --- | --- |
| no prefix | no prefix | classic |
| `lp1.` | `lp1.` | profile 1 |
| `mp2.` | `mp2.` | profile 1 · mainnet generation 2 |
| `mp1.` | `mp1.` | profile 1 · `corsa-mainnet` |
| one prefix, or two different, or an unregistered one | | `ErrLayerEnvelopeInvalid` |

**Reading a profile-1 envelope** (`EnvelopeReader`, bound to the node's network) runs these steps
in order; the first failure decides the class:

1. Signature and both addresses — as for every `dm-v1`.
2. Classification.
3. The profile must be one that is read for direct messages (profile 1); any other registered
   profile is `ErrLayerEnvelopeInvalid`.
4. Size of the **signed** form — the canonical re-encoding of the verified parse — at most 65 536
   bytes, before any blob is parsed. The received bytes are not judged: JSON whitespace and line
   breaks in base64url lengthen them without touching the signature, and judging them would let
   transit cause a final refusal. The received body is bounded separately: a `relay_message` body by
   the same 65 536 bytes at admission, a body pushed over a session only by the frame line limit of
   the connection. The check cannot come before the signature: the profile is known only after
   classification, and classic bodies above the limit stay readable on the direct path as before.
5. The frame's topic must be one the profile carries (`dm`), and the frame's id must be present.
6. The copy is chosen by address, never by trying both: `to` reads the recipient's copy (a message
   to oneself too), `from` reads the author's copy, anybody else is refused.
7. The copy's `ephemeral` and `nonce` are decoded (canonical base64url, 32 and 12 bytes), the
   outer layer is opened through the identity's `Opener`, then the inner layer.
8. The sealed `message_ref` must be present and equal `{frame topic, frame id, from, to}`.
9. `signed_receipts` must be `true`.

A profile-1 envelope always requires signed receipts: its receipt policy is `layered_strict` from
the classification alone, including when the inner layer does not open (§15).

The package-level readers (`DecryptForMessage`, `DecryptForIdentity`, `DataEnvelopeReceiptPolicy`,
`VerifyDataEnvelopeForRecipient`) have no network. They read classic envelopes exactly as before and
refuse a layered one with `ErrLayerReaderUnavailable`, which says nothing about the envelope. The
node and the application no longer call them for direct messages; they hold the node's reader.
`VerifyEnvelope` (signature only, used in transit) does not classify.

The application opens a direct message with `EnvelopeReader.OpenForMessage`, which returns the
opened message together with the classification of that same read, so what protected a message is
never learned by a second parse that could disagree with the one that opened it. The application
keeps it on the message as `domain.MessageProtection` — classic, or the layers of a registered
profile, or undetermined — and shows it as the protection mark ([ui.md](../ui.md)). That type is
separate from `EnvelopeProtection` because a `dm-v2` message has no `dm-v1` envelope: it is sealed
once per copy with the classic layer and has no outer layer, so it is shown as classic without
being described as a classic envelope to the receipt rules.

### 13. Failure classes

| Class | When | Who can cause it |
| --- | --- | --- |
| `ErrLayerEnvelopeInvalid` | unregistered profile, different prefixes, signed form over the limit, malformed `ephemeral`/`nonce`/blob, `gen` above `MaxSupportedLayerGen`, outer layer does not open (another key, network, role or corruption), inner payload not a direct message, `signed_receipts` not `true` | only the author: every input is signed or local, which is what makes it a final refusal |
| `ErrSealedUnreadable` | the outer layer opened, the inner did not | the author's view of the recipient's box key is stale — the recoverable class |
| `ErrEnvelopeAuth` | signature or addresses, a topic the profile does not carry, a missing frame id, a reader outside the pair, a missing or different sealed `message_ref` | anybody on the path — never reported to the author |
| `ErrEnvelopeMalformed` | the bytes are not a `dm-v1` envelope | anybody on the path |
| `ErrLayerReaderUnavailable` | a layered envelope read without a network; the layer key holder failed on its own side (`layered.ErrLayerOpenerFailed`: no complete signing key, a key it cannot derive) | the local node — never final: the same envelope may open on the next attempt |

The outer layer's failure is the author's only when the key holder says the ciphertext itself was
rejected (`domain.ErrLayerCiphertextRejected`) or the blob is malformed. A holder that cannot do
its part at all says nothing about what the author signed, and turning it into a final refusal
would let a local fault drop genuine messages for good.

Steps 5 and 6 run before the layers, so an intermediary that changes the frame's topic or empties
its id still produces `ErrEnvelopeAuth`, not a final refusal. An intermediary that replaces the id
with another non-empty one passes those steps: an envelope the author broke is then refused as
`ErrLayerEnvelopeInvalid` under a reference the intermediary chose. That is harmless — the refusal
marks nothing under that reference (§15), and it names the envelope by its fingerprint (§14), which
only the signed content determines.

### 14. Envelope fingerprint

`fingerprint = SHA-256(unsigned ∥ signature)`, where `unsigned` is the canonical JSON the signature
is verified against (the envelope without `signature`) and `signature` is the decoded 64-byte
signature — both taken from the parse that was verified, not from the received bytes.
`InspectEnvelope` returns it together with the classification, and returns it also when the
classification refuses the envelope. The node's admission does not call it: it takes the fingerprint
from its own read (`EnvelopeReader.AdmitDataEnvelope`), so an envelope is verified once on the
receive path. `InspectEnvelope` is the application's classifier of rows it already stores — the
decrypt-recovery notice and the author's own original (§16) — and the tests' oracle.

Transit can re-encode an envelope without touching the signature. Measured behaviour of the
decoder, pinned by tests:

| Variant of a genuine envelope | Outcome |
| --- | --- |
| line breaks in the base64url of the body | accepted, same fingerprint |
| different case of JSON keys | accepted, same fingerprint |
| JSON whitespace | accepted, same fingerprint |
| a duplicated key (the last one wins) | accepted, same fingerprint |
| non-zero trailing bits in the signature text | accepted, same fingerprint |
| any change of a decoded signed string, e.g. an escaped line break inside `data` | refused, `ErrEnvelopeAuth` |

### 15. Admission on the node and the receipt policy

The node holds one `EnvelopeReader`, built once from its network at construction and never
replaced; the application (`DMCrypto`) is given the same reader, so a message is never bound to one
network when admitted and to another when shown. A node without a reader (a struct-literal test
fixture, a client without a node) reads classic envelopes only.

What the node does with a `dm` envelope addressed to itself, by the class of §13:

| Outcome | Row in the chatlog | Receipt | Previous hop | Dedup set |
| --- | --- | --- | --- | --- |
| read (classic or profile 1) | stored | delivered, signed when the policy requires it | acknowledged | marked |
| `ErrSealedUnreadable` | stored, then recovered by the application ([encryption.md](../encryption.md)) | delivered | acknowledged | marked |
| `ErrLayerEnvelopeInvalid` | **none** | **none** | **acknowledged** | **not marked** |
| `ErrEnvelopeAuth`, `ErrEnvelopeMalformed`, `ErrLayerReaderUnavailable` | none | none | refused (`invalid-direct-message-signature`); the sender retries | not marked |

A final refusal leaves no `decrypt_failed` mark either: there is no row to carry it. The previous
hop is acknowledged so it stops retrying a message no attempt will change. The dedup set and the
backlog scan are deliberately untouched: both are keyed by the message reference, which the author
does not sign, so marking it would let a forged frame with a genuine message's id suppress that
message. The refusal is logged as `layered_envelope_refused` with the message id, the sender and
the envelope fingerprint, and counted in `refused_layered_envelopes` of `fetch_network_stats`
([peers.md](peers.md)); a repeat of an envelope already refused is neither logged as a new refusal
nor counted, but the author is notified again (§16). An oversized signed form is in the final class
as `ErrLayerEnvelopeInvalid` (§13): the reader judges the signed form, which transit cannot
lengthen, so only the author makes it too large. `ErrEnvelopeTooLarge` is the sending refusal of
§11 and never reaches admission.

A local reader failure (`ErrLayerReaderUnavailable`) is refused like an invalid signature so the
previous hop keeps the message, and is logged as `dm_envelope_reader_unavailable` with the message
id and the sender so it is not mistaken for a forgery.

Transit is unchanged: a node that is neither the author nor the recipient checks the signature only
and forwards.

**Receipt policy.** Admission records the policy of every direct message it reads, as
`domain.ReceiptSignaturePolicy`:

| Policy | Decided by | Unsigned receipt accepted | Negotiated channel |
| --- | --- | --- | --- |
| `unsigned` | classic `dm-v1` without `signed_receipts` | yes | no |
| `negotiated` | classic `dm-v1` with `signed_receipts` | only over a proved direct session with a build that cannot sign | yes |
| `strict` | `dm-v2` | never | no |
| `layered_strict` | the profile-1 classification alone, without decryption | **never**, the proved-direct relaxation included | yes |

For `layered_strict`, sign `delivered`, `seen` and `seen_ack` with the domain
`corsa-dm-receipt-v2\x00`, a length-prefixed 32-byte SHA-256 digest of the canonical unsigned
envelope followed by its author signature, then the same fields as v1 (network, topic, ID, author,
recipient, status, Unix seconds). Each endpoint derives the digest from its authenticated envelope.
The digest is local and never supplied by a receipt frame. Missing evidence fails closed for this
policy, including after restart. The signature confirms the specified envelope. It cannot guarantee
decryption or prevent suppression by a duplicate ID. No legacy-session exception applies.

An unsigned delivered refused for a `layered_strict` message
over the recipient's own proved session is not only dropped: it is counted towards the limit that
ends the message as `undeliverable(no_signed_receipt)` (§20). The policy is stored with the message on both sides under its
own metadata key ([chatlog.md](../chatlog.md)), so it holds after a restart and does not depend on
the body still opening; a node without a message store (`corsa-node`) keeps it in memory from
admission. A message restored from the outbox takes the stricter of its stored policy and the one
its own envelope reads to; a stored policy that was lost is replaced by the envelope's, and an
envelope that reads to nothing leaves the stored one as it is. A classic envelope states its policy
only inside the sealed copy, so a classic copy that no longer opens reads to nothing as well: it does
not turn a lost stored policy into `unsigned`.

The cost of that choice is explicit. An outbox row whose policy metadata does not parse, and whose
classic copy no longer opens, has no policy at all, and is held to `strict`: an unsigned receipt for
it is refused — from a legacy build over a proved direct session too — so the message is retried
until its delivery deadline even though the recipient may already have it. Reading it as `unsigned`
instead would let a relayed unsigned receipt close a message that may have been `layered_strict`.

Every carrier states its policy: a transit envelope and a broadcast message (`global` and every other
topic that is not a direct message) are `unsigned` — neither owes this node a receipt — and a `dm-v2`
envelope is `strict`. A
value that is not a policy — the zero value, an unknown number, a lost answer — is never read as
`unsigned`: the predicates answer for it as for `strict`, a store refuses to write a row with it
(the message stays with the sender), and an unreadable stored policy reseeds as no policy.

### 16. Refusal notice and decrypt recovery

A recipient that cannot open the classic copy of an authentic new DM
(`ErrSealedUnreadable`) silently drops it. This includes an unreadable inner
copy after the outer layer opened. Even without a database the node sends
no receipt or control notice. The `decrypt_failed` rules below cover existing
history rows and notices from other builds. A final refusal of the outer
layer follows §15 and the separate `layer_rejected` rules.

**`layer_rejected`.** The node that refuses an envelope for good (§15) sends its author the
control command `layer_rejected` ([dm-commands.md](../dm-commands.md)) with the payload
`{message_id, fingerprint}`, `fingerprint` being the envelope fingerprint of §14 in lowercase hex.
It is sent only for a `dm` addressed to this node by somebody else, never for a control DM, and to
the author's box key from knowledge or the verified pair the frame carried. The fingerprint is the
one the admission read computed, so the refused envelope is not verified a second time; the budget
below is spent on the receive path, and the notice is then sealed and sent by a background job, so a
stream of refused envelopes never holds up the session that delivers them. The budget bounds how
fast such jobs start, not how many run at once; at most 4 run at once, and a notice beyond that is
dropped without waiting and without spending budget, so a send path that stops returning holds at
most 4 jobs. A refusal met by a local
`import_message` or `send_message` sends nothing: a local frame did not come from the author, and
its caller is answered with `layered-envelope-refused` instead of `message_known`
([errors.md](errors.md)).

- **Refused set.** The node remembers refused envelopes by their fingerprint alone for 24 hours, at
  most 4096 of them, oldest first out. A repeat inside that window — under the same message id or
  any other — is classified again (the classification is never skipped) but is not logged or counted
  as a new refusal; after it, the same envelope is a new refusal again. The message id is not part of
  the key because it is not signed: whoever holds a refused envelope can replay it under fresh ids,
  and keying by the id turned each replay into a new refusal.
- **Who is told.** The author accepts a notice only under the id it sent, and this node cannot tell
  that id from a replayed one, so every id an envelope arrives under is told, each at most once per 10
  minutes (the author may have missed a notice and keep re-sending). An envelope remembers its last 4
  told ids; an id that left may be told again, so the bound limits memory, not who is told.
- **Budget.** Each author has a bucket of 2 notices refilled at one a minute; it pays only for the
  first notice of each envelope. Every notice, first or later, also spends the bucket of all authors
  together: 20 refilled at one every six seconds. A replay under foreign ids therefore never drains
  its author's bucket and never holds back the genuine id by itself. The shared bucket can be drained
  by anything cheap — replays under fresh ids, refusals from fresh identities — and that is expected:
  it is the cap on what this node sends at all, and draining it delays notices, it does not let
  anything else through. At most 1024 author buckets are kept, and a full map forgets only buckets
  that have refilled completely. A refusal past the budget sends nothing, and the budget is asked
  only once the notice can be sealed: a refusal whose author's box key is not known yet spends
  nothing and marks no id as told, so its repeat is answered once the key is known.
- **Author.** The application accepts the notice only from the recipient of its own row with that
  id, only when the fingerprint equals the fingerprint of its stored envelope, and only when that
  envelope is not classic. Anything else is logged as `layer_rejected_notice_refused` and counted
  as refused. An accepted notice is logged as `layer_rejected_notice_accepted` and counted as
  accepted; each line carries the running count of its kind, which is the only place the count is
  shown. An accepted notice settles the message (§20, "Terminal status on the author's side").

A build that predates the command drops it with the other unknown control commands.

**`decrypt_failed` with the layer outcome.** The notice of decrypt recovery
([identity-lookup.md](identity-lookup.md) §8) carries `layer_open_outcome`:

| Value | Meaning |
| --- | --- |
| `outer_opened` | the envelope is layered, its outer layer opened and the inner did not: the recipient's box key changed |
| `not_layered` | the envelope is classic |
| field absent | a build that predates the field; it cannot read layered envelopes |

The reader that flags a row stores the outcome in the row's metadata (`layer_open_outcome`) in the
same write, and the notice copies it from there. A row flagged by an older build gets `not_layered`
when its envelope is classic and no notice otherwise. Classifying such an envelope needs the
author's key; a key this node does not know yet is what the job's own identity lookup brings, so the
row waits for that lookup and is classified after it, as the classic notice always was. Each attempt
notifies the oldest row that may be owed a notice: a row whose outcome nobody observed is passed
over and never holds back a younger one. A build that predates the field reads the notice by its id
alone.

The author decides from its own stored copy, never from the notice: only an envelope it proves
classic is answered with the classic re-send. A notice about a layered message admits a re-send
only with the outcome `outer_opened` — the recipient's box key changed, its layer key did not — and
that re-send goes under both layers: it requires the layer whatever the contact's state says, so
it is never sealed classic, even after the contact's requirement was released; while the layer
key is not known it waits in the recipient's queue (§20). Any other outcome names a recipient that
could not read a layered re-send either, and nothing is re-sent: without the outcome the
recipient's build cannot read the layer at all, which settles the contact (§20, "Terminal status on
the author's side"); `not_layered` is logged as `decrypt_failed_layered_original_held`. A notice
about a message already settled undeliverable admits no re-send, and a re-send queued before the
settlement retires without a send (`decrypt_recovery_resend_of_settled_retired`). A `dm-v2`
message is not a dm-v1 envelope at all and is recognised by its prefix: a notice about one is logged
as `decrypt_failed_v2_original_held`, a queued re-send of one is retired as
`decrypt_recovery_v2_resend_retired`, and neither is ever re-sent classic — this path never re-sent
one. An own dm-v1 copy that does not classify is logged as `decrypt_recovery_original_unclassified`
and is not re-sent either.

### 17. Key exchange

**Status.** A node publishes `layer_keys` in its own record, answers requests for its own layer
keys and can fetch a contact's key; it reads the `layer_keys` field of identity records. Sending
under two layers is on (§19); a contact's announced keys are pinned and cached in its layer
requirement (§18).

**Announcement in the record.** The owner's signed identity record names its keys in the optional
`layer_keys` field ([identity-lookup.md](identity-lookup.md), §2): `{kind, gen, kid}` per key, where
`kid = SHA-256(ek)` (§3). The record carries the name, not the 1184-byte key, so it stays inside the
body cap, and the signature over the body is what makes `kid` the owner's word.

**Publication.** The node's own record ([identity-lookup.md](identity-lookup.md), §4) carries

```json
"layer_keys": [{"kind": 1, "gen": 2, "kid": "<43 chars base64url>"}]
```

with `kid = SHA-256(ek)` of the ML-KEM-768 key of generation 2 derived from the identity seed for
the node's network (§3) — the very key `key_material` serves, so an announced kid always names a key
the node hands out.

- **The condition is a property of the build.** A build publishes when it reads envelopes of
  profile 1 and confirms them only by signed receipts (§15) — the promise an announced key makes to
  a contact. Of the node's configuration only direct messages count: a record with `dm: false`
  announces no key, as the node serves none. `CORSA_ENABLE_DATAGRAM_V1` is **not** a condition: a
  node that turns the datagram plane off keeps the field, because a record losing it would read to
  its contacts as a downgrade. The policy is a value of the build's self-record spec
  (`selfRecordLayerKeysPolicy` in `internal/core/node/self_record.go`), not a global switch, so both
  directions below are tested.
- **Re-issue.** The stored own record is compared with what the build would issue, the
  `layer_keys` statement included: a record without the field (the first start of a publishing
  build), with another kid, with a damaged field, or with a list naming other keys is re-issued
  under seq+1; a matching one is served as it is.
- **Rollback.** A build that does not publish re-issues a stored record that carries the field
  without it, under seq+1 — it does not keep announcing a key whose promise it may not keep.
  Returning to a publishing build re-issues it with the field again.
- **Point of no return for the network.** Once a node has published, its contacts have seen its
  layer key. A rollback withdraws the field under a higher seq; from the step that makes contacts
  remember announced keys on, such a record reads to them as "this contact has downgraded", not as
  "never had a key". Rolling a published node back is therefore a visible event, not a silent one.
- **Size.** The field with one element adds 86 bytes to the body. The largest record a node
  issues — `dm` with box fields, 8 dtype names of 64 characters, `min_session`, the largest
  `issued_at` and `seq`, and `layer_keys` — is 983 of the 2048-byte body cap (1423 of 2900 for the whole envelope;
  `TestIssuedRecordWithLayerKeysFitsTheBodyCap`). The owner refuses to issue an element a reader
  would count as damage: an invalid element, a generation stated twice, a field over 512 bytes.
- **Not in links.** A `corsa:` link and its QR stay the key triple of
  [identity-lookup.md](identity-lookup.md) §9; neither carries `layer_keys`.

**Historical compatibility with v2.6.72** (the last release that predates the field), on the released binary
(§9): the release parses the record with its unknown field, merges it from `push_identity` without
closing the session, and stores body and signature verbatim — a contact's record lands in its trust
store byte for byte. It never answers `get_identity` with another node's record (only the owner
answers), so a third node reaches the record through it as transit, again byte for byte, with the
signature valid and `layer_keys` read as Declared with the same kid. `key_material` and `lp1.`
messages keep crossing it.

**The datagram.** One type, `key_material`, in the `request` and `response` modes, control class,
`AnswersTo = [key_material]` (it answers itself), sender proof in the payload
([datagram.md](datagram.md)):

| Mode | Header | Payload |
| --- | --- | --- |
| `request` | `src` — a fresh random non-zero 20-byte label, `dst` — the owner, `route_policy` `best` (a retry: `explore`) | `v(1)=1 ∥ op(1)=1 ∥ kind(1) ∥ gen(8, big-endian) ∥ zero padding` |
| `response` | `src` — the owner, `dst` — the label | `v(1)=1 ∥ op(1)=2 ∥ kind(1) ∥ gen(8, big-endian) ∥ ek` |

The length is fixed by `kind` and the request is padded to the response's length — 1195 bytes for
`kind 1` — so the exchange amplifies nothing. Neither direction carries an address of the asker or a
signature: the label binds the answer to the question, and `kid` from the signed record authenticates
`ek`. A payload is read strictly: its exact length, `v`, `op` of its direction, a kind that has keys,
a zero padding and a generation in `1..MaxSupportedLayerGen`; anything else is refused before the
layer takes any slot.

**Answering.** The node answers only a request addressed to itself, with its own key of the asked
generation, derived once at start-up (never per request) — only the public key leaves the
derivation. A node that accepts no direct messages serves no key. An invalid request gets silence.
The answer is rate-limited before it is produced: a bucket per incoming channel (8 at once, then one
per 5 s; at most 1024 buckets, and a full set forgets only buckets that have refilled completely)
and one global bucket (32 at once, then one per second). A limited request fails retryably, so its
replay key is not committed.

**Asking.** `RequestLayerKey(ctx, target, announcement)` takes the `{kind, gen, kid}` the caller read
from the target's verified record. It refuses at once a request that could not be answered (no
target, the node itself, a kind without keys, an unsupported generation, a zero kid). One call sends
at most 3 requests, each under a fresh label registered before the send, waits up to 2 s for each and
pauses about 1 s and 2 s (±25 %) between them; a retry uses `explore` and avoids the first hop the
previous request left through. An answer is accepted only for a label of a call in flight, from the
target that call asked, and only when it parses, matches the kind and generation, hashes to the
expected `kid` and is a valid ML-KEM-768 encapsulation key — all checked before the layer claims the
reverse slot, so a wrong answer costs only the record's probe budget and the next valid answer is
still accepted while a probe is left: the reverse record of a label allows 4 refused answers
([datagram.md](datagram.md) §4.3), and an answer after the fourth refusal is dropped by the layer
even if valid, so the call waits for its next request. An attempt has no deadline of its own: its
labels live exactly as long as the call — about 9 s at most, or less when the caller's context ends —
and are forgotten when the call returns, which also frees their reverse slots. A late answer, after
the call ended, finds no label and changes nothing. At most 16 calls are in flight.

**Metadata, accepted.** The request is not encrypted and travels the ordinary route: every transit
node on the path sees that some node asks `dst` for its layer key — not which node, because `src` is
a fresh random label, but that `dst` is being contacted and, from timing, roughly when a sender is
about to write to it. This is accepted on purpose: the same transit already sees the `get_identity`
lookup that precedes a first message, and hiding the key exchange alone would hide nothing. Without the datagram plane (`CORSA_ENABLE_DATAGRAM_V1` off) nothing is asked or
answered and `RequestLayerKey` fails with `ErrLayerKeyChannelUnavailable`.

**Where the pins live.** Pinning a contact's `kid`, the conflict rule and the cached key live in the
contact's layer requirement (§18). A record reaches it when the send path resolves the contact or
reads the stored record (§18, §19); the lookup and push paths themselves write nothing there.

```mermaid
sequenceDiagram
    participant A as Asker
    participant N as Mesh
    participant B as Owner
    A->>A: read {kind, gen, kid} from B's signed record
    A->>A: register label L for the call
    A->>N: request L → B, kind, gen, padding
    N->>B: request
    B->>B: rate limit (channel, global)
    B-->>N: response B → L, ek (precomputed)
    N-->>A: response
    A->>A: authorize: L in flight, subject B, SHA-256(ek) = kid, ek is a KEM key
    A->>A: handler completes the call
```

key_material: the asker fetches the owner's encapsulation key by the kid of its record

### 18. Contact layer requirement and the choice of protection

**Status.** Implemented, tested and called by the send path of Desktop and the SDK (§19).

**The requirement.** The author keeps one requirement per network, own identity, contact and kind
(`domain.ContactLayerRequirementKey`), in the tables of migration `0010`
([storage.md](../storage.md)): whether the kind is required (never, since a record seq, or released
at a seq), the write-once pins `gen → kid`, a conflict counter, the cached key of the best pinned
generation, the seq the contact downgraded at, the last negative answer (seq and time), the user's
"classic until it has keys" mark and the time of the last check. It is changed only by the merge
rules of `internal/core/service` (`contact_layer_requirement_rules.go`), each applied inside one
transaction over the stored state:

- **A positive record** — a verified record of the contact that lists keys of the kind, from whoever
  holds it — makes the kind required (the seq only grows), pins every listed generation not pinned
  yet (the same kid again changes nothing), clears the "classic until it has keys" mark once the
  kind is required, and stamps the check time. It clears a downgrade only with a seq above it. A
  released requirement comes back only with a record whose seq is above the release; a record at or
  below it requires nothing and leaves the mark as well.
- **A key conflict** — a record that names another kid for a pinned generation — changes nothing but
  the conflict counter (one per record): the record pins nothing and raises nothing. The node logs
  `layer_key_conflict` with the contact and the generation. The pinned key stays the key: a
  generation's key never changes, so the other kid can only be a forgery or a damaged record, and the
  conflict marks the messages sent under the pin instead of blocking them.
- **The key** is cached only as the key of the best pinned generation and only when SHA-256(`ek`) is
  that generation's pin; the check is repeated before every use, not only when the key is stored.
- **A negative answer** is only a live answer of the contact's own node — its answer to a
  `get_identity` with a checked `target_proof`, or its `push_identity` over its own session — whose
  record lists no key of the kind; a holder's record without the kind says nothing. It is kept with its seq and time and
  counts for 24 hours; an answer older than that, or one whose seq is below the best seq known, is
  ignored. Above the seq of the requirement it marks the contact as downgraded, a state no time
  clears: only a positive record with a higher seq does.
- **Release** is the user's explicit action and nothing else. It remembers the best seq known (or
  the one the user saw, if higher), so only a newer record with the kind requires it again; pins,
  the counter and the cached key stay.
- **The "classic until it has keys" mark** is the user's explicit setting too, for a contact that
  cannot answer the lookup: a build before the layer, or any contact of a node without the datagram
  plane. Nothing sets it by itself, and the user takes it back the same way. It is refused for a
  contact whose kind is required (`domain.ErrContactLayerRequired`): it would not act there (rows
  1–3 come before row 5), and a stored setting that silently does nothing would mislead. The first
  record that requires the kind ends it.

**Choosing the protection.** For one message, the stored requirement, the time and whether the node
has a datagram plane decide under the author's policy. The rows are read top to bottom and the first
that applies decides:

| # | Contact state | `prefer_layered` | `require_layered` |
| --- | --- | --- | --- |
| 1 | required, downgraded | hold ("contact downgraded"), one-off classic offered | hold |
| 2 | required, pinned key known and verified | both layers; marked on a key conflict; record refreshed in the background after 24 h | same |
| 3 | required, key unknown | hold ("awaiting key"), key looked up first, classic offered | hold, key looked up first |
| 4 | not required, negative answer within 24 h | classic, marked "without the layer" | hold ("policy requires the layer") |
| 5 | not required, marked "classic until it has keys" | classic, marked "without the layer" | hold ("policy requires the layer") |
| 6 | not required, nothing known | hold, record looked up first, classic offered | hold, record looked up first |

Without the datagram plane row 3 holds with "key channel unavailable" and asks for no lookup: there
is nothing to ask with. A released requirement counts as not required. A dropped or unanswered key
request never turns into a classic send by itself: the message stays in row 3.

**Which rows look something up.** Row 6 looks the record up (the contact's own node is asked live,
see below), row 3 the key (and, with it, the record), row 2 refreshes the record in the background.
Rows 1, 4 and 5 wait for a record to arrive and ask for nothing: the table names no lookup there, and
the default keeps the message waiting rather than sending it classic. Since a marked contact is never
looked up, the gate reads the record the node already holds before deciding for one
(`Service.VerifiedRecord`, the trust store only, no network): a record of the contact that lists the
kind, would require it and names no other kid for a pinned generation is merged as a positive
record, so the mark ends with the first such record however it reached the node, and the message is
decided by rows 2–3 instead. Without a stored record the marked contact stays in row 5. A held message under
`require_layered` in rows 1, 4 and 5 therefore leaves only on a record that reaches the node by
itself (a lookup of another path, a push), or, in row 4, once the negative answer is older than 24
hours and row 6 applies.

**Resolving a contact's key (node).** `Service.VerifiedRecord(network, peer)` reads the contact's
verified record from the trust store — seq, `layer_keys` and the time it was stored. The trust store
does not keep where a record came from; the node keeps one origin next to it
(`layer_record_push_origin.go`): the record the contact pushed itself over its own session, with the
moment of the push. The view states that moment as a live answer while the stored record is still
the pushed one; a record that reached the store by any other route states none, and the answer to a
lookup is stated by the lookup that received it. Each accepted push (a new record or the same one
again) is also announced on the bus as `identity.record.pushed`, naming the contact only. `Service.EnsureLayerKey(ctx, request)` runs two steps — A, the record; B, the
key over `key_material` (§17) by the pinned kid when the request carries one, otherwise by the best
generation the record announces — and returns what each found, every missing part stated as
missing.

Step A first asks the contact's own node: one `get_identity` with `target_proof` and no other
requirement — an ordinary lookup on the wire ([identity-lookup.md](identity-lookup.md)) — under a
fresh label, awaited 2 seconds. The answer counts only with the contact's proof over this label, the
exact request bytes and the record; the post_identity authorizer checks that before the answer may
claim a reverse slot. A proved answer enters the trust store like any verified record (so a record
listing the kind is a positive signal from then on, whoever reads it — including the optional
own-message record admission, for which a min2 record of the recipient is then the "already
available" record of the recipient role, so one send earns relation protection for both the
recipient and the actual next hop; the lookup adds no authority to that admission
([own-DM record admission](../design/session-v2-own-dm-record-admission.md))) and is stated in the result as
answered live, with the moment it arrived — but only while it is the best record the store holds: an
answer older than the stored record, or another record under the same seq, is not the contact's
current statement and is not stated as live. A live answer without the kind is the negative signal
the service counts. A contact that does not answer (no route, no datagram plane on either side, an
old build without identity lookup) is no signal of any kind: step A then reads the stored record,
which states a live answer only when it is the contact's own push. The live questions in flight are
capped at 16, apart from the 16 receipt-capability questions of the same registry, so neither can
starve the other. A presence probe's answer is not stated as a live answer.

| Record (A) | Key (B) | Result |
| --- | --- | --- |
| found | received | both |
| found | not received | the record and B's error: `ErrLayerKeyChannelUnavailable` (no datagram plane), `ErrLayerKeyNotReceived` (the call's budget spent), `ErrLayerKeyRequestsBusy` (16 calls in flight), the context's error |
| not found, pin given | received | the key only |
| not found, no pin | — | nothing, `ErrLayerKeyRecordUnknown`; nothing sent |
| found, no key of the kind, no pin | — | the record, `ErrLayerKeyNotAnnounced`; nothing sent |

A request for another network than the node's, or a malformed one, fails with
`ErrLayerKeyRequestInvalid` before either step. The datagram stage is bounded by one live question and one
`RequestLayerKey`: at most three requests, the retries routed around the first hop the previous one
left through. No domain mutex of the node is held: the live question registers its label under the
registry's own lock, the answer enters the trust store through the sink every verified record takes,
the record is copied out under the trust store's own lock, and the fetch runs on the exchange, whose
lock is released before a request goes out.

Full `xor` nodes first request [both keys and record over DHT](overlay_find_node.md#messages-and-keys).
The attempt uses at most half the remaining caller deadline, capped at 12 seconds.
If it yields no verified pair, the datagram stage in the table runs with the remaining time.
A failed lookup cannot relax pinning or the layer requirement.

**Resolving a contact's layer (service).** The service reaches the node through the narrow
interface `service.LayerKeyResolver` (`VerifiedRecord`, `EnsureLayerKey`), which `*node.Service`
implements. One refresh of a contact asks `EnsureLayerKey` for the key pinned for the best
generation, if any, and merges the answer in a fixed order: the record first (a positive record
requires the layer and pins its kids; a live answer without the kind is the negative signal, kept
with its seq and time; anything else is written nowhere), the key second, cached only under the pin
that write made. Each combination is its own outcome:

| Record | Key | Stored afterwards |
| --- | --- | --- |
| found | received | the requirement and its pin, then the key |
| found | not received | the requirement and its pin; the message waits for the key, the node's error says why |
| stored record only, no live answer | received by its kid | as above; a stored record without the kind is no negative signal |
| nothing | — | nothing; the contact's layer stays unknown |

If the requirement cannot be written, the key is not cached and the refresh fails: no message is
ever sealed under a key the stored requirement does not pin, and the caller retries on its schedule.

Before every decision about a contact whose kind is required, the gate also reads the record the
node holds (`VerifiedRecord`): when it is the contact's own live answer without the kind, fresh, at
a seq above the requirement's and above a downgrade already stored, it is merged as the negative
signal it is, so the contact is stored downgraded before anything is sealed under a layer it can no
longer read (`mergeLiveRollback`). Anything else is not written.

**Where the dependencies live.** The resolver, the store of requirements and the clock belong to
the protection gate, which the client builds (§19), not to the router:
`service.NewDMRouter(client, opts)` takes the client as its one required argument (nil fails with
`ErrDMRouterDependencyMissing`), and `DMRouterOpts` carries the optional collaborators — the file
bridge, the event bus and the status monitor. Every send path of the client, the router's included,
reaches the same gate.

**Stopping delivery at a terminal status.** `Service.StopOutgoingDelivery(ctx, ref, reason)` ends
the delivery of one of the node's own direct messages that settled as undeliverable: the backlog
envelope, the sender-owned retry, the outbound status entry and every queued frame of it go, and a
backlog push built a moment earlier is kept from handing it over. Unlike a withdrawal it asks the
peer for nothing (no `message_delete`: the message was not deleted), neither makes nor drops a
"never emitted" claim and takes no freeze. A second call finds nothing and succeeds. It refuses,
with `ErrInvalidStopDelivery`, a message of another author, a topic other than `dm`, a missing id,
recipient or reason. A dispatch already in flight is on the wire; nothing can recall it.

### 19. Sending under two layers

**Status.** On in Desktop and the SDK; tested end to end between two nodes of this build and against
the last release before the layer (below).

**One gate.** Every direct message of topic `dm` the application sends is sealed by one gate,
`service.DMProtection` (`dm_protection.go`). Every send path reaches it through
`DMCrypto.sendDirectMessageWithResidence`, and the queue of held messages through
`DMCrypto.replacePendingDM`:

| Path | Entry | Waits for the contact's resolution |
| --- | --- | --- |
| a message from the composer | `DMRouter.SendMessageAsync` → `DesktopClient.SendDirectMessage` | yes, outside the conversation's barrier, then sends |
| the `sendDm` command (RPC, console, SDK `Execute`) | `DMRouter.SendMessage` → `DesktopClient.SendDirectMessage` | no |
| a file announce | `DMRouter.SendFileAnnounce` → `FileTransferBridge.PrepareAndSend` → `DesktopClient.SendDirectMessage` | yes, as the composer |
| the SDK | `Runtime.SendDirectMessage` → `DesktopClient.SendDirectMessageWithOwnDMResidence` | no |
| the re-send of decrypt recovery | `recoveryManager.tryResend` → `DMCrypto.SendDirectMessage` | no |
| the queue of held messages (§20) | `DMRouter.drainPendingTo` → `DMCrypto.replacePendingDM` | yes, outside the conversation's barrier |

The client builds the gate over its node (the resolver of §18, the node's network and its own
published layer key) and the state database (the store of requirements). A client without either has
no gate, and every send fails with `ErrDMProtectionUnavailable`: there is no path that seals classic
because the gate is missing. What the gate does not see stays classic: control DMs
(`SendControlMessage`, the refusal notices of §16) and receipts. An envelope a client builds itself
and hands the node over RPC (`sendMessage`, `importMessage`) does not pass the gate either, but it
keeps to the contact's requirement: on a node with the desktop client, an own `dm` frame to a
contact whose layer is required is stored only when its envelope verifies as this node's and
carries the outer layer; a classic one is refused with `ErrClassicRefusedForRequiredLayer` and
never reaches the node ([rpc/message.md](../rpc/message.md)).

**One message.** The send path stamps `created_at` once (UTC, whole seconds), and both copies and the
frame carry that one time: no seal reads a clock (`directmsg.ErrMessageTimeMissing`). Then:

1. A note to oneself is sealed under both layers, both copies under the author's own key; it has no
   contact requirement.
2. Otherwise the gate reads the contact's stored requirement and decides by the table of §18.
3. Where the table looks something up before sending (rows 3 and 6), the gate never waits: it
   starts the contact's resolution in the background, or leaves the one in flight to finish, and
   decides on the stored state as it is — the message is held. A path that may wait (the table
   above) joins the resolution before it seals, outside whatever it holds, and the gate then
   decides on what the resolution stored.
4. It seals as decided. **Both layers:** the key is the cached key of the best pinned generation,
   and at the seal itself SHA-256(`ek`) is compared with that generation's pin and the key's kid
   with the pin; a mismatch seals nothing. The author's copy goes under the author's own key.
   Row 2 also starts a background refresh of a record older than 24 hours, and the message does not
   wait for it. **Classic:** `dm-v1`, marked "without the layer". **Hold:** nothing is sealed; the
   gate answers `ErrLayerKeyPending`, whose text names the reason of the table (`awaiting_key`,
   `contact_downgraded`, `key_channel_unavailable`, `layer_unknown`, `policy_requires_layer`), and
   the send path stores the message as a pending row of the recipient's queue (§20); the caller
   gets the echo with `awaiting_key`, not an error. A message that requires the layer by itself
   (`OutgoingDM.RequireLayer`, the re-send of a layered original) is held where the table would
   seal it classic.

A resolution writes the requirement before anything is sealed under it, and a failed write seals
nothing under it: the resolution ends as one that learned nothing, and the message is decided on the
stored state — held where the table looks the contact up. The echo of the send and the stored copy state the
protection the seal actually used, and the author reads its own `lp1.` copy back after a restart
through the node's envelope reader.

**One resolution per contact.** The resolutions in flight are kept per contact
(`dm_protection_lookups.go`): every message to a contact joins the one running, so the node is asked
once however many messages wait, and two answers never race into the stored requirement. A
resolution runs under its own 15-second budget, detached from the cancellation of the sender that
started it, so an impatient sender does not throw away a half-received key — the answer is stored
for the next message. It is bounded by the client's lifetime instead: `DesktopClient.Close` stops new
resolutions, cancels the running ones and waits for them before the state database is closed, so no
answer is written into a closed database. A resolution that ended without both the record and the key, or with a failed
write, pauses the contact for 30 seconds: messages in that time decide on the stored state without
asking again, and no path waits for a resolution that is not started.

**The router's wait.** A send of the router holds its conversation's wipe barrier from the moment it
reads the conversation's stamp. When a path that waits (the composer, a file announce, the queue) is
going to have the contact looked up, the router releases the barrier for the wait — a wipe of the conversation is not held back for 15 seconds — takes it
back afterwards and checks the stamp again. A conversation wiped during the wait fails the send with
`ErrConversationDeleteInflight`, and nothing is sealed.

**What the author sees.** A held message stays in the conversation as a bubble marked "awaiting key"
and leaves by itself once the key is known (§20); nothing goes back to the input field. A held file
announce is such a message too: its file is kept, and its transfer shows `awaiting_send` until the
announce leaves ([file_transfer.md](file_transfer.md)). The SDK and `sendDm` say which of the two
happened (`queued` or `awaiting_key`). A held re-send of decrypt recovery joins the recipient's queue
and the recovery is finished with it. The experimental `dm-v2`
branch seals the classic layer alone and is refused for a contact that requires the layer
(`ErrClassicRefusedForRequiredLayer`), before anything is sealed.

**Size.** The envelope limit of §11 holds on the send path: the largest ASCII body that seals under
both layers is 16 887 bytes (17 137 bytes of inner JSON, an envelope of 65 535 bytes); one byte more
fails with `directmsg.ErrEnvelopeTooLarge`, nothing is stored, and the message is not re-sealed
classic.

**Contacts of older builds.** Under the default policy (`prefer_layered`):

| # | Contact | What happens |
| --- | --- | --- |
| 1 | a build that announces a layer key, reachable | the first message resolves it (live record, key over `key_material`), then both layers |
| 2 | a build before the layer, its own node reachable | its live answer lists no key: classic, marked "without the layer"; asked again after 24 hours |
| 3 | a contact whose requirement is already stored | decided on the stored state without waiting: both layers under the cached key, or classic within 24 hours of a negative answer |
| 4 | a build before the layer that is offline, any contact nobody can resolve, or every contact of a node without the datagram plane (the SDK default) | held on every path: an `awaiting_key` row that leaves once the contact answers; every later message within 30 seconds is held at once |

Row 4 is a regression against classic-only sending: a message to a contact that is offline used to
be stored and delivered later. The gate does not turn the hold into a classic send by itself. The
"classic until it has keys" mark of §18 is the explicit way out for such a contact: the SDK sets and
takes it back with `Runtime.MarkContactClassicUntilKeys` / `ClearContactClassicUntilKeys`
([sdk.md](../sdk.md)), and the RPC with `markContactClassicUntilKeys` /
`clearContactClassicUntilKeys`, both `TransportLoopbackOnly` with authentication
([rpc/message.md](../rpc/message.md)). Desktop offers both: the contact menu sets and takes back the
mark, and a waiting message can be sent without the layer (§21, [ui.md](../ui.md)).

**Executable checks.** `internal/core/service/dm_protection_test.go` (the decision, the pin check
before every use, the order of write and seal, one resolution per contact, the pause),
`dm_protection_send_test.go` (the router's wait outside the barrier, the wipe during the wait,
recovery, the size boundary, the `dm-v2` refusal), `dm_protection_two_node_test.go` (two nodes of this
build through the router), `sdk/dm_protection_test.go` (the SDK runtime is gated),
`dm_protection_classic_mark_test.go` and `contact_classic_mark_rules_test.go` (the mark: classic
without a lookup, held under `require_layered`, held again once taken back, refused for a required
contact, ended by a stored record with keys), `sdk/contact_layer_test.go` (the mark through the SDK
without the datagram plane), and, under the `interop` tag, `internal/core/node/dm_protection_interop_test.go`: a message to the release is classic
and readable by a classic-only reader; two nodes of this build that reach each other only through the
release exchange a message under both layers with its signed delivered, and the author reads its
copy after a restart.

### 20. Pending messages and the end of delivery

**Status.** The seal of a pending message, the queue that holds it, the node's replacement door and
the limit on unsigned receipts are implemented and tested. The queue serves every send path of §19:
the router, `DesktopClient.SendDirectMessage`, the SDK's `SendDirectMessage`, file announces and the
recovery re-send. The limit is on.

**The pending seal.** A message held for its recipient's layer key waits in a row of its own, and
that row must be authenticated, not merely encrypted: the box key and the layer key are public, so
sealing to them would let whoever can write the database, but cannot read the identity file, plant
a row the node would later seal and sign as the author's. The key is therefore symmetric and derived
from the Ed25519 seed, the one secret of the identity file (`identity.SealPending` /
`OpenPending`, `internal/core/identity/pending.go`):

```
PRK   = HKDF-Extract(SHA-256, salt = "corsa-dm-pending-salt-v1", IKM = Ed25519 seed)
info  = "corsa-dm-pending-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ self(20)
key   = HKDF-Expand(PRK, info, 32)                            AES-256-GCM
AAD   = info ∥ recipient(20) ∥ u16be(len(id)) ∥ id ∥ i64be(created_at unix seconds)
        ∥ u32be(created_at nanoseconds) ∥ policy(1) ∥ u8(count) ∥ kind(1) × count
body  = prefix ∥ base64url-unpadded(nonce(12) ∥ ciphertext ∥ tag(16))
```

The AAD binds the whole row: network, author, recipient, id, composition time and the decision the
message was held under (`domain.PendingDMDecision`: the author's protection policy and the layer
kinds the contact required, sorted and without repeats, so one decision always encodes to the same
bytes). A genuine body moved into another row, or under a weaker decision, does not open. The key
does not depend on the X25519 box key, so a bare Ed25519 import still opens what was written before
it. The PRK and the key are cleared before the call returns, and the derived key is in the leak
scanner of the secret tests (`internal/testutil/secretscan`) in every encoding, the decimal one
included. The service uses `pd2.` with `network = corsa-mainnet` for new mainnet rows,
and reads `pd1.` with `network = gazeta-devnet` for earlier ones. Private networks use
`pd1.` with their configured ID. The prefix selects one key and AAD before opening.

| Error | Meaning |
| --- | --- |
| `identity.ErrPendingOpenFailed` | the body was not sealed by this identity for exactly this row: a verdict about the row, which settles as `undeliverable(pending_open_failed)` |
| `identity.ErrPendingContextInvalid` | the context names no row (no recipient, a note to oneself, no id, no time, no decision); opening reports it together with `ErrPendingOpenFailed` |
| `identity.ErrPendingSigningKeyMissing` | the identity has no complete Ed25519 key: this node's fault, nothing about the row |
| `domain.ErrInvalidPendingDMDecision` | the decision snapshot is not one: no policy, or a kind that publishes no key |

**The replacement door.** Once the key is known, the sealed envelope takes the place of the pending
row: same rowid, same place in the thread, the composition time unchanged however long the message
waited. The node does it through `Service.SubmitOwnReplacement(ctx, frame)`, an in-process method
with no RPC command: it accepts only a `send_message` frame of topic `dm` this identity authored to
a contact, not a `dm-v2` envelope, and answers like `send_message`. The store is told which write it
is doing by a type, `node.StoreMode`: `Incoming`, `OwnOutgoing` or `OwnReplacement`.
`OwnReplacement` needs both the replacement origin, which only this door sets, and a local hand-over
(no ingress peer): the same envelope echoed back by the network is an ordinary own message. The
store side (`service.MessageStoreAdapter` over `chatlog.ReplaceAwaitingKey`) never inserts, so a
message deleted while it waited cannot come back as a new row and be sent after all; it also defers
an envelope that is not this identity's direct message to a contact.

| Store answer | What the node does |
| --- | --- |
| the row is replaced | as for any own message: marked seen, kept in the backlog, sent, announced; the queued event of the replacement updates the existing bubble, never adds a second one |
| `StoreDiscarded` — the row is gone (deleted, its conversation wiped, already replaced) | releases the admission and returns `store-discarded` (`protocol.ErrStoreDiscarded`): no seen mark, no backlog, no send, no event. Final, unlike `store-deferred` |
| `StoreDeferred` / `StoreFailed` | as for an ordinary send |

**The queue.** A recipient's queue is its pending rows ordered by `created_at` — the time each joined
the queue, UTC whole seconds — and, within one second, by rowid
(`chatlog.Store.AwaitingKeyOutgoingTo`); the store is the only place it is kept.

- **Holding.** The send path fixes the message's id and composition time first. When the gate
  answers `ErrLayerKeyPending` for a text message, a file announce or a recovery re-send (other
  commands are never held), the message is checked against the strictest profile — 17 137 bytes of inner JSON
  (`directmsg.CheckLayeredInnerSize`), since its profile is not known yet — sealed with
  `SealPending` and written by `chatlog.AppendAwaitingKey` under the conversation's write lease, with
  the decision snapshot in `metadata.pending_decision`. The sealed body keeps what the message needs
  to leave as it was sent: the text, the quote, the command and its data, `retry_of`, and whether the
  message requires the layer by itself — then the snapshot includes the layer kind, and the drain
  never seals it classic. The echo carries `awaiting_key`, and the hold rings the recipient's queue.
- **Order.** Every send to a recipient with pending rows is held before the gate is asked, so a
  message composed later never overtakes one composed earlier. A composer message carries the moment
  the author sent it, read before it waits for an earlier message or for the contact. Its queue time
  is never below the time of the queue's last row, so a clock that moved back does not put it ahead. A recovery re-send
  carries its original's time instead, and takes its original's place: ahead of the messages
  composed after the original. Reading the queue, fixing the queue time and writing the row (or
  handing the message to the node) are one step per recipient: the send point runs one send to a
  recipient at a time (`DMCrypto.sendTurns`), so the queue's order (`created_at`, then rowid) and
  the conversation's (rowid) are the same order and no send slips between another's read and
  write. The composer's sends — a text and a file announce, which return before anything is
  sealed and may wait for the contact's resolution — take their turn when they are called
  (`DMRouter.composerTurns`): a message sent later, even one that needs no key, waits for the
  earlier ones to the same recipient, outside the conversation's wipe barrier (`docs/dm_router.md`,
  "The order of one recipient's messages").
- **Draining** (`service/dm_router_outbox.go`). One drain per recipient at a time, at most four
  recipients at once. A drain holds the conversation's send slot like a send, waits for the
  contact's resolution outside it (§19), reads the queue and, before every row, checks the
  conversation's stamp: a wipe ends the drain. Each head is opened, sealed as the stored state
  allows now — never classic when its snapshot required a kind or the policy was `require_layered` —
  under its own id and composition time, and handed to `SubmitOwnReplacement`. A quoted message
  deleted while the head waited drops the quote. A file announce that leaves activates its held
  sender mapping (`awaiting_send` → `announced`). The drain stops at the first head that still
  waits.
- **Terminal outcomes of the head.** A body that does not open settles
  `undeliverable(pending_open_failed)`; a recipient whose authoritative record says `dm_available:
  false` settles every waiting message `undeliverable(recipient_refused_dm)`; a file announce whose
  held mapping is gone or whose blob is no longer on disk settles `undeliverable(file_missing)` before
  anything is sealed, and its mapping is dropped; a head the user deleted is gone (`StoreDiscarded` if
  it vanished between read and write), and the next message is the head. Each settlement is published
  as `message.undeliverable`, and a settled or deleted file announce drops its mapping.
- **When.** At startup and every 11 minutes the store is read for queues — and the held file
  announces restored from disk are reconciled with their messages first: activated when the message
  left, kept while it waits, dropped when it is gone or settled; a route to the recipient
  (`route.table.changed`: a direct peer added, an announcement, a fresh snapshot) and evidence that
  it was up (`identity.presence.observed`) wake its queue at once. A head that keeps waiting is
  tried again after 30 s, doubling up to 11 min on the router's clock; a node that refused the key
  request as busy does not lengthen the pause.
- **Deleting** a pending message is local: the row carries `never_emitted`, so the peer is asked
  nothing.

Raw RPC `sendMessage` and `importMessage` trim the reference and body as the node does before
checking the contact requirement. A queued retry with authenticated `RequireLayer` cannot be
marked or drained as classic. A separate permitted classic resend creates a new message ID.

**The limit on unsigned receipts (`no_signed_receipt`).** This is an event counter, not a deadline.
Only eligible unsigned responses advance the persistent tally
(`unsigned_delivered_count`, `unsigned_delivered_first_at`, `unsigned_delivered_last_at`), and at
the limit the message ends (`internal/core/node/unsigned_receipt_limit.go`).

- **What counts.** An unsigned `delivered` for a `layered_strict` message that reached the policy
  check over the recipient's own proved session. Not counted: a `seen`; a receipt relayed or without
  that session — anybody's word, which would let a stranger end the message; a message of any other
  policy; any signed receipt, including an invalid or reference-only signature (§9).
- **The tally.** A receipt within 10 minutes of the previous counted one is not counted; the limit
  is three counted receipts AND 24 hours since the first (`domain.UnsignedDeliveredTally`). Time is
  the node's delivery clock, handed to the store, so a test drives it; the tally lives in the row and
  survives a restart.
- **At the limit.** The store moves the row `sent → undeliverable(no_signed_receipt)` and answers
  "settled" once. The node then stops the delivery (`StopOutgoingDelivery`, §18) and only after that
  publishes `message.undeliverable` (`ebus.MessageUndeliverable{Ref, Reason}`), with no domain mutex
  held, so a subscriber never sees a settled message that is still being sent.
- **Partial failures.** The count fails: nothing changes, and the next receipt is counted. The count
  is written but the settlement fails: the error goes back, and the next receipt finds the limit
  reached again and settles. The row is settled but the stop fails: the failure is logged and the
  event is still published — the row is the truth; the stop runs detached from the receipt's
  cancellation, because "settled" is answered only once.
- **A late signed receipt.** The verdict is local, not the recipient's word: a signed receipt that
  arrives later moves the row `undeliverable(no_signed_receipt) → delivered` (and on to `seen` for a
  signed seen). The stop leaves the node's record of the sent id in place and the store keeps such
  rows among the sent ones after a restart, so the late receipt is not refused as unsolicited.

The router subscribes to `message.undeliverable` and shows the bubble as "not delivered" or "not
sent" (§21). A receipt
alone never moves a bubble out of `undeliverable`, so a confirming receipt about a message the
bubble shows settled reads the conversation again from the store, which knows whether the late
receipt restored it.

**Terminal status on the author's side.** Three authenticated signals of the recipient settle the
author's own messages (`dm_router_terminal_status.go`, `dm_router_downgrade.go`):

- **`layer_rejected`** (§16), accepted: the named message moves `sent →
  undeliverable(layer_rejected)`. A message already settled, or confirmed after all, is left as it
  is; the notice is repeated for every retry the recipient saw, and a repeat changes nothing more.
- **`decrypt_failed` without an outcome** about a layered message: the recipient's build cannot
  read the layer — the contact downgraded. In this order: the contact is marked downgraded at the
  best seq known (`MarkDowngradedByUnreadableNotice`; only a record with the kind and a higher seq
  clears it), so a message sealed from now on is held (`contact_downgraded`, §19); every
  `layered_strict` message to the contact still `sent` moves to
  `undeliverable(unreadable_by_recipient)` in one write; the named message, if the recipient had
  confirmed it (`delivered`/`seen`), keeps its status and gets `unreadable_reported` in its
  metadata. `not_layered` and `outer_opened` are stated only by a build with the layer and settle
  nothing.
- **A live answer without the layer**, above the seq the requirement was set at (§18): the answer to
  the gate's lookup, or the contact's push over its own session read before a send. The recorder
  stores the downgrade and only then rings the gate's doorbell; the node's announcement of a push
  (`identity.record.pushed`) rings it too, so a push settles without the author writing again. The
  router's loop asks the gate whether the contact stands downgraded — the stored state, after the
  record the node holds was merged as before a send — and settles exactly as for the notice: every
  `layered_strict` message to the contact still `sent` moves to
  `undeliverable(unreadable_by_recipient)`, a confirmed one keeps its status. An older copy of the
  record with the kind does not clear the downgrade, and neither does a day without an answer.
- **One settlement.** Both downgrade paths go through `settleLayeredSentToDowngraded`: one store
  write, then each stop and announcement; a repeat settles nothing more.
- **Order.** The status is stored first; then, for each settled message, the node's delivery is
  stopped (`StopOutgoingDelivery`, §18) and only after that `message.undeliverable` is published and
  the bubble updated. The router holds no domain mutex of the node; the stop takes the node's own.
  The stop is not bound by the router's shutdown: the status is already stored.
- **Partial failures.** The downgrade fails: logged, and the messages are still settled — they are
  unreadable whatever is stored about the contact. The settlement fails: the messages stay `sent`,
  and the recipient's next notice, which the author's own delivery retry brings, repeats all of it.
  A stop fails: logged, and the announcement still goes out; the stored row no longer feeds the
  node's retries after a restart.
- **A lost notice.** Until a notice arrives the message stays `sent` and its delivery is not
  stopped, so the author's retries keep reaching the recipient, which answers each of them (§16,
  rate-limited); the first notice that arrives settles it.
- **After a terminal status** nothing puts the message on the wire again: the node's retry is
  stopped by the settlement, the queue the node reseeds after a restart skips the row, and decrypt
  recovery admits no re-send of it and retires one already queued.
- **A foreign notice** — from a node that is not the message's recipient, or naming another
  envelope under the id — is refused (§16) and changes nothing.
- **Known race.** A message the queue of pending messages seals under the layer at the very moment
  the contact is marked downgraded may stay `sent`; the recipient's next notice or push settles it.

**Executable checks.** `internal/core/identity/pending_test.go` (round trip, a row written without
the identity, a body moved from another row, contexts that name no row, a bare Ed25519 import, the
golden vector `TestPendingGoldenVector`, the leak test in every encoding),
`internal/core/domain/pending_dm_test.go` (the canonical decision),
`internal/core/node/own_dm_replacement_test.go` (a discarded replacement leaves no trace, a
replacement is delivered like a send, an ordinary send is never a replacement, the mode needs a
local origin, the door refuses what is no own pending message),
`internal/core/node/unsigned_receipt_limit_test.go` (the limit on a fake clock stops and then
announces, only layered messages, `seen` not counted, an unproved receipt not counted, a late signed
receipt reaches the store), `internal/core/service/message_store_layered_delivery_test.go` (the
replacement in place, a deleted pending row is discarded, the mode is the author's alone, the tally
across a restart, classic rows untouched, the late signed receipt, one bubble for the queued event
of a replacement), `internal/core/service/dm_outbox_file_recovery_test.go` (a held file announce
waits behind the queue and is served only once it leaves, a missing blob settles `file_missing`, a
recovery re-send takes its original's place, `outer_opened` is answered under both layers and never
classic, a bare Ed25519 import opens the outer layer and the pending rows),
`internal/core/service/filetransfer/awaiting_send_test.go` (the held mapping is not served, survives
a restart and is bounded), `internal/core/service/dm_send_order_test.go` (a later composer
message, a text or behind a file announce, waits for the earlier one outside the wipe barrier and is
stored after it; a send from any entry waits for the earlier send's turn; concurrent holds queue in
the order they were written; a wipe or the router's stop during the wait; a caller that stops
waiting stores nothing), `TestQueueUnderLoad` (sixty composer messages queue, are stored and leave
in the order they were sent), `TestAwaitingKeyOutgoingToOrdersByTheTimeEachJoined` in
`internal/core/chatlog`, and, under the `interop` tag,
`TestLayeredDMToReleasedRecipientSettlesNoSignedReceipt` in
`internal/core/node/layered_dm_interop_test.go`: the release's unsigned receipts, counted across a
day of the author's clock, settle the message in the author's chatlog, stop its delivery and
announce it. The author's settlement of its recipient's notices:
`internal/core/service/dm_router_terminal_status_test.go` (an accepted `layer_rejected` settles,
stops, then announces, and its repeat does nothing more; a foreign notice changes nothing; a lost
notice leaves the message retried until the next one; after a terminal status neither the restart
reseed nor decrypt recovery sends it; a notice without the outcome settles every layered message
still sent, marks the contact downgraded, leaves a confirmed message confirmed with a mark, and the
next message is held under either policy; the same over the wire between two running nodes; a late
signed receipt reaches the bubble),
`TestUnreadableNoticeDowngradesAtTheBestKnownSeq` and
`TestUnreadableNoticeDowngradeIsStoredAndLogged` (the downgrade rule and its record),
`internal/core/service/dm_contact_downgrade_live_test.go` (the contact's pushed record without the
layer holds the next message; a holder's record, a push older than a day or below the requirement
does not; a live answer settles every layered message still sent, stops and announces each, leaves
a confirmed, a classic and another contact's message alone, admits no re-send, outlives an older
record with the kind and a day; the contact's push settles without a send),
`internal/core/node/layer_record_push_origin_test.go` (the pushed record is stated live while it is
the stored one, and announced; a holder's record and a stale push are not),
`TestUnreadableNoticeAfterConfirmationOnlyMarks` in `internal/core/chatlog`.

### 21. What the interface shows

**Status.** Implemented and tested in Desktop; the screens are listed in [ui.md](../ui.md),
"Post-quantum protection". This section is the contract the window draws from.

**What the author's own messages store.** Next to the status a row of the author stores in its
metadata ([storage.md](../storage.md)) what only the send knew: `classic_reason` — why a message
went without the layer (`recipient_has_no_layer`: the contact has none, row 4 of §18;
`sent_by_user`: the author chose it; `contact_marked_classic`: the "classic until it has keys"
mark), `layer_key_conflict` — the message was sealed under the pin of a contact with a key
conflict, and the reason of a terminal `undeliverable` (§20). They are written after the send,
never before it; a failed write is logged and leaves the message as it is. A message read back
carries them as `domain.OwnMessageNote`.

**Two terminal statuses on the bubble.** `undeliverable` is shown as "not delivered" when the
message reached the network (`layer_rejected`, `unreadable_by_recipient`, `no_signed_receipt`, or a
verdict without a stored reason) and as "not sent" when it never left (`pending_open_failed`,
`recipient_refused_dm`, `file_missing`) — `domain.UndeliverableReason.ReachedNetwork`. The reason
itself is in the message menu.

**Why a message waits.** For each message waiting for its contact's key the author is told why
(`domain.LayerWaitReason`), read from the stored requirement, the message's stored decision
snapshot and its place in the queue — never stored, so it says what holds the message now:
`contact_downgraded`, `awaiting_key`, `key_channel_unavailable` (the last lookup failed because this
node has no datagram plane), `layer_unknown`, `policy_requires_layer`, and
`behind_earlier_message` for a message that is not the head. A head the queue is about to send has
no reason. Reading it changes nothing: no lookup starts, no mark ends
(`DesktopClient.ContactProtection`).

**Sending without the layer, by the author's choice.** Under `prefer_layered` only, and only for
messages whose own snapshot was composed under it, the author may send a waiting message without
the layer: the head alone, or a later message together with every message before it, so the queue
keeps its order. The choice is recorded on those rows (`send_without_layer`, one update that touches
only the named `awaiting_key` rows of that contact), and the queue's own drain sends them — it is
the single path that moves a pending row, so nothing races it. The drain seals such a row classic
with `classic_reason = sent_by_user` and does not wait for a lookup for it. Nothing else changes:
other messages keep waiting, the contact's requirement is untouched. Refused with
`domain.ErrSendWithoutLayerRefused` under `require_layered` or when any of the chosen messages was
composed under it, and with `domain.ErrHeldMessageNotFound` when the chosen message no longer waits.

**Resending without the layer.** A text message settled `unreadable_by_recipient` or
`no_signed_receipt` may be sent again without the layer: a NEW message with a new id whose `retry_of`
names the original (§16), sealed classic with `sent_by_user`. The original keeps its status; the
recipient may supersede its unreadable copy by the `retry_of`. Not offered for `layer_rejected` (the
recipient read the envelope and refused it), for messages that never left, or for a file announce,
and refused under `require_layered` (`domain.ErrResendWithoutLayerNotOffered`,
`ErrSendWithoutLayerRefused`).

**Releasing the requirement, previewed.** Release (§18) goes in two steps. The preview shows the
required contact's state — the seq it is required since, whether a key is pinned from a verified
record, the conflict count — and names it with a token: SHA-256 over the domain string
`corsa/contact-layer-release/v1` and the requirement's key, required seq, best pin, conflict count
and downgrade, each length-prefixed (`domain.LayerReleaseToken`, 64 lowercase hex). It is a digest of
public state, not a secret. The confirmation carries the token back and releases only when the
stored state still yields it, check and release in one transaction; otherwise it is refused with
`domain.ErrLayerReleasePreviewStale`, and a contact no longer required with
`domain.ErrContactLayerNotRequired`. Messages already waiting keep the snapshot they were composed
under. Over RPC the pair is `previewContactLayerRelease` / `confirmContactLayerRelease`,
`TransportLoopbackOnly` with authentication; the window calls the same handlers as
`…UI`, `TransportInProcessOnly` ([rpc/message.md](../rpc/message.md)).

**The mark ending by itself.** When a verified record listing the contact's key ends the "classic
until it has keys" mark (§18), the recorder logs `layer_classic_until_keys_ended` and, after the
commit, the router publishes `contact.classic_mark_ended` on the event bus; the window says so on
the contact's status line.

**After the migration.** The first run that migrated an existing state database through `0010`
shows a one-time notice: earlier releases no longer open the file, going back is only possible from
a copy made before, and contacts would see a downgrade. A fresh install does not show it.

**Executable checks.** `internal/core/domain/delivery_vocabulary_test.go` (the codecs of both new
reasons), `undeliverable_reason_group_test.go`, `layer_release_test.go`;
`internal/core/chatlog/own_send_note_test.go`; in `internal/core/service`:
`dm_protection_send_note_test.go` (each note at seal, the author's choice under each policy and
snapshot, the note across a reload), `contact_protection_view_test.go`,
`dm_send_without_layer_test.go` (through the chosen message, a message that no longer waits, the
chosen head skips the lookup, the resend is a new message naming the original, offered only for an
unreadable layer, `require_layered` refuses every choice), `contact_layer_release_test.go`,
`contact_classic_mark_end_test.go`, `dm_router_classic_mark_end_test.go`;
`internal/core/rpc/contact_layer_release_commands_test.go` (transport policies, preview and
confirm, authenticated loopback only); `internal/core/storage/migrations/layered_delivery_test.go`
(`CrossedLayeredDelivery`); the window's in `internal/app/desktop` (`pq_message_test.go`,
`pq_state_test.go`, `upgrade_notice_test.go`).

---

## Русский

### Протокол 33 в основной сети

Минимальная версия протокола основной сети — 33. Обе подписанные копии
многослойного сообщения используют `mp2.`. Ключи ML-KEM поколения 2, KID,
контекст HPKE и квитанции v2 привязаны к `corsa-mainnet`. При первой записи
политика и привязки ключей контакта переносятся в одной транзакции. Старая
привязка по-прежнему защищает от снижения уровня защиты. Для отправки под
внешним слоем требуется проверенный ключ актуального поколения.

#### Локальная история и обновление

Перед обновлением остановите Corsa и сохраните копию профиля. Версия хранилища
0011 отмечает переход на новый формат. Для отката восстановите весь профиль
из копии. Каждый участник проверяет подпись и открывает свою копию. Если новое
сообщение не читается, оно не записывается в историю и не получает подтверждения
доставки. Посредники не сохраняют транзит в личной истории.

Запись `hist1.` содержит одну локальную копию под защитой X25519/AES-GCM и
ML-KEM-768 поколения 2, в том числе для классических сообщений. Внутри хранятся
исходный уровень защиты, правила квитанций и отпечаток конверта. Владелец
подписывает полную ссылку на сообщение и шифротекст в отдельном контексте.
Подпись подтверждает целостность локальной записи. Для независимой перепроверки
подписи собеседника понадобится исходный конверт. Архив не участвует в пересылке.

До запуска повторной доставки приложение обрабатывает историю порциями. Для
`lp1.` и `mp1.` оно выводит исходные ключи, создаёт новую копию, открывает её
и сравнивает содержимое. Замена возможна, только если исходная запись не
изменилась. Старые нечитаемые строки сохраняются для восстановления. Старые
неподтверждённые сообщения первого поколения переходят в `undeliverable`
с причиной `no_signed_receipt`. Для актуальных отправлений точный сетевой
конверт нужен до окончания повторов. Очередь `pd1.` переносится в `pd2.`
с прежними требованиями к защите. Таблицы ниже включают исторические форматы
для импорта.

### 1. Статус

**Читается и отправляется.** Эта страница фиксирует побайтовый контракт постквантового
внешнего слоя: как ключ слоя выводится из идентичности, как строится контекст шифротекста, как
кодируется результат и как собирается и читается конверт личного сообщения профиля 1 (§11–§14).
Код, который это реализует, — `internal/core/domain/layer.go`, `internal/core/identity/layer.go`,
`internal/crypto/layered` и `internal/core/directmsg`.

- **Чтение включено.** Узел и приложение читают любой конверт `dm-v1` через один `EnvelopeReader`,
  привязанный к сети узла: сообщение профиля 1, адресованное этому узлу, и собственная копия автора
  принимаются, сохраняются и показываются как классические и подтверждаются только подписанной
  квитанцией (§15).
- **Отправка включена в Desktop и SDK.** Каждое личное сообщение, которое отправляет приложение,
  проходит один шлюз защиты: он запечатывает его под двумя слоями на запиненный ключ контакта,
  классикой, если у контакта слоя нет, или удерживает (§19). Control-DM, квитанции и конверты,
  которые клиент передаёт узлу готовыми по RPC, через шлюз не идут и остаются классикой
  ([encryption.md](../encryption.md)).
- **Отказ завершает сообщение.** Окончательный отказ (§15) отправляет автору control-DM
  `layer_rejected` (§16). Автор проверяет его, переводит сообщение в
  `undeliverable(layer_rejected)` и останавливает его доставку (§20, «Конечный статус на стороне
  автора»).
- **Восстановление после неудачной расшифровки знает о слое.** Уведомление `decrypt_failed`
  называет, что получатель узнал о внешнем слое, и автор никогда не отвечает на уведомление о
  многослойном сообщении классической переотправкой (§16). Уведомление без исхода — его шлёт
  сборка, не умеющая читать слой, — переводит все многослойные сообщения этому контакту, ещё
  находящиеся в `sent`, в `undeliverable(unreadable_by_recipient)` и отмечает, что контакт понизил
  версию (§20). То же делает живой ответ собственного узла контакта без слоя с seq выше seq
  требования — ответ на поиск или его `push_identity` по собственной сессии (§18, §20).
- **Ключи слоя публикуются, и их можно запросить.** Узел, принимающий личные сообщения, объявляет
  свой ключ слоя поколения 2 в поле `layer_keys` собственной записи идентичности, отвечает этим
  ключом на датаграмму `key_material` и умеет получить ключ контакта по kid из записи контакта
  (§17). Путь отправки сохраняет объявленный ключ контакта как закэшированный ключ его требования
  (§18, §19).
- **Схема.** Миграция `0010` добавляет два статуса доставки слоёной
  отправки — `awaiting_key` (удерживается, пока не известен ключ слоя получателя) и
  `undeliverable` (терминальный, с причиной) — и требование слоя к контакту с пинами ключей,
  записываемыми один раз ([storage.md](../storage.md), [chatlog.md](../chatlog.md)). Смена статуса
  идёт по одной таблице переходов вместо ранга. Таблицы требований пишет путь отправки (§19).
  Удержанное шлюзом текстовое сообщение сохраняется строкой `awaiting_key` (§20). `undeliverable`
  пишется с причиной `no_signed_receipt` пределом неподписанных квитанций, с причинами
  `pending_open_failed`, `recipient_refused_dm` и `file_missing` очередью ожидающих сообщений и с причинами
  `layer_rejected` и `unreadable_by_recipient` при разборе автором уведомлений его получателя
  (§20). Для установки
  миграция необратима.
- **Решение вызывает путь отправки.** Правила слияния требования слоя к контакту, выбор между двумя
  слоями, классикой и удержанием сообщения, репозиторий требований и получение ключа контакта на
  узле — то, на чём работает шлюз (§18, §19). Остановку доставки на конечном статусе вызывают
  предел неподписанных квитанций и разбор автором уведомления (§20).
- **Ожидающие сообщения ждут в очереди получателя.** Текстовое сообщение, отправленное через
  роутер (поле ввода Desktop, RPC `sendDm`) или `DesktopClient.SendDirectMessage` и удержанное
  шлюзом, запечатывается локально в строку `awaiting_key`, а не проваливает отправку, — на каждом
  пути отправки: роутер, `DesktopClient.SendDirectMessage`, `SendDirectMessage` из SDK, анонсы
  файлов и переотправка восстановления. Когда ключ известен, роутер разбирает очередь получателя с
  головы и через дверь замены узла ставит каждый конверт на место его строки (§20). Только прочие
  команды по-прежнему получают `ErrLayerKeyPending`, пока получателю ждут сообщения, — так их
  никто не обгоняет.
- **У прямых неподписанных квитанций есть предел.** Неподписанная
  delivered для сообщения `layered_strict` отвергается (§15) и, если пришла по доказанной сессии
  получателя, засчитывается; на пределе сообщение получает `undeliverable(no_signed_receipt)`, его
  доставка останавливается, а поздняя подписанная квитанция всё равно переводит его в delivered
  (§20). Desktop показывает конечный статус как «не доставлено» или «не отправлено» — по тому,
  успело ли сообщение уйти в сеть, — и называет причину в меню сообщения (§21).
- Новые ключи metadata на диске: ключ политики квитанций у сохранённого сообщения (§15),
  `layer_open_outcome` у строки, помеченной нечитаемой (§16), — recovery также дописывает его в
  строку, которую старая сборка пометила без него, — счёт неподписанных квитанций с причиной у
  завершённой строки, `unreadable_reported` у подтверждённой строки, о которой получатель позже
  сообщил, что не может её прочесть, и `pending_decision` у ожидающей строки (§20), а также
  `classic_reason`, `layer_key_conflict` и `send_without_layer` у собственной строки автора (§21)
  ([chatlog.md](../chatlog.md)). Файл идентичности и формат бэкапа не
  меняются.

Тем не менее все значения на этой странице с этого момента заморожены: их закрепляют тестовые
векторы из §9, потому что как только узел начнёт читать данные `lp1.`, сохранённая им история будет
читаться только ровно этим выводом и этим контекстом.

### 2. Модель

Сообщение шифруется **слоями**. Слой — независимое преобразование «байты → байты» со своим
**kind** и своим источником ключей; он не знает, что внутри и что снаружи.

| Kind | Название | Ключи |
| --- | --- | --- |
| `0` | классический | действующее шифрование `dm-v1` (X25519 + AES-256-GCM) на box-ключе записи идентичности |
| `1` | ML-KEM-768 | HPKE с ML-KEM-768, ключи выводятся из зерна идентичности по поколению (§3) |

**Профиль** — запись закрытого реестра: упорядоченный список слоёв (изнутри наружу) и префикс,
которым он помечен на проводе. Профили идентифицируются, а не ранжируются.

| Профиль | Слои (изнутри наружу) | Префикс |
| --- | --- | --- |
| `1` | `[kind 0, kind 1]` | `lp1.` |

Любой другой номер профиля недопустим. **Индекс слоя** — позиция kind в списке профиля, считая
с нуля: в профиле 1 у kind 0 индекс 0, у kind 1 индекс 1.

У сообщения две зашифрованные **копии**, различаемые **ролью**: `1` — копия получателя,
`2` — собственная копия автора. Ноль ролью не является.

**Поколение** (`gen`) — индекс выведенного ключа слоя: целое без знака, первое равно 1, допустимый
диапазон протокола `1 ≤ gen ≤ 2^32`. Каждая сборка принимает поколения до своей константы
`MaxSupportedLayerGen` (сейчас **2**), независимо от того, что публикует идентичность. Поколение вне
диапазона протокола — повреждённое значение; поколение выше `MaxSupportedLayerGen` — корректное
значение, которое эта сборка не читает. Оба отвергаются до вычисления ключа.

### 3. Вывод ключа слоя (kind 1)

```
seed_gen = HKDF-SHA-256(
    IKM  = зерно Ed25519 (32 байта, seed приватного ключа),
    salt = "corsa-layer-keygen-salt-v1",
    info = "corsa-layer-keygen-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ kind(1) ∥ kem_id(u16be) ∥ gen(u64be),
    L    = 64)
dk  = ключ декапсуляции ML-KEM-768 из 64-байтового зерна FIPS 203 seed_gen (d ∥ z)
ek  = ключ инкапсуляции dk, 1184 байта
kid = SHA-256(ek), 32 байта
```

- `network` — идентификатор сети узла в байтах UTF-8: непустой, корректный UTF-8, без BOM, не
  длиннее 65 535 байт; префикс длины считает байты, а не символы.
- `kind` равен `0x01`; `kem_id` — идентификатор KEM ML-KEM-768 в HPKE, `0x0041`. Оба входят в
  контекст, поэтому другой алгоритм даёт независимые ключи.
- Ключ строится из формата зерна FIPS 203, а не через `DeriveKeyPair` из черновика HPKE: изменение
  черновика не должно менять `ek` и `kid`.
- Источник — **зерно** Ed25519, а не скаляр подписи и не box-ключ X25519. HKDF-Extract с постоянной
  солью — это HMAC(соль, зерно); он не пересекается ни с подписью Ed25519 (SHA-512), ни с выводом
  box-ключа (HMAC с ключом `corsa-box-key-derivation-v1`).
- Любая копия одной идентичности выводит один и тот же ключ для одной тройки
  `(network, kind, gen)`; ключ не хранится, а только вычисляется заново.

**Что покидает идентичность.** Только `ek` и `kid` (публичная проекция `LayerPublicKey`: `kind`,
`gen`, `ek`, `kid`) и открытый текст успешного открытия. `seed_gen`, ключ ML-KEM, построенный на нём
закрытый ключ HPKE (его сериализация и есть `seed_gen`) и PRK HKDF пакет не покидают и не кешируются.

Текстовая форма `kid` — base64url без дополнения, ровно 43 символа, нулевые хвостовые биты; любое
другое написание — дополнение, переводы строк, стандартный алфавит — отвергается, поэтому у одного
идентификатора ровно одно написание. Нулевой идентификатор недопустим никогда.

JSON-форма открытого ключа слоя (`LayerPublicKey`):

```
{"kind":1,"gen":1,"ek":"<стандартный base64 с дополнением>","kid":"<43 символа base64url>"}
```

Декодирование закрыто по умолчанию: декодированный ключ обязан пройти те же проверки, что и
построенный, — зарегистрированный `kind`, `gen` в диапазоне протокола, непустой `ek` и
`kid = SHA-256(ek)`, — иначе декодер возвращает эту ошибку. До этого ключ из сети — недоверенные
входные данные.

### 4. Набор HPKE

Базовый режим HPKE (RFC 9180) с KEM ML-KEM-768 (`0x0041`, draft-ietf-hpke-pq), KDF HKDF-SHA256,
AEAD AES-256-GCM, пустым AAD и одним запечатыванием на контекст. `enc` — шифротекст ML-KEM,
1088 байт.

Базовый режим **не** аутентифицирует отправителя. Авторство сообщения по-прежнему доказывает подпись
сообщения; внешний слой решает только, кто может прочитать.

### 5. Контекст шифротекста `H`

```
H = tag ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ profile(1) ∥ layer_index(1) ∥ kind(1)
    ∥ from(20) ∥ to(20) ∥ role(1) ∥ gen(u64be) ∥ kid(32) ∥ ephemeral(32) ∥ nonce(12)
info = SHA-256(H)
```

| Поле | Значение |
| --- | --- |
| `tag` | тег подсистемы; личные сообщения используют `corsa-layer-data-v1`. Каждая подсистема, подключающая слой, получает свой тег, поэтому шифротекст одной подсистемы не открывается в другой |
| `network` | как в §3 |
| `profile`, `layer_index`, `kind` | номер профиля, индекс слоя в нём с нуля, kind слоя |
| `from`, `to` | 20-байтовые двоичные адреса автора и получателя |
| `role` | `1` копия получателя, `2` копия автора |
| `gen`, `kid` | поколение и идентификатор ключа, на который запечатана копия |
| `ephemeral`, `nonce` | эфемерный открытый ключ X25519 и nonce AES-GCM внутреннего слоя той же копии |

В `H` входят только аутентифицированные значения: `from`, `to`, `ephemeral` и `nonce` покрыты
подписью сообщения, `kind` и `gen` лежат внутри подписанного блоба, а сеть, профиль, индекс слоя,
роль и `kid` — локальное состояние читающего. Значение, которое может изменить посредник, позволило
бы ему заставить честного получателя отвергнуть честное сообщение.

`kid` на проводе не передаётся: получатель выводит собственный ключ для `gen` из блоба и строит `H`
по идентификатору этого ключа, поэтому блоб, запечатанный на любой другой ключ, не открывается.
`info` — хеш `H`, а не сам `H`, потому что RFC 9180 разрешает реализациям ограничивать длину `info`.

### 6. Блоб и текстовая форма `lp1.`

```
blob  = kind(1) ∥ gen(u64be) ∥ enc(1088) ∥ outer
outer = запечатывание AES-256-GCM внутреннего шифротекста (внутренний шифротекст ∥ тег 16 байт)
data  = "lp1." ∥ base64url-без-дополнения(blob)
```

Читающий принимает `data`, только если выполнено всё перечисленное, и иначе отвергает его до
вычисления ключа:

1. строка начинается с префикса профиля (`lp1.`, с учётом регистра, перед ним ничего);
2. остаток — канонический base64url без дополнения: без `=`, без переводов строк, без символов вне
   URL-алфавита, с нулевыми хвостовыми битами;
3. декодированный блоб не короче `1 + 8 + 1088 + 16 = 1113` байт;
4. `kind` — внешний слой профиля (kind 1 для профиля 1);
5. `gen` лежит в `1 … MaxSupportedLayerGen` читающей сборки.

Блоб, прошедший эти проверки, но не открывшийся — другой получатель, другой контекст, испорченный
`enc` или `outer`, — это отдельный класс неудачи, а не повреждённый блоб.

### 7. Размер

Внешний слой добавляет к внутреннему шифротексту ровно **1113 байт** (`1 + 8 + 1088 + 16`) до
base64url и четырёхбайтового префикса. Текстовая форма копии занимает
`4 + ceil((len(inner) + 1113) · 4 / 3)` символов.

### 8. Замечания о безопасности

- **Зерно не должно утечь никогда.** Прямой секретности нет: владелец зерна Ed25519 (например, из
  бэкапа) выводит любое поколение и читает всю сохранённую переписку.
- **Пассивный противник.** Слой защищает от записи трафика сейчас и взлома X25519 потом. Подлинность
  ключей по-прежнему держится на Ed25519; квантовый противник с активным доступом сможет подставить
  свой ключ.
- **KEM взят из черновика стандарта.** Тестовые векторы из §9 — жёсткий гейт для каждого обновления
  тулчейна Go: если вывод или HPKE изменились, гейт падает, и старая реализация вендорится, а не
  принимается новая.
- Ключ подписи нельзя перенести в HSM или иное хранилище, не отдающее зерно: слою нужно зерно.

### 9. Тестовые векторы и исполнимые проверки

| Файл | Что закрепляет |
| --- | --- |
| `internal/core/identity/testdata/layer_keygen_golden.json` | зерно Ed25519 + сеть → `info` HKDF, `seed_gen`, `ek`, `kid` (сеть в ASCII и не в ASCII) |
| `internal/crypto/layered/testdata/layer_open_golden.json` | полный контекст → `H`, `info` и фиксированные `enc`/`outer`, которые обязаны открываться в сохранённые внутренние байты |
| `internal/core/identity/testdata/hpke-pq-mlkem768.json` | опубликованный вектор draft-ietf-hpke-pq для `kem_id 0x0041` (скопирован из testdata `crypto/hpke` Go вместе с лицензией): ключ из зерна, декапсуляция, расписание ключей, экспорт. AEAD там AES-128-GCM, поэтому связку с AES-256-GCM покрывают «золотые» векторы |

«Золотые» файлы сгенерированы один раз и никогда не перегенерируются; выход HKDF и `H` в них сверены
с независимой реализацией.

**Архив совместимости.** Строки о v2.6.72 и шаге 3 ниже описывают прежние
сборки. Протокол 33 основной сети отклоняет соединения с этими версиями.

**Сквозные проверки и проверки между версиями.** В тестах `TestLayered…` и `TestLayerKeys…`
сообщение запечатывает тестовый помощник, который фиксирует его ключ; всё, что после запечатывания, —
production-путь. Тесты `TestGated…` отправляют через шлюз защиты и очередь получателя — путь
отправки целиком (§19, §20).

| Тест | Что закрепляет |
| --- | --- |
| `TestLayeredDMLifecycleOverDirectSession` (`internal/core/node`) | два узла этой сборки на одной прямой сессии: автор получает ключ получателя через `key_material` по kid, который объявляет запись получателя, и запечатывает под него, получатель читает текст под профилем 1, подписанные `delivered`, `seen` и `seen_ack` проходят, а после перезапуска автор читает свою копию под профилем 1 и с политикой `layered_strict` |
| `TestLayeredDMAcrossReleasedRelay` (build-тег `interop`) | тот же обмен между двумя узлами этой сборки, у которых единственный пир — v2.6.72: выпуск пересылает `key_material` в обе стороны, конверт `lp1.` и подписанные квитанции, а сами узлы друг с другом не соединяются |
| `TestLayeredDMToReleasedRecipient` (build-тег `interop`) | v2.6.72 как получатель: он не объявляет `key_material`, поэтому `RequestLayerKey` заканчивается `ErrLayerKeyNotReceived`; сообщение `lp1.`, всё же запечатанное ему, он сохраняет как нечитаемое и отвечает неподписанным `delivered`, который автор отвергает, — сообщение остаётся ожидающим доставки и сохраняет повторы |
| `TestLayerKeysRecordThroughReleasedNode` (build-тег `interop`) | v2.6.72 и запись с `layer_keys`: выпуск принимает её из `push_identity` и не закрывает сессию, записывает тело и подпись в своё хранилище доверия байт в байт, а третий узел этой сборки, который достаёт владельца только через выпуск, получает те же байты с тем же kid (§17) |
| `TestLayerKeysRecordAcrossReleasedRelay` (build-тег `interop`) | два узла этой сборки за v2.6.72: автор получает запись получателя через выпуск, запрашивает через `key_material` ключ, названный в её `layer_keys`, и доставляет сообщение `lp1.` с подписанными квитанциями |
| `TestLayeredDMToReleasedRecipientOverItsInboundSessionSignsDelivered` (build-тег `interop`) | v2.6.72 сохраняет конверт, но прямая квитанция с подписью только по ссылке оставляет повторы у автора активными |
| `TestGatedClassicMarkSendsHeldMessageToReleasedRecipient` (build-тег `interop`, `node_test`) | шлюз защиты и очередь получателя против v2.6.72, недостижимого в момент набора: сообщение ждёт (`layer_unknown`, предложена разовая классика) и ничего не отправляется; пометка «классика, пока нет ключей» сразу отправляет его классикой с отметкой `contact_marked_classic`, а когда выпуск поднимается, он сохраняет конверт, который открывает читатель только классики |
| `TestGatedLayeredDMToStepThreeRecipient` (build-тег `interop`, `node_test`) | сборка шага 3 (`CORSA_INTEROP_BIN_LAYER_STEP3`) читает сообщение. Её квитанция v1 не подтверждает этот конверт |
| `TestGatedClassicDMFromStepThreeSenderAndLayeredReply` (build-тег `interop`, `node_test`) | текущий узел читает классическое сообщение от сборки шага 3 и отправляет ответ со слоем, который та может открыть |
| `TestGatedSendAfterStepThreeContactRolledBackToRelease` (build-тег `interop`, `node_test`) | при откате с шага 3 на v2.6.72 живая запись с большим `seq` без ключей слоя завершает оба неподтверждённых сообщения с причиной `unreadable_by_recipient`. Следующее сообщение ждёт решения |
| `TestLayeredDMArtifactsCarryNoSecret` (`internal/core/rpc`) | два работающих узла с базами, клиентами, роутерами и таблицами RPC: ответы `sendDm`, команд пометки и снятия требования и команд истории, конверты `lp1.` в них (раскодированные), обе записи идентичности, все таблицы и файлы обеих папок данных (строки `pd1.`, metadata), представление защиты и эхо отправки под каждым глаголом формата и каждая строка лога на уровне trace не содержат ни ключа подписи, ни зерна, ни box-ключа, ни PRK вывода ключа слоя, ни `seed_gen` (ключа декапсуляции ML-KEM в его 64-байтовой форме), ни ключа печати отложенного сообщения — ни в одной кодировке, включая десятичную |

**Старые получатели.** v2.6.72 может сохранить многослойное сообщение, не открыв его.
По прямой сессии узел подписывает только ссылку. Сборка шага 3 открывает сообщение,
но подписывает ту же ссылку. Обе подписи недостаточны для подтверждения многослойного
конверта в этом выпуске. Посредник v2.6.72 может передать защищённую квитанцию между
обновлёнными узлами. Для классических сообщений правила прежние. Квитанция через
посредника и отклонённая подпись v1 не увеличивают счётчик неподписанных квитанций (§20).
Сообщение может остаться без подтверждения до исчерпания повторов.

Выпущенный `corsa-node` не запускает восстановление после неудачной расшифровки — оно часть
приложения, — поэтому `decrypt_failed` не шлёт никогда; выпущенное приложение шлёт его без
`layer_open_outcome`, и такое уведомление читается как Absent (§16). Как прогнать проверки с
выпусками: [session_v2.md](session_v2.md#как-прогнать-проверку-совместимости-с-выпусками).

### 10. Код

- `internal/core/domain/layer.go` — `LayerKind`, `LayerGeneration`, `MaxSupportedLayerGen`,
  `LayerKeyID`, `LayerPublicKey`, `LayerProfileID`, `LayerRole`, кодировщик сегмента сети.
- `internal/core/identity/layer.go` — `(*Identity).LayerEncapsulationKey`, `(*Identity).OpenLayer`.
- `internal/crypto/layered` — `H`, `Seal`, `Open`, разбор блоба; открытие идёт через интерфейс
  `Opener`, который реализует идентичность. `Open` не ограничивает размер входа: размер — свойство
  несущего сообщения, и его первым проверяет вызывающий (§12).
- `internal/core/directmsg` — конверт профиля 1: `EncryptLayeredForMessage`, `EnvelopeReader`,
  `ClassicEnvelopeReader`, `InspectEnvelope`, `SealedUnreadableOutcome` (§11–§14, §16).
  У `EncryptLayeredForMessage` ровно один вызывающий в продакшене — печать шлюза защиты
  (`sealLayeredDM`, §19), и `TestLayeredSendHasOneProductionCaller` держит это так: второй
  вызывающий где угодно в модуле его роняет. Тесты других пакетов строят им настоящие многослойные
  конверты.
- `internal/core/node/layer_rejection.go` — множество отвергнутых конвертов и бюджет уведомлений (§16).
- `internal/core/domain/layer_keys.go` — `LayerKeyAnnouncement`, `RecordLayerKeys` и его состояния,
  `DecideLayerKeyPin` (§17).
- `internal/core/protocol/key_material.go` — полезные нагрузки `key_material`;
  `internal/core/protocol/identity_record_layer_keys.go` — чтение `layer_keys` (§17).
- `internal/core/node/layer_key_exchange.go` — ответ на `key_material` и `RequestLayerKey` (§17).
- `internal/core/node/self_record.go` — политика `layer_keys` сборки и собственная запись, которая
  её выражает; `internal/core/protocol/identity_record_layer_keys.go` также выпускает поле (§17).
- `internal/core/service/dm_router_layer_recovery.go` — сторона автора для `layer_rejected` и для
  `decrypt_failed` о многослойном сообщении (§16); `dm_router_terminal_status.go` — конечные
  статусы, которые они ставят, остановка доставки и объявление (§20).
- `internal/core/domain/contact_layer_requirement.go`, `layer_key_resolution.go` — требование, его
  пины, `LayerKeyRequest` и `LayerKeyResult` (§18).
- `internal/core/layerrequirement` — репозиторий требований (§18, [storage.md](../storage.md)).
- `internal/core/service/contact_layer_requirement_rules.go`, `contact_layer_requirement_recorder.go`,
  `dm_protection_decision.go` — правила слияния, их применение к хранилищу, выбор защиты (§18).
- `internal/core/node/layer_key_resolver.go` — `VerifiedRecord`, `EnsureLayerKey`, `OwnLayerKey`,
  `LayerNetwork`; `internal/core/node/delivery_stop.go` — `StopOutgoingDelivery` (§18).
- `internal/core/domain/pending_dm.go`, `internal/core/identity/pending.go` — снимок решения и
  печать ожидающего сообщения; `internal/core/node/store_mode.go`, `own_dm_replacement.go`,
  `unsigned_receipt_limit.go` — режимы записи, дверь замены и предел неподписанных квитанций;
  `internal/core/service/message_store_adapter.go` — их сторона хранилища (§20).
- `internal/core/service/dm_protection.go`, `dm_protection_lookups.go` — шлюз защиты и одно
  разрешение на контакт; `desktop_dm_protection.go` — шлюз, с которым собирается клиент;
  `dm_router_layer_wait.go` — ожидание роутера вне барьера стирания (§19).
- `internal/core/domain/contact_classic_mark.go`, `internal/core/rpc/contact_layer_commands.go`,
  `sdk/contact_layer.go` — пометка «классика, пока нет ключей» в RPC и SDK (§18).
- `internal/core/domain/classic_send_reason.go`, `own_send_note.go`, `layer_wait_reason.go`,
  `send_without_layer.go`, `layer_release.go`, `undeliverable_reason.go` — что показывают автору и
  что он может выбрать; `internal/core/chatlog/own_send_note.go` — отметка, сохраняемая с
  собственной строкой; `internal/core/service/contact_protection_view.go`, `own_message_note.go`,
  `contact_layer_release.go`, `dm_router_resend_without_layer.go`, `dm_router_classic_mark_end.go`,
  `peer_doorbell.go`; `internal/core/rpc/contact_layer_release_commands.go`;
  `internal/app/desktop/pq_*.go`, `upgrade_notice.go` — интерфейс (§21).

Каждая неудача — sentinel-ошибка, различимая через `errors.Is`; текст — для человека.

| Ошибка | Смысл |
| --- | --- |
| `domain.ErrInvalidLayerKind`, `ErrInvalidLayerGeneration`, `ErrUnsupportedLayerGeneration`, `ErrInvalidLayerKeyID`, `ErrInvalidLayerPublicKey`, `ErrInvalidLayerProfile`, `ErrInvalidLayerRole` | значение поля повреждено; `ErrUnsupportedLayerGeneration` — корректное поколение выше `MaxSupportedLayerGen` |
| `identity.ErrUnsupportedLayerKind` | зарегистрированный kind без выводимого ключа (классический) |
| `identity.ErrLayerSigningKeyMissing` | у идентичности нет полного закрытого ключа Ed25519, из которого выводить |
| `domain.ErrLayerCiphertextRejected` | контракт любого держателя ключа слоя: шифротекст не открылся ключом, который у держателя есть. Любая другая неудача держателя — его собственная (§13) |
| `identity.ErrLayerOpen` | открытие HPKE выведенным ключом не удалось; оборачивает `domain.ErrLayerCiphertextRejected` |
| `layered.ErrLayerBindingInvalid` | контекст вызывающего нельзя закодировать (тег, профиль, роль, сеть, нулевой адрес) |
| `layered.ErrLayerKeyInvalid` | `Seal` не может запечатать на ключ получателя |
| `layered.ErrLayerBlobInvalid` | `data` — не корректный блоб (§6) |
| `layered.ErrLayerOpenFailed` | корректный блоб не открылся; оборачивает `identity.ErrLayerOpen` |
| `layered.ErrLayerOpenerFailed` | держатель ключа сломался на своей стороне: нет открывателя, нет полного ключа подписи, ключ не выводится. О блобе ничего не говорит |
| `directmsg.ErrLayerEnvelopeInvalid`, `ErrLayerReaderUnavailable`, `ErrEnvelopeTooLarge`, `ErrLayeredSendInvalid` | классы конверта из §13 и отказы отправки из §11 |
| `protocol.ErrKeyMaterialMalformed`, `ErrKeyMaterialVersionUnsupported`, `ErrKeyMaterialOpMismatch`, `ErrKeyMaterialKindUnsupported` | полезная нагрузка `key_material` отвергнута (§17) |
| `node.ErrLayerKeyChannelUnavailable`, `ErrLayerKeyRequestInvalid`, `ErrLayerKeyRequestsBusy`, `ErrLayerKeyRequestFailed`, `ErrLayerKeyNotReceived` | `RequestLayerKey` не вернул ключ (§17); `ErrLayerKeyRequestFailed` — узел не смог сформировать запрос, это не ошибка вызывающего |
| `directmsg.ErrMessageTimeMissing` | печать запрошена для сообщения без `created_at`: ни одна печать не читает свои часы (§19) |
| `service.ErrLayerKeyPending`, `ErrDMProtectionUnavailable`, `ErrClassicRefusedForRequiredLayer` | шлюз ничего не запечатал: сообщение удержано, у клиента нет шлюза, или печать только классикой запрошена для контакта, которому слой обязателен (§19) |
| `domain.ErrContactLayerRequired`, `ErrContactLayerMarkUnavailable` | пометка «классика, пока нет ключей» отклонена: слой контакта обязателен или у клиента нет шлюза, где её хранить (§18); SDK переэкспортирует их как `sdk.ErrContactLayerRequired`, `sdk.ErrContactLayerMarkUnavailable`, а `service.ErrLayerKeyPending` — как `sdk.ErrLayerKeyPending` |
| `identity.ErrPendingOpenFailed`, `ErrPendingContextInvalid`, `ErrPendingSigningKeyMissing`, `domain.ErrInvalidPendingDMDecision`, `protocol.ErrStoreDiscarded` | ожидающее сообщение не открылось для своей строки, не называет строку, ключ не из чего выводить или нет решения; замена не нашла свою строку (§20) |
| `domain.ErrSendWithoutLayerRefused`, `ErrHeldMessageNotFound`, `ErrResendWithoutLayerNotOffered`, `ErrContactLayerNotRequired`, `ErrLayerReleasePreviewStale`, `ErrInvalidLayerReleaseToken`, `ErrInvalidClassicSendReason`, `ErrInvalidUndeliverableReason`, `ErrInvalidLayerWaitReason` | выбор автора из §21 отвергнут: политика не разрешает отправку без слоя, сообщение больше не ждёт, переотправка для его причины не предлагается; снятие требования называет контакт, к которому слой не требуется, состояние, изменившееся после предпросмотра, или неверный токен; сохранённая или разобранная причина — не одно из её значений |

### 11. Конверт личного сообщения профиля 1

Конверт — неизменный конверт `dm-v1` из [encryption.md](../encryption.md): `version`, `from`, `to`,
копии `recipient` и `sender` вида `{ephemeral, nonce, data}` и подпись Ed25519 `signature` над всем
этим. Профиль 1 меняет только содержимое копий.

- **Внутренний открытый текст.** JSON `dm-v1` с `signed_receipts: true` и обязательным
  `message_ref` `{topic: "dm", id, sender, recipient}`. Профиль 1 несёт только тему `dm`;
  управляющая команда отвергается при запечатывании. `created_at` передаёт вызывающий, а не
  читают часы внутри пакета.
- **Каждая копия — независимо.** Внутренний слой — запечатывание `dm-v1` (свежий эфемерный ключ
  X25519, nonce 12 байт, AES-256-GCM, метка `corsa-dm-v1`). Его шифротекст затем запечатывается
  внешним слоем (§4–§6) с контекстом: тег `corsa-layer-data-v1`, сеть, профиль 1, `from`, `to`,
  роль копии (`1` копия получателя, `2` копия автора), эфемерный ключ и nonce внутреннего слоя
  **этой же** копии. Копия получателя запечатывается на ключ слоя получателя, копия автора — на
  собственный ключ автора, который обязан совпадать с ключом, выводимым самим автором для этого
  поколения. `ephemeral` и `nonce` остаются как в `dm-v1`; `data` становится текстом `lp1.` (§6).
- **Подпись последней.** Подпись `dm-v1` вычисляется после заполнения обеих копий и поэтому
  покрывает внешний слой. Ретранслятор, не знающий слоя, проверяет и пересылает конверт как любой
  `dm-v1`.
- У сообщения себе по-прежнему две копии с двумя ролями, запечатанные на один ключ.
- **Размер.** Закодированное тело измеряется после запечатывания и не должно превышать 65 536 байт
  (`MaxRelayMessageBodyBytes`); иначе ничего не создаётся (`ErrEnvelopeTooLarge`). Длина зависит
  только от длины внутреннего JSON: 17 137 байт дают тело 65 535, 17 138 — 65 538 и отвергаются
  (классический предел — 18 253). Многобайтовые и экранируемые символы считаются по длине кодировки.

### 12. Классификация и порядок чтения

**Классификация** работает на том разборе, чья подпись проверена, а не на сырых байтах: префикс
лежит внутри base64url(JSON). Классическое `data` — base64url без дополнения, в его алфавите нет
`.`, поэтому `.` в `data` копии помечает многослойную копию, и текст до первой `.` включительно
обязан быть префиксом зарегистрированного профиля.

| Копия получателя | Копия автора | Результат |
| --- | --- | --- |
| без префикса | без префикса | классика |
| `lp1.` | `lp1.` | профиль 1 |
| `mp2.` | `mp2.` | профиль 1 · поколение 2 основной сети |
| `mp1.` | `mp1.` | профиль 1 · `corsa-mainnet` |
| префикс у одной, два разных или незарегистрированный | | `ErrLayerEnvelopeInvalid` |

**Чтение конверта профиля 1** (`EnvelopeReader`, привязанный к сети узла) выполняет шаги по порядку;
класс определяет первая неудача:

1. Подпись и оба адреса — как для любого `dm-v1`.
2. Классификация.
3. Профиль обязан быть из тех, что читаются для личных сообщений (профиль 1); любой другой
   зарегистрированный профиль — `ErrLayerEnvelopeInvalid`.
4. Размер **подписанной** формы — канонической перекодировки проверенного разбора — не больше
   65 536 байт, до разбора какого-либо блоба. Полученные байты не оцениваются: пробелы JSON и
   переводы строк в base64url удлиняют их, не задевая подписи, и их оценка позволила бы транзиту
   вызвать окончательный отказ. Полученное тело ограничивается отдельно: тело `relay_message` — теми
   же 65 536 байтами при приёме, тело, пришедшее push-ем по сессии, — только пределом строки кадра
   соединения. Раньше подписи проверку поставить нельзя: профиль известен только после
   классификации, а классические тела выше предела на прямом пути по-прежнему читаются.
5. Тема кадра должна быть из тех, что несёт профиль (`dm`), и ID кадра должен быть задан.
6. Копия выбирается по адресу, без перебора: `to` читает копию получателя (в том числе сообщение
   себе), `from` — копию автора, остальным отказ.
7. `ephemeral` и `nonce` копии декодируются (канонический base64url, 32 и 12 байт), внешний слой
   открывается через `Opener` идентичности, затем внутренний.
8. Запечатанный `message_ref` обязан быть и совпадать с `{тема кадра, ID кадра, from, to}`.
9. `signed_receipts` обязан быть `true`.

Конверт профиля 1 всегда требует подписанных квитанций: его политика квитанций — `layered_strict`
по одной классификации, в том числе когда внутренний слой не открылся (§15).

Функции уровня пакета (`DecryptForMessage`, `DecryptForIdentity`, `DataEnvelopeReceiptPolicy`,
`VerifyDataEnvelopeForRecipient`) сети не знают. Классические конверты они читают ровно как раньше, а
многослойный отвергают с `ErrLayerReaderUnavailable`, которая ничего не говорит о самом конверте.
Узел и приложение для личных сообщений их больше не вызывают: у них есть читатель узла.
`VerifyEnvelope` (только подпись, используется в транзите) не классифицирует.

Приложение открывает личное сообщение через `EnvelopeReader.OpenForMessage`, который возвращает
открытое сообщение вместе с классификацией из того же чтения, — защита сообщения никогда не узнаётся
повторным разбором, который мог бы разойтись с открывшим. Приложение хранит её в сообщении как
`domain.MessageProtection` — классика, слои зарегистрированного профиля или «не определено» — и
показывает значком защиты ([ui.md](../ui.md)). Этот тип отделён от `EnvelopeProtection`, потому что у
сообщения `dm-v2` нет конверта `dm-v1`: каждая его копия запечатана один раз классическим слоем, внешнего
слоя нет, поэтому оно показывается как классика, но правилам квитанций не выдаётся за классический
конверт.

### 13. Классы неудач

| Класс | Когда | Кто может вызвать |
| --- | --- | --- |
| `ErrLayerEnvelopeInvalid` | незарегистрированный профиль, разные префиксы, подписанная форма больше предела, повреждённые `ephemeral`/`nonce`/блоб, `gen` выше `MaxSupportedLayerGen`, внешний слой не открылся (другой ключ, сеть, роль или порча), внутреннее содержимое — не личное сообщение, `signed_receipts` не `true` | только автор: каждый вход подписан или локален, поэтому это окончательный отказ |
| `ErrSealedUnreadable` | внешний слой открылся, внутренний — нет | у автора устаревший box-ключ получателя — восстанавливаемый класс |
| `ErrEnvelopeAuth` | подпись или адреса, тема, которую профиль не несёт, отсутствующий ID кадра, читающий вне пары, отсутствующий или другой запечатанный `message_ref` | любой на пути — автору не сообщается |
| `ErrEnvelopeMalformed` | байты — не конверт `dm-v1` | любой на пути |
| `ErrLayerReaderUnavailable` | многослойный конверт прочитан без сети; держатель ключа слоя сломался на своей стороне (`layered.ErrLayerOpenerFailed`: нет полного ключа подписи, ключ не выводится) | локальный узел — никогда не окончательно: тот же конверт может открыться при следующей попытке |

Неудача внешнего слоя — вина автора, только когда держатель ключа сообщает, что отвергнут сам
шифротекст (`domain.ErrLayerCiphertextRejected`), или блоб повреждён. Держатель, который вообще не
может выполнить свою часть, ничего не говорит о подписанном автором, и превращение этого в
окончательный отказ позволило бы локальной неисправности навсегда терять подлинные сообщения.

Шаги 5 и 6 выполняются до слоёв, поэтому посредник, сменивший тему кадра или опустошивший его ID,
всё равно получает `ErrEnvelopeAuth`, а не окончательный отказ. Посредник, заменивший ID другим
непустым, эти шаги проходит: конверт, испорченный самим автором, тогда отвергается как
`ErrLayerEnvelopeInvalid` под ссылкой, выбранной посредником. Это безвредно — отказ ничего не
помечает под этой ссылкой (§15) и называет конверт его отпечатком (§14), который определяется только
подписанным содержимым.

### 14. Отпечаток конверта

`fingerprint = SHA-256(unsigned ∥ signature)`, где `unsigned` — канонический JSON, по которому
проверяется подпись (конверт без `signature`), а `signature` — декодированная 64-байтовая подпись;
обе части берутся из проверенного разбора, а не из полученных байтов. `InspectEnvelope` возвращает
отпечаток вместе с классификацией и возвращает его и тогда, когда классификация конверт отвергла.
Приём на узле его не вызывает: отпечаток берётся из собственного чтения
(`EnvelopeReader.AdmitDataEnvelope`), так что на пути приёма конверт проверяется один раз.
`InspectEnvelope` — классификатор приложения для уже сохранённых строк (уведомление восстановления
расшифровки и собственный оригинал автора, §16) и оракул тестов.

Транзит может перекодировать конверт, не задевая подписи. Измеренное поведение декодера,
закреплённое тестами:

| Вариант подлинного конверта | Исход |
| --- | --- |
| переводы строк в base64url тела | принимается, тот же отпечаток |
| другой регистр ключей JSON | принимается, тот же отпечаток |
| пробелы JSON | принимается, тот же отпечаток |
| повтор ключа (побеждает последний) | принимается, тот же отпечаток |
| ненулевые хвостовые биты в тексте подписи | принимается, тот же отпечаток |
| любое изменение декодированной подписанной строки, например экранированный перевод строки внутри `data` | отвергается, `ErrEnvelopeAuth` |

### 15. Приём на узле и политика квитанций

У узла один `EnvelopeReader`: он строится один раз из сети узла при конструировании и больше не
заменяется; приложение (`DMCrypto`) получает тот же читатель, поэтому сообщение никогда не привязано к
одной сети при приёме и к другой при показе. Узел без читателя (тестовая фикстура из литерала
структуры, клиент без узла) читает только классические конверты.

Что узел делает с конвертом `dm`, адресованным ему, по классам из §13:

| Исход | Строка в chatlog | Квитанция | Предыдущий хоп | Множество дедупликации |
| --- | --- | --- | --- | --- |
| прочитан (классика или профиль 1) | сохраняется | delivered, подписанная, когда этого требует политика | подтверждается | помечается |
| `ErrSealedUnreadable` | сохраняется, затем восстанавливается приложением ([encryption.md](../encryption.md)) | delivered | подтверждается | помечается |
| `ErrLayerEnvelopeInvalid` | **нет** | **нет** | **подтверждается** | **не помечается** |
| `ErrEnvelopeAuth`, `ErrEnvelopeMalformed`, `ErrLayerReaderUnavailable` | нет | нет | отказ (`invalid-direct-message-signature`); отправитель повторит | не помечается |

Окончательный отказ не оставляет и пометки `decrypt_failed`: нести её некому, строки нет. Предыдущий
хоп подтверждается, чтобы он перестал повторять сообщение, которое никакая попытка не изменит.
Множество дедупликации и сканирование бэклога намеренно не трогаются: оба ключуются ссылкой на
сообщение, которую автор не подписывает, и пометка позволила бы поддельному кадру с ID подлинного
сообщения подавить это сообщение. Отказ пишется в лог как `layered_envelope_refused` с ID сообщения,
отправителем и отпечатком конверта и считается в `refused_layered_envelopes` ответа
`fetch_network_stats` ([peers.md](peers.md)); повтор уже отвергнутого конверта не пишется в лог как
новый отказ и не считается, но автор уведомляется снова (§16). Слишком большая подписанная форма
попадает в окончательный класс как `ErrLayerEnvelopeInvalid` (§13): читатель оценивает подписанную
форму, которую транзит удлинить не может, поэтому слишком большой её делает только автор.
`ErrEnvelopeTooLarge` — отказ отправки из §11, до приёма он не доходит.

Локальная неисправность читателя (`ErrLayerReaderUnavailable`) отвергается как неверная подпись,
чтобы предыдущий хоп сохранил сообщение, и пишется в лог как `dm_envelope_reader_unavailable` с ID
сообщения и отправителем, чтобы её не приняли за подделку.

Транзит не меняется: узел, не являющийся ни автором, ни получателем, проверяет только подпись и
пересылает.

**Политика квитанций.** При приёме для каждого прочитанного личного сообщения фиксируется политика
`domain.ReceiptSignaturePolicy`:

| Политика | Чем определяется | Неподписанная квитанция принимается | Согласованный канал |
| --- | --- | --- | --- |
| `unsigned` | классический `dm-v1` без `signed_receipts` | да | нет |
| `negotiated` | классический `dm-v1` с `signed_receipts` | только по доказанной прямой сессии со сборкой, не умеющей подписывать | да |
| `strict` | `dm-v2` | никогда | нет |
| `layered_strict` | одна классификация профиля 1, без расшифровки | **никогда**, включая послабление для доказанной прямой сессии | да |

Для `layered_strict` подпись `delivered`, `seen` и `seen_ack` охватывает домен
`corsa-dm-receipt-v2\x00`, 32 байта SHA-256 от канонического конверта без подписи
с добавленной в конец подписью автора (перед хешем указывается его длина), затем поля v1
(сеть, тема, ID, автор, получатель, статус и время Unix в секундах). Каждый участник
сам вычисляет хеш по проверенному конверту. В кадре квитанции хеша нет. Если данных
недостаточно, в том числе после перезапуска, подтверждение отклоняется без перехода
на v1. Подпись привязывает статус к конверту. Она не гарантирует расшифровку и не исключает
потерю сообщения при совпадении ID. Исключения для старых сессий нет.

Неподписанная delivered, отвергнутая для сообщения
`layered_strict` по собственной доказанной сессии получателя, не просто отбрасывается: она
засчитывается в предел, который завершает сообщение как `undeliverable(no_signed_receipt)` (§20).
Политика хранится вместе с сообщением у обеих сторон под
собственным ключом metadata ([chatlog.md](../chatlog.md)), поэтому переживает перезапуск и не зависит
от того, открывается ли ещё тело; узел без хранилища сообщений (`corsa-node`) держит её в памяти с
момента приёма. Сообщение, восстановленное из outbox, получает более строгую из сохранённой политики
и той, которую даёт чтение его собственного конверта; потерянная сохранённая политика заменяется
политикой конверта, а конверт, чтение которого ничего не дало, оставляет сохранённую как есть.
Классический конверт называет политику только внутри запечатанной копии, поэтому классическая копия,
которая больше не открывается, тоже ничего не дала: потерянную сохранённую политику она не превращает
в `unsigned`.

Цена этого выбора названа явно. Строка outbox, metadata политики которой не разбирается, а
классическая копия больше не открывается, не имеет политики вовсе и держится как `strict`:
неподписанная квитанция на неё отвергается — в том числе от старой сборки по доказанной прямой
сессии, — поэтому сообщение повторяется до своего срока доставки, даже если получатель его уже
имеет. Чтение её как `unsigned` позволило бы неподписанной квитанции через relay закрыть сообщение,
которое могло быть `layered_strict`.

Каждый носитель называет свою политику явно: транзитный конверт и широковещательное сообщение
(`global` и любой другой топик, не являющийся личным сообщением) — `unsigned`, потому что ни один из
них не должен этому узлу квитанции; конверт `dm-v2` — `strict`. Значение, не являющееся политикой (нулевое, неизвестное число, потерянный ответ), никогда
не читается как `unsigned`: предикаты отвечают за него как за `strict`, хранилище отказывается
записывать строку с ним (сообщение остаётся у отправителя), а нечитаемая сохранённая политика
восстанавливается как отсутствие политики.

### 16. Уведомление об отказе и восстановление после неудачной расшифровки

Если классическая копия нового подлинного сообщения не открывается
(`ErrSealedUnreadable`), узел молча отбрасывает его. Это относится и к внутренней
копии после успешного открытия внешнего слоя. Даже узел без БД не отправляет
квитанцию или служебное уведомление. Описанный ниже `decrypt_failed` относится
к сохранённым строкам и уведомлениям от других сборок. При окончательном
отказе на внешнем слое действуют §15 и отдельные правила `layer_rejected`.

**`layer_rejected`.** Узел, окончательно отвергший конверт (§15), отправляет автору
control-команду `layer_rejected` ([dm-commands.md](../dm-commands.md)) с payload
`{message_id, fingerprint}`, где `fingerprint` — отпечаток конверта из §14 в нижнем регистре hex.
Она отправляется только для `dm`, адресованного этому узлу кем-то другим, никогда для control-DM, и
шифруется на box-ключ автора из knowledge или на проверенную пару, приложенную к кадру. Отпечаток
берётся из чтения, выполненного при приёме, поэтому отвергнутый конверт повторно не проверяется;
бюджет (ниже) списывается на пути приёма, а затем уведомление запечатывается и отправляется фоновой
задачей, так что поток отвергнутых конвертов не задерживает сессию, которая их доставляет. Бюджет
ограничивает темп запуска таких задач, а не их одновременное число; одновременно выполняются не
больше 4, а уведомление сверх этого отбрасывается без ожидания и без списания бюджета, так что путь
отправки, переставший возвращаться, держит не больше 4 задач. Отказ при
локальном `import_message` или `send_message` ничего не отправляет: локальный кадр пришёл не от
автора, и вызывающему отвечают кодом `layered-envelope-refused` вместо `message_known`
([errors.md](errors.md)).

- **Множество отвергнутых.** Узел помнит отвергнутые конверты только по отпечатку 24 часа, не
  больше 4096, вытесняя самые старые. Повтор в этом окне — под тем же ID сообщения или любым другим —
  классифицируется снова (классификация никогда не пропускается), но не пишется в лог и не считается
  как новый отказ; после окна тот же конверт снова новый отказ. ID сообщения в ключ не входит, потому
  что он не подписан: тот, у кого есть отвергнутый конверт, может повторять его под свежими ID, и
  ключ по ID превращал каждый повтор в новый отказ.
- **Кому сообщают.** Автор принимает уведомление только под тем ID, который он отправил, а этот узел
  не может отличить такой ID от повторённого, поэтому уведомляется каждый ID, под которым пришёл
  конверт, — каждый не чаще раза в 10 минут (автор мог пропустить уведомление и продолжать
  переотправку). Конверт помнит 4 последних уведомлённых ID; вытесненный ID может быть уведомлён
  снова, поэтому предел ограничивает память, а не то, кому сообщают.
- **Бюджет.** У каждого автора корзина на 2 уведомления с пополнением по одному в минуту; она
  оплачивает только первое уведомление о каждом конверте. Каждое уведомление, первое или
  последующее, тратит и корзину всех авторов вместе: 20 с пополнением по одному в шесть секунд.
  Поэтому повтор под чужими ID никогда не истощает корзину автора и сам по себе не задерживает
  подлинный ID. Общую корзину может истощить что угодно дешёвое — повторы под свежими ID, отказы от
  свежих identity, — и это ожидаемо: это предел того, что узел отправляет вообще, и её истощение
  задерживает уведомления, но ничего лишнего не пропускает. Хранится не больше 1024 корзин авторов, и
  переполненная карта забывает только полностью восполненные корзины. Отказ сверх бюджета ничего не
  отправляет, а бюджет спрашивается только тогда, когда уведомление можно запечатать: отказ, для
  автора которого box-ключ ещё не известен, ничего не тратит и не помечает ID уведомлённым, поэтому
  на его повтор ответят, когда ключ станет известен.
- **Автор.** Приложение принимает уведомление только от получателя собственной строки с этим ID,
  только если отпечаток совпадает с отпечатком сохранённого конверта и только если этот конверт не
  классический. Всё остальное пишется в лог как `layer_rejected_notice_refused` и считается как
  отвергнутое. Принятое уведомление пишется как `layer_rejected_notice_accepted` и считается как
  принятое; каждая строка несёт текущий счёт своего вида, и это единственное место, где он виден.
  Принятое уведомление завершает сообщение (§20, «Конечный статус на стороне автора»).

Сборка, появившаяся до этой команды, отбрасывает её вместе с другими неизвестными control-командами.

**`decrypt_failed` с исходом слоя.** Уведомление восстановления после неудачной расшифровки
([identity-lookup.md](identity-lookup.md) §8) несёт `layer_open_outcome`:

| Значение | Смысл |
| --- | --- |
| `outer_opened` | конверт многослойный, внешний слой открылся, внутренний — нет: box-ключ получателя сменился |
| `not_layered` | конверт классический |
| поля нет | сборка, появившаяся до поля; многослойные конверты она читать не умеет |

Читатель, помечающий строку, сохраняет исход в metadata строки (`layer_open_outcome`) той же
записью, и уведомление копирует его оттуда. Строка, помеченная старой сборкой, получает
`not_layered`, если её конверт классический, и не получает уведомления иначе. Чтобы
классифицировать такой конверт, нужен ключ автора; ключ, которого узел ещё не знает, приносит
собственный поиск identity этой задачи, поэтому строка ждёт этого поиска и классифицируется после
него — так же, как всегда отправлялось классическое уведомление. Каждая попытка уведомляет о самой
старой строке, которой уведомление может причитаться: строка, исход которой никто не наблюдал,
пропускается и не задерживает более молодую. Сборка, появившаяся до поля, читает уведомление только
по ID.

Автор решает по собственной сохранённой копии, а не по уведомлению: классической переотправкой
отвечают только на конверт, который автор доказанно видит классическим. Уведомление о многослойном
сообщении допускает переотправку только с исходом `outer_opened` — у получателя сменился box-ключ,
а ключ слоя нет, — и такая переотправка идёт под двумя слоями: она требует слоя, что бы ни
говорило состояние контакта, поэтому классикой не запечатывается никогда, даже после того как
требование контакта снято; пока ключ слоя не известен, она ждёт в очереди получателя (§20). Любой
другой исход называет получателя, который не прочёл бы и многослойную переотправку, и ничего не
переотправляется: без исхода сборка получателя вообще не читает слой, и это завершает контакт
(§20, «Конечный статус на стороне автора»); `not_layered` пишется в лог как
`decrypt_failed_layered_original_held`. Уведомление о сообщении, уже завершённом как
недоставляемое, переотправки не допускает, а переотправка, поставленная в очередь до завершения,
снимается без отправки (`decrypt_recovery_resend_of_settled_retired`). Сообщение `dm-v2` вообще не является конвертом dm-v1
и распознаётся по префиксу: уведомление о нём пишется в лог как `decrypt_failed_v2_original_held`,
поставленная в очередь переотправка снимается как `decrypt_recovery_v2_resend_retired`, и классически
оно не переотправляется никогда — этот путь его и раньше не переотправлял. Собственная копия dm-v1,
которая не классифицируется, пишется как `decrypt_recovery_original_unclassified` и тоже не
переотправляется.

### 17. Обмен ключами

**Статус.** Узел публикует `layer_keys` в собственной записи, отвечает на запросы своих ключей слоя
и умеет получить ключ контакта; поле `layer_keys` записей идентичности он читает. Отправка под двумя
слоями включена (§19); объявленные ключи контакта закрепляются и кэшируются в его требовании слоя
(§18).

**Объявление в записи.** Подписанная запись идентичности владельца называет его ключи в
необязательном поле `layer_keys` ([identity-lookup.md](identity-lookup.md), §2): `{kind, gen, kid}`
на ключ, где `kid = SHA-256(ek)` (§3). Запись несёт имя, а не ключ в 1184 байта, поэтому укладывается
в лимит body, а подпись над body делает `kid` словом владельца.

**Публикация.** Собственная запись узла ([identity-lookup.md](identity-lookup.md), §4) несёт

```json
"layer_keys": [{"kind": 1, "gen": 2, "kid": "<43 символа base64url>"}]
```

где `kid = SHA-256(ek)` ключа ML-KEM-768 поколения 2, выведенного из seed идентичности для сети узла
(§3), — того самого ключа, который отдаёт `key_material`, поэтому объявленный kid всегда называет
ключ, который узел выдаёт.

- **Условие — свойство сборки.** Сборка публикует, если читает конверты профиля 1 и подтверждает их
  только подписанными квитанциями (§15) — это и обещает контакту объявленный ключ. Из настроек узла
  учитываются только личные сообщения: запись с `dm: false` ключа не объявляет, потому что узел его
  не выдаёт. `CORSA_ENABLE_DATAGRAM_V1` в условие **не** входит: узел, выключивший плоскость
  датаграмм, поле сохраняет, потому что запись без него выглядела бы для контактов как понижение
  версии. Политика — значение спецификации собственной записи сборки (`selfRecordLayerKeysPolicy` в
  `internal/core/node/self_record.go`), а не глобальный переключатель, поэтому оба направления ниже
  проверяются тестами.
- **Перевыпуск.** Сохранённая собственная запись сравнивается с тем, что выпустила бы сборка, включая
  утверждение `layer_keys`: запись без поля (первый запуск публикующей сборки), с другим kid, с
  повреждённым полем или со списком других ключей перевыпускается с seq+1; совпадающая отдаётся как
  есть.
- **Откат.** Сборка, которая не публикует, перевыпускает сохранённую запись с полем без него, с
  seq+1 — она не продолжает объявлять ключ, обещание которого может не выполнить.
  Возврат на публикующую сборку снова перевыпускает запись с полем.
- **Точка невозврата для сети.** Опубликовав ключ, узел показал его контактам. Откат снимает поле
  записью с большим seq; начиная с шага, на котором контакты запоминают объявленные ключи, такая
  запись читается ими как «контакт понизил версию», а не как «ключа не было». Поэтому откат
  опубликовавшего узла — заметное событие, а не тихое.
- **Размер.** Поле с одним элементом добавляет к телу 86 байт. Самая большая запись, которую
  выпускает узел, — `dm` с box-полями, 8 имён dtype по 64 символа, `min_session`, наибольшие
  `issued_at` и `seq` и `layer_keys` — занимает 983 из 2048 байт лимита тела (1423 из 2900 для всего конверта;
  `TestIssuedRecordWithLayerKeysFitsTheBodyCap`). Владелец отказывается выпускать элемент, который
  читатель счёл бы повреждением: невалидный элемент, поколение дважды, поле больше 512 байт.
- **Не в ссылках.** Ссылка `corsa:` и её QR остаются тройкой ключей из
  [identity-lookup.md](identity-lookup.md) §9; `layer_keys` не несёт ни то, ни другое.

**Архив проверки совместимости с v2.6.72** (последний выпуск до поля), на выпущенном бинаре (§9): выпуск разбирает
запись с незнакомым ему полем, принимает её из `push_identity`, не закрывая сессию, и хранит тело и
подпись как есть — запись контакта попадает в его хранилище доверия байт в байт. На `get_identity`
чужой записью он не отвечает никогда (отвечает только владелец), поэтому третий узел получает запись
через него как через транзит — тоже байт в байт, с валидной подписью и `layer_keys`, прочитанным
как Declared с тем же kid. `key_material` и сообщения `lp1.` через него проходят по-прежнему.

**Датаграмма.** Один тип `key_material` в режимах `request` и `response`, класс control,
`AnswersTo = [key_material]` (отвечает сам себе), доказательство отправителя — в полезной нагрузке
([datagram.md](datagram.md)):

| Режим | Заголовок | Полезная нагрузка |
| --- | --- | --- |
| `request` | `src` — свежая случайная ненулевая метка 20 байт, `dst` — владелец, `route_policy` `best` (повтор — `explore`) | `v(1)=1 ∥ op(1)=1 ∥ kind(1) ∥ gen(8, big-endian) ∥ нулевое заполнение` |
| `response` | `src` — владелец, `dst` — метка | `v(1)=1 ∥ op(1)=2 ∥ kind(1) ∥ gen(8, big-endian) ∥ ek` |

Длина задаётся `kind`, и запрос дополняется до длины ответа — 1195 байт для `kind 1`, — поэтому
обмен ничего не усиливает. Ни одно направление не несёт адреса спрашивающего и подписи: метка
связывает ответ с вопросом, а `kid` из подписанной записи подтверждает `ek`. Полезная нагрузка
читается строго: точная длина, `v`, `op` своего направления, вид, у которого есть ключи, нулевое
заполнение и поколение в `1..MaxSupportedLayerGen`; всё остальное отвергается до того, как слой
займёт какое-либо место.

**Ответ.** Узел отвечает только на запрос к себе — своим ключом запрошенного поколения, выведенным
один раз при старте, а не на каждый запрос; из вывода выходит только публичный ключ. Узел, не
принимающий личных сообщений, ключей не раздаёт. Ошибочный запрос получает тишину. Частота
ограничивается до того, как ответ сформирован: корзина на входной канал (8 сразу, затем один в
5 с; не больше 1024 корзин, и заполненный набор забывает только полностью восполненные) и одна
глобальная (32 сразу, затем один в секунду). Ограниченный запрос завершается повторяемой
неудачей, поэтому его ключ реплея не фиксируется.

**Запрос.** `RequestLayerKey(ctx, target, announcement)` принимает `{kind, gen, kid}`, которые
вызывающий прочитал из проверенной записи цели. Запрос, на который нельзя ответить (нет цели, сам
узел, вид без ключей, неподдерживаемое поколение, нулевой kid), отвергается сразу. Один вызов
отправляет до 3 запросов, каждый под свежей меткой, зарегистрированной до отправки, ждёт каждый до
2 с и делает паузы около 1 с и 2 с (±25 %); повтор идёт с `explore` и обходит первый хоп, через
который ушёл предыдущий запрос. Ответ принимается только для метки вызова в полёте, от той цели,
которую этот вызов спросил, и только если он разбирается, совпадает по виду и поколению, его хеш
равен ожидаемому `kid` и это допустимый ключ инкапсуляции ML-KEM-768, — всё это проверяется до
того, как слой захватит reverse-место, поэтому неверный ответ стоит только бюджета проб записи, а
следующий верный ответ всё ещё принимается, пока остаётся проба: reverse-запись метки допускает 4
отвергнутых ответа ([datagram.md](datagram.md) §4.3), а ответ после четвёртого отказа слой
отбрасывает даже верный, и вызов ждёт своего следующего запроса. Собственного срока у попытки нет:
её метки живут ровно столько, сколько вызов, — не больше примерно 9 с или меньше, если раньше
закончился контекст вызывающего, — и забываются при его возврате, что освобождает и их
reverse-места. Поздний ответ, после конца вызова, метки не находит и ничего не меняет. В полёте не
больше 16 вызовов.

**Метаданные, принято осознанно.** Запрос не шифруется и идёт обычным маршрутом: каждый
транзитный узел на пути видит, что некий узел спрашивает у `dst` его ключ слоя, — не какой узел,
потому что `src` — свежая случайная метка, но то, что к `dst` обращаются, и по времени — примерно
когда кто-то собирается ему писать. Это отступление принято сознательно: тот же транзит уже видит
поиск `get_identity`, который предшествует первому сообщению, и скрытие одного обмена ключами
ничего бы не скрыло. Без плоскости датаграмм
(`CORSA_ENABLE_DATAGRAM_V1` выключен) никто не спрашивает и не отвечает, а `RequestLayerKey`
завершается `ErrLayerKeyChannelUnavailable`.

**Где живут пины.** Закрепление `kid` контакта, правило конфликта и сохранённый ключ живут в
требовании слоя к контакту (§18). Запись попадает туда, когда путь отправки разрешает контакт или
читает сохранённую запись (§18, §19); сами пути поиска и проталкивания туда ничего не пишут.

```mermaid
sequenceDiagram
    participant A as Спрашивающий
    participant N as Сеть
    participant B as Владелец
    A->>A: прочитать {kind, gen, kid} из подписанной записи B
    A->>A: зарегистрировать метку L для вызова
    A->>N: request L → B, kind, gen, заполнение
    N->>B: request
    B->>B: ограничение частоты (канал, глобально)
    B-->>N: response B → L, ek (вычислен заранее)
    N-->>A: response
    A->>A: авторизация: L в полёте, subject B, SHA-256(ek) = kid, ek — ключ KEM
    A->>A: обработчик завершает вызов
```

key_material: спрашивающий получает ключ инкапсуляции владельца по kid из его записи

### 18. Требование слоя к контакту и выбор защиты

**Статус.** Реализовано, покрыто тестами и вызывается путём отправки Desktop и SDK (§19).

**Требование.** Автор хранит одно требование на сеть, свою идентичность, контакт и kind
(`domain.ContactLayerRequirementKey`) в таблицах миграции `0010` ([storage.md](../storage.md)):
обязателен ли kind (никогда, с seq записи или снят на seq), пины `gen → kid` с однократной записью,
счётчик конфликтов, сохранённый ключ лучшего закреплённого поколения, seq, на котором контакт понизил
версию, последний отрицательный ответ (seq и время), пометку пользователя «классика, пока нет
ключей» и время последней проверки. Меняют его только правила слияния из `internal/core/service`
(`contact_layer_requirement_rules.go`), каждое — в одной транзакции над сохранённым состоянием:

- **Положительная запись** — проверенная запись контакта со списком ключей kind, от кого бы она ни
  пришла — делает kind обязательным (seq только растёт), закрепляет каждое ещё не закреплённое
  поколение из списка (тот же kid повторно ничего не меняет), снимает пометку «классика, пока нет
  ключей», как только kind становится обязательным, и ставит время проверки. Понижение версии она
  снимает только с seq выше него. Снятое требование возвращается только записью с seq выше снятия;
  запись с seq не выше снятия ничего не требует и пометку тоже оставляет.
- **Конфликт ключа** — запись, называющая другой kid для закреплённого поколения, — меняет только
  счётчик конфликтов (один на запись): такая запись ничего не закрепляет и ничего не поднимает. Узел
  пишет в лог `layer_key_conflict` с контактом и поколением. Ключом остаётся закреплённый: ключ
  поколения не меняется никогда, значит другой kid — подделка или повреждённая запись, и конфликт
  помечает отправленные под пином сообщения, а не блокирует их.
- **Ключ** сохраняется только как ключ лучшего закреплённого поколения и только если SHA-256(`ek`)
  равен пину этого поколения; проверка повторяется перед каждым использованием, а не только при
  сохранении.
- **Отрицательный ответ** — только живой ответ собственного узла контакта — ответ на `get_identity`
  с проверенным `target_proof` или его `push_identity` по собственной сессии, — в записи которого
  нет ключей kind; запись держателя без kind не говорит ничего. Он хранится с seq и временем и действует
  24 часа; ответ старше этого или с seq ниже лучшего известного игнорируется. Выше seq требования он
  помечает контакт как понизивший версию, и это состояние временем не снимается: снимает только
  положительная запись с большим seq.
- **Снятие** — явное действие пользователя и ничто другое. Оно запоминает лучший известный seq (или
  увиденный пользователем, если он больше), поэтому снова требует kind только более новая запись с
  ним; пины, счётчик и сохранённый ключ остаются.
- **Пометка «классика, пока нет ключей»** — тоже явная настройка пользователя, для контакта, который
  не может ответить на поиск: сборки до слоя или любого контакта узла без плоскости датаграмм. Сама
  она не ставится ничем, и пользователь снимает её так же явно. Для контакта с обязательным kind она
  отклоняется (`domain.ErrContactLayerRequired`): там она не действовала бы (строки 1–3 идут раньше
  строки 5), а сохранённая настройка, которая молча ничего не делает, вводила бы в заблуждение.
  Заканчивает её первая запись, делающая kind обязательным.

**Выбор защиты.** Для одного сообщения решают сохранённое требование, время и наличие у узла
плоскости датаграмм — при политике автора. Строки читаются сверху вниз, решает первая подошедшая:

| # | Состояние контакта | `prefer_layered` | `require_layered` |
| --- | --- | --- | --- |
| 1 | обязателен, понизил версию | удержание («контакт понизил версию»), предложена разовая классика | удержание |
| 2 | обязателен, закреплённый ключ известен и сверен | два слоя; отметка при конфликте ключа; запись освежается в фоне после 24 ч | так же |
| 3 | обязателен, ключ неизвестен | удержание («ожидает ключ»), сначала поиск ключа, предложена классика | удержание, сначала поиск ключа |
| 4 | не обязателен, отрицательный ответ моложе 24 ч | классика с отметкой «без слоя» | удержание («политика требует слой») |
| 5 | не обязателен, пометка «классика, пока нет ключей» | классика с отметкой «без слоя» | удержание («политика требует слой») |
| 6 | не обязателен, ничего не известно | удержание, сначала поиск записи, предложена классика | удержание, сначала поиск записи |

Без плоскости датаграмм строка 3 удерживает с причиной «канал ключей недоступен» и поиска не
просит: спросить нечем. Снятое требование считается необязательным. Потерянный или неотвеченный
запрос ключа сам по себе никогда не превращается в классическую отправку: сообщение остаётся в
строке 3.

**Какие строки что-то ищут.** Строка 6 ищет запись (вживую спрашивается собственный узел контакта,
см. ниже), строка 3 — ключ (а вместе с ним и запись), строка 2 освежает запись в фоне. Строки 1, 4 и
5 ждут, пока запись придёт, и ничего не спрашивают: таблица поиска там не называет, а такой выбор по
умолчанию оставляет сообщение в ожидании, а не отправляет его классикой. Помеченный контакт никогда
не ищется, поэтому перед решением о нём шлюз читает запись, которая уже есть у узла
(`Service.VerifiedRecord`, только хранилище доверия, без сети): запись контакта, которая называет
kind, сделала бы его обязательным и не называет другого kid для закреплённого поколения, сливается как
положительная. Так пометка заканчивается первой такой записью, каким бы путём она ни дошла до узла,
и сообщение решают уже строки 2–3. Без сохранённой записи помеченный контакт остаётся в строке 5.
Поэтому удержанное при
`require_layered` сообщение в строках 1, 4 и 5 выходит только по записи, которая дошла до узла сама
(поиск другого пути, push), а в строке 4 — ещё и когда отрицательному ответу исполнится 24 часа и
начнёт действовать строка 6.

**Получение ключа контакта (узел).** `Service.VerifiedRecord(network, peer)` читает проверенную
запись контакта из хранилища доверия — seq, `layer_keys` и время сохранения. Хранилище доверия не
помнит, откуда пришла запись; одно происхождение узел хранит рядом
(`layer_record_push_origin.go`): запись, которую контакт сам протолкнул по собственной сессии, и
момент этого push. Вид утверждает этот момент как живой ответ, пока сохранённая запись — всё ещё
протолкнутая; запись, пришедшая в хранилище любым другим путём, живого ответа не утверждает, а ответ
на поиск утверждает получивший его поиск. Каждый принятый push (новая запись или та же снова)
дополнительно объявляется в шине как `identity.record.pushed` — только с именем контакта. `Service.EnsureLayerKey(ctx, request)` выполняет два шага —
A, запись; B, ключ через `key_material` (§17) по закреплённому kid, если он есть в запросе, иначе по
лучшему поколению, объявленному в записи, — и возвращает найденное на каждом, явно отмечая
отсутствующее.

Шаг A сначала спрашивает собственный узел контакта: один `get_identity` с `target_proof` и без
других требований — на проводе это обычный поиск ([identity-lookup.md](identity-lookup.md)) — под
новой меткой, ожидание 2 секунды. Ответ засчитывается только с доказательством контакта над этой
меткой, точными байтами запроса и записью; авторизатор post_identity проверяет это до того, как
ответ займёт обратный слот. Доказанный ответ попадает в хранилище доверия как любая проверенная
запись (поэтому запись с kind становится положительным сигналом для любого, кто её прочтёт, — в
том числе для необязательного допуска записей собственных сообщений: min2-запись получателя
становится «уже доступной» записью роли получателя, и одна отправка зарабатывает защиту relation и
для получателя, и для фактического следующего хопа; authority этому допуску поиск не добавляет
([допуск записей own-DM](../design/session-v2-own-dm-record-admission.md))) и
отмечается в результате как живой ответ с моментом прихода — но только пока это лучшая запись в
хранилище: ответ старше сохранённой записи или другая запись под тем же seq не являются текущим
заявлением контакта и живыми не отмечаются. Живой ответ без kind — тот отрицательный сигнал, который
учитывает сервис. Контакт, который не ответил (нет маршрута, нет плоскости датаграмм у одной из
сторон, старая сборка без поиска идентичности), не даёт сигнала никакого знака: тогда шаг A читает
сохранённую запись, которая утверждает живой ответ, только если это собственный push контакта.
Живых вопросов в полёте не больше 16, отдельно от 16 вопросов о подписанных квитанциях в том же
реестре, поэтому одни не могут вытеснить другие. Ответ пробы присутствия живым ответом не
отмечается.

| Запись (A) | Ключ (B) | Результат |
| --- | --- | --- |
| найдена | получен | оба |
| найдена | не получен | запись и ошибка B: `ErrLayerKeyChannelUnavailable` (нет плоскости датаграмм), `ErrLayerKeyNotReceived` (бюджет вызова исчерпан), `ErrLayerKeyRequestsBusy` (16 вызовов в полёте), ошибка контекста |
| не найдена, пин задан | получен | только ключ |
| не найдена, пина нет | — | ничего, `ErrLayerKeyRecordUnknown`; ничего не отправлено |
| найдена, ключей kind нет, пина нет | — | запись, `ErrLayerKeyNotAnnounced`; ничего не отправлено |

Запрос для чужой сети или некорректный запрос завершается `ErrLayerKeyRequestInvalid` до обоих
шагов. Этап датаграмм ограничен одним живым вопросом и одним `RequestLayerKey`: не больше трёх запросов,
повторы — в обход первого хопа предыдущего. Доменные мьютексы узла не удерживаются: живой вопрос
регистрирует метку под собственной блокировкой реестра, ответ попадает в хранилище доверия через
сток каждой проверенной записи, запись копируется под собственной блокировкой хранилища доверия, а
запрос ключа идёт через обмен, чья блокировка снимается до отправки.

Полный узел `xor` сначала запрашивает [ключ и запись через DHT](overlay_find_node.md#сообщения-и-ключи).
На попытку отводится до половины оставшегося времени, максимум 12 секунд.
Если проверенная пара не получена, узел переходит к этапу датаграмм из таблицы.
Неудача поиска не снимает привязку ключа и требование слоя.

**Получение слоя контакта (сервис).** Сервис обращается к узлу через узкий интерфейс
`service.LayerKeyResolver` (`VerifiedRecord`, `EnsureLayerKey`), который реализует `*node.Service`.
Одно обновление контакта просит у `EnsureLayerKey` ключ, закреплённый за лучшим поколением, если он
есть, и сливает ответ в строгом порядке: сначала запись (положительная запись делает слой
обязательным и закрепляет её kid; живой ответ без kind — отрицательный сигнал, хранится с seq и
временем; всё остальное никуда не пишется), затем ключ — он сохраняется только под пином, который
сделала эта запись. Каждая комбинация — свой исход:

| Запись | Ключ | Что сохранено |
| --- | --- | --- |
| найдена | получен | требование и его пин, затем ключ |
| найдена | не получен | требование и его пин; сообщение ждёт ключ, причину называет ошибка узла |
| только сохранённая запись, без живого ответа | получен по её kid | как выше; сохранённая запись без kind отрицательным сигналом не является |
| ничего | — | ничего; слой контакта остаётся неизвестным |

Если требование записать не удалось, ключ не сохраняется и обновление завершается ошибкой: ни одно
сообщение не запечатывается ключом, который не закреплён сохранённым требованием, а вызывающий
повторяет по своему расписанию.

Перед каждым решением о контакте, к которому kind обязателен, шлюз также читает запись, которую
держит узел (`VerifiedRecord`): если это собственный живой ответ контакта без kind, свежий, с seq
выше seq требования и выше уже сохранённого понижения, он сливается как отрицательный сигнал, и
контакт сохраняется понизившим версию раньше, чем что-либо запечатывается под слоем, который он
больше не читает (`mergeLiveRollback`). Всё остальное не записывается.

**Где живут зависимости.** Резолвер, хранилище требований и часы принадлежат шлюзу защиты, который
собирает клиент (§19), а не роутеру: `service.NewDMRouter(client, opts)` принимает клиента
единственным обязательным аргументом (nil даёт `ErrDMRouterDependencyMissing`), а `DMRouterOpts`
несёт необязательных участников — файловый мост, шину событий и монитор статуса. Каждый путь
отправки клиента, включая роутер, доходит до одного и того же шлюза.

**Остановка доставки на конечном статусе.** `Service.StopOutgoingDelivery(ctx, ref, reason)`
завершает доставку собственного личного сообщения узла, которое стало недоставляемым: уходят
конверт из бэклога, повтор отправителя, запись статуса outbound и все его кадры в очередях, а
бэклог-пуш, собранный мгновением раньше, его уже не передаст. В отличие от отзыва она ничего не
просит у собеседника (никакого `message_delete`: сообщение не удалено), не ставит и не снимает
утверждение «никогда не отправлялось» и не берёт заморозку. Повторный вызов ничего не находит и
завершается успешно. С `ErrInvalidStopDelivery` отказывает сообщению другого автора, теме не `dm`,
отсутствующим id, получателю или причине. Кадр, уже ушедший в отправку, — на проводе, отозвать его
нельзя.

### 19. Отправка под двумя слоями

**Статус.** Включена в Desktop и SDK; проверена сквозным тестом между двумя узлами этой сборки и
против последнего релиза до слоя (ниже).

**Один шлюз.** Каждое личное сообщение темы `dm`, которое отправляет приложение, запечатывает один
шлюз — `service.DMProtection` (`dm_protection.go`). Каждый путь отправки доходит до него через
`DMCrypto.sendDirectMessageWithResidence`, а очередь удержанных сообщений — через
`DMCrypto.replacePendingDM`:

| Путь | Вход | Ждёт разрешения контакта |
| --- | --- | --- |
| сообщение из поля ввода | `DMRouter.SendMessageAsync` → `DesktopClient.SendDirectMessage` | да, вне барьера переписки, затем отправляет |
| команда `sendDm` (RPC, консоль, `Execute` в SDK) | `DMRouter.SendMessage` → `DesktopClient.SendDirectMessage` | нет |
| анонс файла | `DMRouter.SendFileAnnounce` → `FileTransferBridge.PrepareAndSend` → `DesktopClient.SendDirectMessage` | да, как поле ввода |
| SDK | `Runtime.SendDirectMessage` → `DesktopClient.SendDirectMessageWithOwnDMResidence` | нет |
| переотправка восстановления после неудачной расшифровки | `recoveryManager.tryResend` → `DMCrypto.SendDirectMessage` | нет |
| очередь удержанных сообщений (§20) | `DMRouter.drainPendingTo` → `DMCrypto.replacePendingDM` | да, вне барьера переписки |

Клиент собирает шлюз поверх своего узла (резолвер из §18, сеть узла и его собственный
опубликованный ключ слоя) и базы состояния (хранилище требований). Клиент без любого из них шлюза не
имеет, и каждая отправка завершается `ErrDMProtectionUnavailable`: пути, который запечатывает
классикой из-за отсутствия шлюза, нет. То, чего шлюз не видит, остаётся классикой: control-DM
(`SendControlMessage`, уведомления об отказе из §16) и квитанции. Конверт, который клиент собирает
сам и передаёт узлу по RPC (`sendMessage`, `importMessage`), тоже не проходит шлюз, но требования
контакта держится: на узле с desktop-клиентом свой кадр `dm` контакту с обязательным слоем
сохраняется, только если его конверт проверяется как конверт этого узла и несёт внешний слой;
классический отвергается с `ErrClassicRefusedForRequiredLayer` и до узла не доходит
([rpc/message.md](../rpc/message.md)).

**Одно сообщение.** Путь отправки один раз ставит `created_at` (UTC, целые секунды), и обе копии и
кадр несут это одно время: ни одна печать не читает часы (`directmsg.ErrMessageTimeMissing`).
Дальше:

1. Заметка самому себе запечатывается под двумя слоями, обе копии — под собственным ключом автора;
   требования контакта у неё нет.
2. Иначе шлюз читает сохранённое требование контакта и решает по таблице из §18.
3. Где таблица что-то ищет до отправки (строки 3 и 6), шлюз никогда не ждёт: он запускает
   разрешение контакта в фоне или оставляет идущее доходить и решает по сохранённому состоянию как
   есть — сообщение удерживается. Путь, которому ждать можно (таблица выше), присоединяется к
   разрешению до печати, вне всего, что держит, и шлюз затем решает по тому, что разрешение
   сохранило.
4. Запечатывает как решено. **Два слоя:** ключ — закэшированный ключ лучшего запиненного поколения,
   и в самой печати SHA-256(`ek`) сверяется с пином этого поколения, а kid ключа — с пином;
   расхождение не запечатывает ничего. Копия автора — под собственным ключом автора. Строка 2 ещё
   запускает фоновое обновление записи старше 24 часов, и сообщение его не ждёт. **Классика:**
   `dm-v1` с пометкой «без слоя». **Удержание:** ничего не запечатывается; шлюз отвечает
   `ErrLayerKeyPending`, текст которого называет причину из таблицы (`awaiting_key`,
   `contact_downgraded`, `key_channel_unavailable`, `layer_unknown`, `policy_requires_layer`), а
   путь отправки сохраняет сообщение ожидающей строкой очереди получателя (§20); вызывающий получает
   эхо с `awaiting_key`, а не ошибку. Сообщение, которое само требует слоя
   (`OutgoingDM.RequireLayer`, переотправка многослойного оригинала), удерживается там, где таблица
   запечатала бы его классикой.

Разрешение записывает требование до того, как под ним что-то запечатано, и неудачная запись под ним
ничего не запечатывает: разрешение заканчивается как ничего не узнавшее, и сообщение решается по
сохранённому состоянию — удерживается там, где таблица ищет контакт. Эхо отправки и сохранённая копия
называют защиту, которую печать действительно применила, и автор читает свою копию `lp1.` после
рестарта через читатель конвертов узла.

**Одно разрешение на контакт.** Идущие разрешения хранятся по контактам
(`dm_protection_lookups.go`): каждое сообщение контакту присоединяется к идущему, поэтому узел
спрашивают один раз, сколько бы сообщений ни ждало, и два ответа никогда не наперегонки пишут в
сохранённое требование. Разрешение идёт под собственным бюджетом 15 секунд, отвязанным от отмены
отправителя, который его запустил, — нетерпеливый отправитель не выбрасывает наполовину полученный
ключ, ответ сохраняется для следующего сообщения. Зато оно ограничено временем жизни клиента:
`DesktopClient.Close` не даёт запускать новые разрешения, отменяет идущие и дожидается их до
закрытия базы состояния, поэтому ни один ответ не пишется в закрытую базу. Разрешение, закончившееся без записи и ключа
вместе или с неудачной записью, ставит контакт на паузу 30 секунд: сообщения в это время решаются по
сохранённому состоянию без нового вопроса, и ни один путь не ждёт разрешения, которое не
запущено.

**Ожидание в роутере.** Отправка роутера держит барьер стирания своего диалога с момента, когда
прочитала штамп диалога. Если путь, который ждёт (поле ввода, анонс файла, очередь), собирается
дождаться поиска контакта, роутер на время ожидания отпускает
барьер — стирание диалога не задерживается на 15 секунд, — потом берёт его снова и заново сверяет
штамп. Диалог, стёртый во время ожидания, завершает отправку с `ErrConversationDeleteInflight`, и
ничего не запечатывается.

**Что видит автор.** Удержанное сообщение остаётся в переписке пузырём с отметкой «ожидает ключ» и
уходит само, когда ключ станет известен (§20); в поле ввода ничего не возвращается. Удержанный анонс
файла — такое же сообщение: его файл хранится, а передача показывает `awaiting_send`, пока анонс не
уйдёт ([file_transfer.md](file_transfer.md)). SDK и `sendDm` говорят, что из двух произошло
(`queued` или `awaiting_key`). Удержанная переотправка восстановления встаёт в очередь получателя, и
восстановление с ней закончено. Экспериментальная ветка `dm-v2`
запечатывает только классический слой и для контакта, которому слой обязателен, отвергается
(`ErrClassicRefusedForRequiredLayer`) до какой-либо печати.

**Размер.** Предел конверта из §11 соблюдается на пути отправки: самое большое ASCII-тело, которое
запечатывается под двумя слоями, — 16 887 байт (17 137 байт внутреннего JSON, конверт 65 535 байт);
на байт больше — `directmsg.ErrEnvelopeTooLarge`, ничего не сохраняется, и сообщение не
перезапечатывается классикой.

**Контакты старых сборок.** При политике по умолчанию (`prefer_layered`):

| # | Контакт | Что происходит |
| --- | --- | --- |
| 1 | сборка, объявляющая ключ слоя, достижима | первое сообщение разрешает её (живая запись, ключ по `key_material`), дальше два слоя |
| 2 | сборка до слоя, её собственный узел достижим | её живой ответ не называет ключа: классика с пометкой «без слоя»; через 24 часа вопрос повторяется |
| 3 | контакт с уже сохранённым требованием | решение по сохранённому состоянию без ожидания: два слоя под закэшированным ключом или классика в течение 24 часов после отрицательного ответа |
| 4 | сборка до слоя не в сети, любой контакт, которого никто не может разрешить, или каждый контакт узла без датаграммной плоскости (умолчание SDK) | удержание на любом пути: строка `awaiting_key`, которая уходит, когда контакт ответит; каждое следующее сообщение в течение 30 секунд удерживается сразу |

Строка 4 — регрессия относительно отправки одной классикой: сообщение контакту не в сети раньше
сохранялось и доставлялось позже. Шлюз сам не превращает удержание в классическую отправку.
Явный выход для такого контакта — пометка «классика, пока нет ключей» из §18: SDK ставит и снимает её
методами `Runtime.MarkContactClassicUntilKeys` / `ClearContactClassicUntilKeys`
([sdk.md](../sdk.md)), RPC — командами `markContactClassicUntilKeys` /
`clearContactClassicUntilKeys`, обе `TransportLoopbackOnly` с аутентификацией
([rpc/message.md](../rpc/message.md)). Desktop предлагает и то и другое: меню контакта ставит и
снимает пометку, а ожидающее сообщение можно отправить без слоя (§21, [ui.md](../ui.md)).

**Исполнимые проверки.** `internal/core/service/dm_protection_test.go` (решение, сверка пина перед
каждым использованием, порядок записи и печати, одно разрешение на контакт, пауза),
`dm_protection_send_test.go` (ожидание роутера вне барьера, стирание во время ожидания,
восстановление, граница размера, отказ `dm-v2`), `dm_protection_two_node_test.go` (два узла этой
сборки через роутер), `sdk/dm_protection_test.go` (рантайм SDK идёт через шлюз),
`dm_protection_classic_mark_test.go` и `contact_classic_mark_rules_test.go` (пометка: классика без
поиска, удержание при `require_layered`, снова удержание после снятия, отказ для контакта с
обязательным слоем, конец пометки по сохранённой записи с ключами), `sdk/contact_layer_test.go`
(пометка через SDK без плоскости датаграмм) и под тегом
`interop` — `internal/core/node/dm_protection_interop_test.go`: сообщение релизу — классика,
читаемая читателем только классики; два узла этой сборки, достижимые друг для друга только через
релиз, обмениваются сообщением под двумя слоями с подписанной delivered, и автор читает свою копию
после рестарта.

### 20. Ожидающие сообщения и конец доставки

**Статус.** Печать ожидающего сообщения, очередь, которая его держит, дверь замены на узле и предел
неподписанных квитанций реализованы и покрыты тестами. Очередь обслуживает каждый путь отправки из
§19: роутер, `DesktopClient.SendDirectMessage`, `SendDirectMessage` из SDK, анонсы файлов и
переотправку восстановления. Предел включён.

**Печать ожидающего сообщения.** Сообщение, удержанное до ключа слоя получателя, ждёт в своей
строке, и эта строка должна быть аутентифицирована, а не только зашифрована: box-ключ и ключ слоя
публичны, поэтому печать на них позволила бы тому, кто может писать в базу, но не может прочитать
файл идентичности, подложить строку, которую узел потом запечатал бы и подписал от имени автора.
Поэтому ключ симметричный и выводится из сида Ed25519 — единственного секрета файла идентичности
(`identity.SealPending` / `OpenPending`, `internal/core/identity/pending.go`):

```
PRK   = HKDF-Extract(SHA-256, salt = "corsa-dm-pending-salt-v1", IKM = сид Ed25519)
info  = "corsa-dm-pending-v1" ∥ 0x00 ∥ u16be(len(network)) ∥ network ∥ self(20)
key   = HKDF-Expand(PRK, info, 32)                            AES-256-GCM
AAD   = info ∥ recipient(20) ∥ u16be(len(id)) ∥ id ∥ i64be(created_at, секунды unix)
        ∥ u32be(created_at, наносекунды) ∥ policy(1) ∥ u8(count) ∥ kind(1) × count
body  = prefix ∥ base64url-без-паддинга(nonce(12) ∥ шифротекст ∥ тег(16))
```

AAD связывает всю строку: сеть, автора, получателя, id, время составления и решение, под которым
сообщение удержано (`domain.PendingDMDecision`: политика защиты автора и виды слоя, которые требовал
контакт, отсортированные и без повторов, чтобы одно решение всегда кодировалось одними байтами).
Подлинное тело, перенесённое в другую строку или под более слабое решение, не открывается. Ключ не
зависит от box-ключа X25519, поэтому голый импорт Ed25519 открывает то, что было записано до него.
PRK и ключ стираются до возврата из вызова, а выведенный ключ входит в сканер утечки тестов секретов
(`internal/testutil/secretscan`) во всех кодировках, включая десятичную. Для новых
строк основной сети сервис использует `pd2.` с ID `corsa-mainnet`, для старых читает
`pd1.` с ID `gazeta-devnet`. В частной сети используется `pd1.` с её ID. Префикс
однозначно определяет ключ и AAD до открытия строки.

| Ошибка | Смысл |
| --- | --- |
| `identity.ErrPendingOpenFailed` | тело запечатано не этой идентичностью не для ровно этой строки: вердикт о строке, она завершается как `undeliverable(pending_open_failed)` |
| `identity.ErrPendingContextInvalid` | контекст не называет строку (нет получателя, заметка себе, нет id, нет времени, нет решения); открытие сообщает её вместе с `ErrPendingOpenFailed` |
| `identity.ErrPendingSigningKeyMissing` | у идентичности нет полного ключа Ed25519: вина этого узла, о строке ничего не говорит |
| `domain.ErrInvalidPendingDMDecision` | снимок решения — не решение: нет политики или вид, не публикующий ключ |

**Дверь замены.** Когда ключ известен, запечатанный конверт встаёт на место ожидающей строки: тот же
rowid, то же место в переписке, время составления не меняется, сколько бы сообщение ни ждало. Узел
делает это через `Service.SubmitOwnReplacement(ctx, frame)` — метод внутри процесса без
RPC-команды: он принимает только кадр `send_message` темы `dm`, который эта идентичность написала
контакту, не конверт `dm-v2`, и отвечает как `send_message`. Какую запись делать, хранилищу говорит
тип `node.StoreMode`: `Incoming`, `OwnOutgoing` или `OwnReplacement`. `OwnReplacement` требует и
происхождения «замена», которое ставит только эта дверь, и локальной передачи (без входящего пира):
тот же конверт, вернувшийся из сети эхом, — обычное своё сообщение. Сторона хранилища
(`service.MessageStoreAdapter` поверх `chatlog.ReplaceAwaitingKey`) никогда не вставляет, поэтому
сообщение, удалённое, пока ждало, не может вернуться новой строкой и всё-таки уйти; конверт, который
не является личным сообщением этой идентичности контакту, она откладывает.

| Ответ хранилища | Что делает узел |
| --- | --- |
| строка заменена | как с любым своим сообщением: помечает виденным, держит в backlog, отправляет, объявляет; событие queued от замены обновляет существующий пузырь и никогда не добавляет второй |
| `StoreDiscarded` — строки нет (удалена, переписка стёрта, уже заменена) | освобождает приём и возвращает `store-discarded` (`protocol.ErrStoreDiscarded`): ни пометки виденным, ни backlog, ни отправки, ни события. Окончательно, в отличие от `store-deferred` |
| `StoreDeferred` / `StoreFailed` | как при обычной отправке |

**Очередь.** Очередь получателя — его ожидающие строки по `created_at` — времени, когда каждая
встала в очередь, UTC с точностью до секунды, — а в пределах одной секунды по rowid
(`chatlog.Store.AwaitingKeyOutgoingTo`); хранится она только в хранилище.

- **Удержание.** Путь отправки сначала фиксирует ID и время составления сообщения. Если шлюз
  отвечает `ErrLayerKeyPending` на текстовое сообщение, анонс файла или переотправку восстановления
  (прочие команды не удерживаются никогда), сообщение проверяется по самому строгому профилю — 17 137 байт внутреннего JSON
  (`directmsg.CheckLayeredInnerSize`), ведь профиль ещё не известен, — запечатывается `SealPending`
  и пишется `chatlog.AppendAwaitingKey` под арендой записи переписки, со снимком решения в
  `metadata.pending_decision`. Запечатанное тело хранит то, что нужно сообщению, чтобы уйти так, как
  его отправили: текст, цитату, команду и её данные, `retry_of` и то, требует ли сообщение слоя само,
  — тогда снимок включает вид слоя, и разбор никогда не запечатывает его классикой. Эхо несёт
  `awaiting_key`, а удержание будит очередь получателя.
- **Порядок.** Любая отправка получателю, у которого есть ожидающие строки, удерживается ещё до
  шлюза, так что сообщение, составленное позже, никогда не обгоняет составленное раньше. Сообщение
  композера несёт момент, когда автор его отправил, прочитанный до ожидания более раннего сообщения или
  контакта. Его время в очереди не меньше времени последней строки очереди, поэтому часы, ушедшие назад, не ставят его
  вперёд. Переотправка восстановления несёт вместо этого время своего оригинала и встаёт на его
  место: впереди сообщений, составленных после оригинала. Чтение очереди, фиксация времени в
  очереди и запись строки (или передача сообщения узлу) — один шаг на получателя: точка отправки
  выполняет по одной отправке получателю за раз (`DMCrypto.sendTurns`), поэтому порядок очереди
  (`created_at`, затем rowid) и порядок переписки (rowid) совпадают, и ни одна отправка не
  вклинивается между чтением и записью другой. Отправки композера — текст и анонс файла, которые
  возвращаются раньше, чем что-либо запечатано, и могут ждать разрешения контакта, — берут свой ход
  в момент вызова (`DMRouter.composerTurns`): сообщение, отправленное позже, даже не нуждающееся в
  ключе, ждёт более ранних сообщений тому же получателю, вне барьера стирания переписки
  (`docs/dm_router.md`, «Порядок сообщений одному получателю»).
- **Разбор** (`service/dm_router_outbox.go`). Один разбор на получателя одновременно, не больше
  четырёх получателей сразу. Разбор держит слот отправки переписки, как отправка, ждёт разрешения
  контакта вне его (§19), читает очередь и перед каждой строкой сверяет штамп переписки: очистка
  переписки заканчивает разбор. Каждая голова открывается, запечатывается так, как хранимое
  состояние позволяет сейчас, — никогда классикой, если снимок требовал вид или политика была
  `require_layered`, — под своими ID и временем составления и передаётся в `SubmitOwnReplacement`.
  Если цитируемое сообщение удалили, пока голова ждала, цитата снимается. Ушедший анонс файла
  активирует свой удержанный маппинг отправителя (`awaiting_send` → `announced`). Разбор
  останавливается на первой голове, которая всё ещё ждёт.
- **Конечные исходы головы.** Тело, которое не открывается, даёт
  `undeliverable(pending_open_failed)`; если авторитетная запись получателя говорит
  `dm_available: false`, каждое ждущее сообщение получает `undeliverable(recipient_refused_dm)`;
  анонс файла, чей удержанный маппинг пропал или чьего blob уже нет на диске, получает
  `undeliverable(file_missing)` до какой-либо печати, а его маппинг удаляется; голова, удалённая
  пользователем, исчезает (`StoreDiscarded`, если она пропала между чтением и записью), и головой
  становится следующее сообщение. Каждый исход публикуется как `message.undeliverable`, а анонс
  файла, получивший исход или удалённый, уносит свой маппинг.
- **Когда.** При старте и раз в 11 минут хранилище читается в поисках очередей — а прежде удержанные
  анонсы файлов, прочитанные с диска, сводятся со своими сообщениями: активируются, если сообщение
  ушло, остаются, пока оно ждёт, и удаляются, если его нет или оно получило исход; маршрут к получателю
  (`route.table.changed`: добавлен прямой пир, анонс, свежий снимок) и признак того, что он был в
  сети (`identity.presence.observed`), будят его очередь сразу. Голова, которая продолжает ждать,
  пробуется снова через 30 с, с удвоением до 11 мин по часам роутера; отказ узла «занят» паузу не
  удлиняет.
- **Удаление** ожидающего сообщения локальное: у строки есть `never_emitted`, поэтому собеседника
  ни о чём не спрашивают.

Команды RPC `sendMessage` и `importMessage` убирают пробелы по краям полей ссылки и тела
по тем же правилам, что и узел, до проверки требования контакта. Для повтора с защищённым
`RequireLayer` нельзя выбрать отправку без слоя или снять требование при обработке очереди.
Отдельная разрешённая отправка без слоя создаёт сообщение с новым ID.

**Предел неподписанных квитанций (`no_signed_receipt`).** Одного истечения времени недостаточно.
Только подходящие неподписанные ответы увеличивают счётчик в строке
(`unsigned_delivered_count`, `unsigned_delivered_first_at`,
`unsigned_delivered_last_at`), и на пределе сообщение завершается
(`internal/core/node/unsigned_receipt_limit.go`).

- **Что засчитывается.** Неподписанная `delivered` для сообщения `layered_strict`, дошедшая до
  проверки политики по собственной доказанной сессии получателя. Не засчитываются: `seen`;
  квитанция, пришедшая через ретранслятор или без этой сессии, — чьё угодно слово, которое
  позволило бы постороннему завершить сообщение; сообщение любой другой политики; подписанная
  квитанция, даже если проверка подписи не прошла или подпись охватывает только ссылку (§9).
- **Счёт.** Квитанция в пределах 10 минут от предыдущей засчитанной не засчитывается; предел — три
  засчитанные квитанции И 24 часа от первой (`domain.UnsignedDeliveredTally`). Время — часы
  доставки узла, передаваемые хранилищу, поэтому тест ими управляет; счёт живёт в строке и
  переживает рестарт.
- **На пределе.** Хранилище переводит строку `sent → undeliverable(no_signed_receipt)` и один раз
  отвечает «завершено». Затем узел останавливает доставку (`StopOutgoingDelivery`, §18) и только
  после этого публикует `message.undeliverable` (`ebus.MessageUndeliverable{Ref, Reason}`), не держа
  ни одного доменного мьютекса, — подписчик никогда не видит завершённое сообщение, которое ещё
  отправляется.
- **Частичные отказы.** Подсчёт не удался: ничего не меняется, следующая квитанция засчитывается.
  Подсчёт записан, но завершение не удалось: ошибка возвращается, и следующая квитанция снова
  находит предел достигнутым и завершает. Строка завершена, но остановка не удалась: отказ
  логируется, а событие всё равно публикуется — истина в строке; остановка выполняется в отрыве от
  отмены квитанции, потому что «завершено» отвечается только один раз.
- **Поздняя подписанная квитанция.** Вердикт локальный, а не слово получателя: подписанная
  квитанция, пришедшая позже, переводит строку `undeliverable(no_signed_receipt) → delivered` (и
  дальше в `seen` для подписанной seen). Остановка оставляет на месте запись узла об отправленном id,
  а хранилище после рестарта держит такие строки среди отправленных, поэтому поздняя квитанция не
  отвергается как непрошеная.

Роутер подписан на `message.undeliverable` и показывает пузырь как «не доставлено» или «не
отправлено» (§21). Квитанция сама
по себе никогда не выводит пузырь из `undeliverable`, поэтому подтверждающая квитанция о
сообщении, которое пузырь показывает завершённым, перечитывает беседу из хранилища: только оно
знает, вернула ли его поздняя квитанция.

**Конечный статус на стороне автора.** Три аутентифицированных сигнала получателя завершают
собственные сообщения автора (`dm_router_terminal_status.go`, `dm_router_downgrade.go`):

- **`layer_rejected`** (§16), принятое: названное сообщение переходит `sent →
  undeliverable(layer_rejected)`. Уже завершённое или всё-таки подтверждённое сообщение остаётся
  как есть; уведомление повторяется на каждую попытку, которую видел получатель, и повтор больше
  ничего не меняет.
- **`decrypt_failed` без исхода** о многослойном сообщении: сборка получателя не читает слой —
  контакт понизил версию. По порядку: контакт отмечается понизившим версию на лучшем известном seq
  (`MarkDowngradedByUnreadableNotice`; снимает отметку только запись с этим видом и бо́льшим seq),
  поэтому сообщение, запечатываемое с этого момента, удерживается (`contact_downgraded`, §19); все
  сообщения `layered_strict` этому контакту, ещё находящиеся в `sent`, одной записью переходят в
  `undeliverable(unreadable_by_recipient)`; названное сообщение, если получатель его уже подтвердил
  (`delivered`/`seen`), сохраняет статус и получает `unreadable_reported` в metadata. `not_layered`
  и `outer_opened` сообщает только сборка со слоем, и они ничего не завершают.
- **Живой ответ без слоя** с seq выше seq требования (§18): ответ на поиск шлюза или push контакта
  по собственной сессии, прочитанный перед отправкой. Регистратор сохраняет понижение и только
  потом звонит в звонок шлюза; объявление узла о push (`identity.record.pushed`) тоже звонит в него,
  поэтому push завершает сообщения, не дожидаясь, пока автор напишет снова. Цикл роутера спрашивает
  шлюз, стоит ли контакт понизившим версию — сохранённое состояние после слияния записи узла, как
  перед отправкой, — и завершает так же, как по уведомлению: все сообщения `layered_strict` этому
  контакту, ещё находящиеся в `sent`, переходят в `undeliverable(unreadable_by_recipient)`,
  подтверждённое сохраняет статус. Старая копия записи с kind понижение не снимает, и сутки без
  ответа тоже.
- **Одно завершение.** Оба пути понижения идут через `settleLayeredSentToDowngraded`: одна запись в
  хранилище, затем остановка и объявление каждого; повтор больше ничего не завершает.
- **Порядок.** Сначала сохраняется статус; затем для каждого завершённого сообщения
  останавливается доставка узла (`StopOutgoingDelivery`, §18), и только после этого публикуется
  `message.undeliverable` и обновляется пузырь. Роутер не держит ни одного доменного мьютекса узла;
  остановка берёт собственные мьютексы узла. Остановка не ограничена завершением работы роутера:
  статус уже сохранён.
- **Частичные отказы.** Отметка понижения не удалась: в лог, а сообщения всё равно завершаются —
  они нечитаемы, что бы ни было сохранено о контакте. Завершение не удалось: сообщения остаются в
  `sent`, и следующее уведомление получателя, которое приносит собственный повтор доставки автора,
  повторяет всё целиком. Остановка не удалась: в лог, а объявление всё равно уходит; сохранённая
  строка после рестарта уже не питает повторы узла.
- **Потерянное уведомление.** Пока уведомление не пришло, сообщение остаётся в `sent` и его доставка
  не остановлена, поэтому повторы автора продолжают доходить до получателя, который отвечает на
  каждый (§16, с ограничением частоты); первое дошедшее уведомление завершает его.
- **После конечного статуса** ничто больше не выводит сообщение в сеть: повтор узла остановлен
  завершением, очередь, которую узел засевает после рестарта, строку пропускает, а восстановление
  после неудачной расшифровки не допускает её переотправку и снимает уже поставленную.
- **Чужое уведомление** — от узла, который не получатель сообщения, или о другом конверте под этим
  ID — отвергается (§16) и ничего не меняет.
- **Известная гонка.** Сообщение, которое очередь ожидающих запечатывает под слоем ровно в момент
  отметки понижения, может остаться в `sent`; его завершает следующее уведомление или push
  получателя.

**Исполнимые проверки.** `internal/core/identity/pending_test.go` (круг туда-обратно, строка,
записанная без идентичности, тело из другой строки, контексты, не называющие строку, голый импорт
Ed25519, золотой вектор `TestPendingGoldenVector`, тест утечки во всех кодировках),
`internal/core/domain/pending_dm_test.go` (каноничное решение),
`internal/core/node/own_dm_replacement_test.go` (отброшенная замена не оставляет следов, замена
доставляется как отправка, обычная отправка никогда не замена, режиму нужно локальное
происхождение, дверь отвергает то, что не своё ожидающее сообщение),
`internal/core/node/unsigned_receipt_limit_test.go` (предел на поддельных часах останавливает и
потом объявляет, только многослойные сообщения, `seen` не засчитывается, недоказанная квитанция не
засчитывается, поздняя подписанная квитанция доходит до хранилища),
`internal/core/service/message_store_layered_delivery_test.go` (замена на месте, удалённая
ожидающая строка отбрасывается, режим принадлежит только автору, счёт через рестарт, классические
строки не тронуты, поздняя подписанная квитанция, один пузырь для события queued от замены),
`internal/core/service/dm_outbox_file_recovery_test.go` (удержанный анонс файла ждёт за очередью и
раздаётся только после ухода, пропавший blob даёт `file_missing`, переотправка восстановления встаёт
на место оригинала, на `outer_opened` отвечают под двумя слоями и никогда классикой, импорт голого
Ed25519 открывает внешний слой и ожидающие строки),
`internal/core/service/filetransfer/awaiting_send_test.go` (удержанный маппинг не раздаётся,
переживает перезапуск и ограничен), `internal/core/service/dm_send_order_test.go` (более позднее
сообщение композера — текст или идущее за анонсом файла — ждёт более раннего вне барьера стирания и
сохраняется после него; отправка с любого входа ждёт хода более ранней; параллельные удержания
встают в очередь в порядке записи; стирание или остановка роутера во время ожидания; вызывающий,
переставший ждать, ничего не сохраняет), `TestQueueUnderLoad` (шестьдесят сообщений композера
встают в очередь, сохраняются и уходят в порядке отправки),
`TestAwaitingKeyOutgoingToOrdersByTheTimeEachJoined` в `internal/core/chatlog` и под тегом `interop` — `TestLayeredDMToReleasedRecipientSettlesNoSignedReceipt` в
`internal/core/node/layered_dm_interop_test.go`: неподписанные квитанции релиза, засчитанные на
протяжении суток по часам автора, завершают сообщение в chatlog автора, останавливают его доставку и
объявляют об этом. Разбор автором уведомлений получателя:
`internal/core/service/dm_router_terminal_status_test.go` (принятое `layer_rejected` завершает,
останавливает, потом объявляет, а его повтор больше ничего не делает; чужое уведомление ничего не
меняет; при потерянном уведомлении сообщение повторяется до следующего; после конечного статуса его
не отправляют ни засев после рестарта, ни восстановление; уведомление без исхода завершает все
многослойные сообщения в `sent`, отмечает понижение контакта, оставляет подтверждённое сообщение
подтверждённым с отметкой, а следующее сообщение удерживается при любой политике; то же по сети
между двумя запущенными узлами; поздняя подписанная квитанция доходит до пузыря),
`TestUnreadableNoticeDowngradesAtTheBestKnownSeq` и
`TestUnreadableNoticeDowngradeIsStoredAndLogged` (правило понижения и его запись),
`internal/core/service/dm_contact_downgrade_live_test.go` (протолкнутая запись контакта без слоя
удерживает следующее сообщение; запись держателя, push старше суток или ниже требования — нет;
живой ответ завершает все многослойные сообщения в `sent`, останавливает и объявляет каждое, не
трогает подтверждённое, классическое и сообщение другому контакту, не допускает переотправку,
переживает старую запись с kind и сутки; push контакта завершает без новой отправки),
`internal/core/node/layer_record_push_origin_test.go` (протолкнутая запись утверждается живой, пока
она сохранённая, и объявляется; запись держателя и устаревший push — нет),
`TestUnreadableNoticeAfterConfirmationOnlyMarks` в `internal/core/chatlog`.

### 21. Что показывает интерфейс

**Статус.** Реализовано и проверено в Desktop; экраны перечислены в [ui.md](../ui.md),
«Постквантовая защита». Этот раздел — контракт, по которому рисует окно.

**Что хранят собственные сообщения автора.** Рядом со статусом строка автора хранит в метаданных
([storage.md](../storage.md)) то, что знала только отправка: `classic_reason` — почему сообщение
ушло без слоя (`recipient_has_no_layer`: у контакта его нет, строка 4 из §18; `sent_by_user`: так
решил автор; `contact_marked_classic`: пометка «классика, пока нет ключей»), `layer_key_conflict` —
сообщение запечатано под пином контакта с конфликтом ключа, и причину конечного `undeliverable`
(§20). Они пишутся после отправки, никогда до неё; неудачная запись логируется и оставляет
сообщение как есть. Прочитанное обратно сообщение несёт их как `domain.OwnMessageNote`.

**Два конечных статуса на пузыре.** `undeliverable` показывается как «не доставлено», если
сообщение уходило в сеть (`layer_rejected`, `unreadable_by_recipient`, `no_signed_receipt` или
вердикт без сохранённой причины), и как «не отправлено», если оно не уходило
(`pending_open_failed`, `recipient_refused_dm`, `file_missing`) —
`domain.UndeliverableReason.ReachedNetwork`. Сама причина — в меню сообщения.

**Почему сообщение ждёт.** Для каждого сообщения, ждущего ключ контакта, автору говорится почему
(`domain.LayerWaitReason`) — по сохранённому требованию, сохранённому снимку решения сообщения и его
месту в очереди; причина не хранится, поэтому говорит, что держит сообщение сейчас:
`contact_downgraded`, `awaiting_key`, `key_channel_unavailable` (последний поиск не удался, потому
что у узла нет плоскости датаграмм), `layer_unknown`, `policy_requires_layer` и
`behind_earlier_message` для сообщения, которое не голова очереди. У головы, которую очередь вот-вот
отправит, причины нет. Чтение ничего не меняет: поиск не начинается, пометка не снимается
(`DesktopClient.ContactProtection`).

**Отправка без слоя по выбору автора.** Только под `prefer_layered` и только для сообщений, чей
собственный снимок составлен под ней, автор может отправить ждущее сообщение без слоя: одну голову
или более позднее сообщение вместе со всеми, что перед ним, — очередь сохраняет порядок. Выбор
записывается в эти строки (`send_without_layer`, одно обновление, которое трогает только названные
строки `awaiting_key` этого контакта), а отправляет их штатная выгрузка очереди — это единственный
путь, который двигает ожидающую строку, поэтому гонки нет. Выгрузка запечатывает такую строку
классикой с `classic_reason = sent_by_user` и не ждёт для неё поиска. Больше ничего не меняется:
остальные сообщения ждут дальше, требование к контакту не трогается. Отказ
`domain.ErrSendWithoutLayerRefused` под `require_layered` или если хоть одно из выбранных сообщений
составлено под ней, и `domain.ErrHeldMessageNotFound`, если выбранное сообщение больше не ждёт.

**Повторная отправка без слоя.** Текстовое сообщение, завершённое `unreadable_by_recipient` или
`no_signed_receipt`, можно отправить снова без слоя: это НОВОЕ сообщение с новым id, чей `retry_of`
называет оригинал (§16), запечатанное классикой с `sent_by_user`. Оригинал сохраняет свой статус;
получатель может заменить свою нечитаемую копию по `retry_of`. Не предлагается для `layer_rejected`
(получатель прочитал конверт и отказал), для сообщений, которые не уходили, и для анонса файла;
отвергается под `require_layered` (`domain.ErrResendWithoutLayerNotOffered`,
`ErrSendWithoutLayerRefused`).

**Снятие требования с просмотром.** Снятие (§18) идёт в два шага. Просмотр показывает состояние
обязательного контакта — с какого seq слой обязателен, запинен ли ключ из проверенной записи, число
конфликтов — и называет его токеном: SHA-256 над доменной строкой `corsa/contact-layer-release/v1` и
ключом требования, обязательным seq, лучшим пином, числом конфликтов и понижением версии, каждое с
префиксом длины (`domain.LayerReleaseToken`, 64 строчных hex). Это дайджест публичного состояния, а
не секрет. Подтверждение возвращает токен, и снятие происходит, только если сохранённое состояние
всё ещё даёт его, — проверка и снятие в одной транзакции; иначе отказ
`domain.ErrLayerReleasePreviewStale`, а для контакта, который больше не обязателен, —
`domain.ErrContactLayerNotRequired`. Уже ждущие сообщения сохраняют снимок, под которым составлены.
По RPC пара — `previewContactLayerRelease` / `confirmContactLayerRelease`, `TransportLoopbackOnly` с
аутентификацией; окно вызывает те же обработчики как `…UI`, `TransportInProcessOnly`
([rpc/message.md](../rpc/message.md)).

**Пометка снимается сама.** Когда проверенная запись с ключом контакта снимает пометку «классика,
пока нет ключей» (§18), регистратор пишет в лог `layer_classic_until_keys_ended`, а после коммита
роутер публикует в шине событий `contact.classic_mark_ended`; окно говорит об этом в строке статуса
контакта.

**После миграции.** Первый запуск, который мигрировал существующую базу состояния через `0010`,
показывает разовое уведомление: прежние релизы больше не открывают файл, вернуться можно только из
копии, сделанной до обновления, а контакты увидят понижение версии. На свежей установке оно не
показывается.

**Исполнимые проверки.** `internal/core/domain/delivery_vocabulary_test.go` (кодеки обеих новых
причин), `undeliverable_reason_group_test.go`, `layer_release_test.go`;
`internal/core/chatlog/own_send_note_test.go`; в `internal/core/service`:
`dm_protection_send_note_test.go` (каждая отметка при запечатывании, выбор автора при каждой политике
и снимке, отметка после перезагрузки), `contact_protection_view_test.go`,
`dm_send_without_layer_test.go` (до выбранного сообщения, сообщение, которое больше не ждёт,
выбранная голова не ждёт поиска, повтор — новое сообщение со ссылкой на оригинал, предлагается
только для нечитаемого слоя, `require_layered` отвергает любой выбор),
`contact_layer_release_test.go`, `contact_classic_mark_end_test.go`,
`dm_router_classic_mark_end_test.go`; `internal/core/rpc/contact_layer_release_commands_test.go`
(транспортные политики, просмотр и подтверждение, только аутентифицированный loopback);
`internal/core/storage/migrations/layered_delivery_test.go` (`CrossedLayeredDelivery`); проверки
окна в `internal/app/desktop` (`pq_message_test.go`, `pq_state_test.go`,
`upgrade_notice_test.go`).
