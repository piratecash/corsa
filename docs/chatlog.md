# Chat Log Persistence

## English

### Current message identity

Migration 0009 changes local identity to `(topic, id, sender, recipient)`.
An ID alone is not a global message key. Exact APIs carry all four fields;
legacy ID-only operations refuse an ambiguous local selection. See
[the S6 local message identity repair](operations/s6-local-message-identity.md)
for journal binding, duplicate handling and upgrade/rollback boundaries.
The schema and `INSERT OR IGNORE` examples below describe earlier migrations;
the current migration catalog and the identity rules here take precedence.

### Overview

The `chatlog` package provides SQLite-backed storage for chat messages.
The desktop client does **not** keep all conversations in memory. Messages are
written to a SQLite database as they arrive and read back on demand when the
UI switches to a conversation. Only lightweight metadata (message headers and
previews) is kept in memory for the sidebar.

### Modular layered architecture

See [dm_router.md](dm_router.md) for the full three-layer architecture documentation
(Network → DMRouter → UI), concurrency protection, and public API reference.

### Architecture diagram

```mermaid
flowchart TB
    subgraph MEMORY["Memory (runtime)"]
        TOPICS["s.topics[dm]\n(in-memory buffer\nfor gossip/relay)"]
        SEEN["s.seen map\n(dedup IDs)"]
        HEADERS["DMHeaders\n(id, sender, recipient, ts)\nno body — lightweight"]
        PEERS["peers map\n(RouterPeerState per peer)\nPreview + Unread count"]
        CACHE["ConversationCache\n(active chat only)\ndecrypted on demand"]
    end

    subgraph SVC["Service Layer (DesktopClient)"]
        CHATLOG["chatlog.Store\n(implements node.MessageStore)"]
    end

    subgraph DISK["Disk (.corsa/)"]
        DB["chatlog-<identity_short>-<port>.db\n(SQLite, WAL mode)"]
    end

    TOPICS -->|"MessageStore.StoreMessage()\nonly if isLocalMessage()"| CHATLOG
    CHATLOG -->|"chatLog.Append()"| DB
    DB -->|"chatLog.Read()\n(on demand)"| CACHE
    DB -->|"ReadLastEntryPerPeer()\n(on startup)"| PEERS
    TOPICS -->|"fetch_dm_headers\n(every 5s, no body)"| HEADERS
```

*Diagram 1 — Chatlog architecture overview*

### What is stored where

```mermaid
flowchart LR
    subgraph MEM["In Memory"]
        direction TB
        M1["DMHeaders — lightweight\nid + sender + recipient + ts\nused for unread detection"]
        M2["peers map — RouterPeerState\nper peer: Preview + Unread\nused for sidebar"]
        M3["ConversationCache —\nfull decrypted messages\nonly for active peer"]
        M4["topics[dm] — encrypted\nenvelopes for gossip/relay\n(node layer)"]
    end

    subgraph DSK["On Disk"]
        direction TB
        D1["Chatlog (SQLite)\nsealed envelopes\nsingle DB per identity+port"]
        D2["Incoming DMs:\nstored as-is"]
        D3["Outgoing DMs:\nsealed envelope with\nsender-readable part"]
    end

    MEM -->|"MessageStore.StoreMessage()\nlocal messages only"| D1
    D1 -->|"read on demand\n(DesktopClient reads directly)"| MEM
```

*Diagram 2 — In-memory vs on-disk message storage*

### Message arrival flow

```mermaid
sequenceDiagram
    participant NET as Network peer
    participant NODE as Local node
    participant SVC as DesktopClient<br/>(MessageStore)
    participant LOG as Chatlog (SQLite)
    participant UI as Desktop UI

    NET->>NODE: relay DM (encrypted envelope)
    NODE->>NODE: validate timestamp
    NODE->>NODE: verify ed25519 signature
    NODE->>NODE: check dedup (s.seen)
    NODE->>NODE: store in s.topics[dm]
    alt local message (sender or recipient is this node)
        NODE->>SVC: MessageStore.StoreMessage(ctx, envelope, isOutgoing)
        SVC->>LOG: chatLog.AppendReportNew(entry)
        Note over LOG: INSERT OR IGNORE into messages table<br/>sealed envelope stored as-is<br/>no extra encryption
        alt genuinely new (RowsAffected > 0)
            SVC-->>NODE: true
            NODE-->>UI: LocalChangeEvent(new_message, ciphertext)
            NODE->>NODE: push to DM subscribers
            UI->>UI: if matches active conversation:
            UI->>UI:   DecryptIncomingMessage(event)
            Note over UI: trusted contacts first,<br/>then network contacts fallback
            UI->>UI:   cache.AppendMessage (instant)
            Note over UI: single message decrypted,<br/>NOT full conversation re-read
        else duplicate (already in chatlog)
            SVC-->>NODE: false
            Note over NODE: no LocalChangeEvent emitted<br/>no beep, no unread increment
        end
    else transit message (neither party is this node)
        Note over NODE: NOT written to chatlog<br/>(MessageStore not called)
        alt forward-once off (default)
            NODE->>NODE: append to s.topics + arm relayRetry (one commit)
        else CORSA_TRANSIT_FORWARD_ONCE
            Note over NODE: not stored, no relayRetry entry
        end
        NODE->>NODE: gossip to other peers
    end
```

*Diagram 3 — Message arrival and processing sequence*

### Sending a message

```mermaid
sequenceDiagram
    participant UI as Desktop UI
    participant SVC as DesktopClient<br/>(MessageStore)
    participant NODE as Local node
    participant LOG as Chatlog (SQLite)

    UI->>SVC: SendDirectMessage(peer, body, replyTo)
    SVC->>SVC: encrypt: EncryptForParticipants()
    Note over SVC: creates sealed envelope<br/>with recipient-part + sender-part<br/>both encrypted, ed25519 signed
    SVC->>NODE: send_message(dm, envelope)
    NODE->>NODE: validate + store in s.topics[dm]
    NODE->>SVC: MessageStore.StoreMessage(envelope, true)
    SVC->>LOG: chatLog.Append(entry)
    Note over LOG: body = base64(sealed envelope)<br/>sender can decrypt own msgs<br/>via sender-part
    SVC-->>UI: return *DirectMessage (plaintext)
    UI->>UI: cache.AppendMessage (instant UI update)
    NODE-->>UI: LocalChangeEvent (new_message)
    Note over UI: idempotent: already in cache
    NODE->>NODE: gossip to peers
```

*Diagram 4 — Outgoing message encryption and persistence flow*

### Loading a conversation (on demand)

```mermaid
sequenceDiagram
    participant UI as Desktop Window
    participant SVC as DesktopClient
    participant LOG as Chatlog (SQLite)

    UI->>UI: user clicks on peer in sidebar
    UI->>SVC: FetchConversation(peerAddress)
    SVC->>LOG: chatLog.Read("dm", peerAddress)
    Note over LOG: SELECT from messages table<br/>WHERE conversation matches peer<br/>ORDER BY rowid ASC<br/>(arrival order — see "Which row is LAST")
    LOG-->>SVC: []Entry
    SVC->>SVC: fetch trusted contacts
    SVC->>SVC: decryptDirectMessagesWithOpener()
    Note over SVC: decrypt each sealed envelope<br/>using local identity key
    SVC-->>UI: []DirectMessage (decrypted)
    UI->>UI: display conversation
    Note over UI: only THIS conversation<br/>is in memory, others are not
```

*Diagram 5 — Full conversation load on demand*

### Loading previews (on startup)

```mermaid
sequenceDiagram
    participant UI as Desktop Window
    participant SVC as DesktopClient
    participant LOG as Chatlog (SQLite)

    UI->>SVC: FetchConversationPreviews()
    SVC->>LOG: ReadLastEntryPerPeer()
    Note over LOG: ROW_NUMBER() window function<br/>per peer, ORDER BY rowid DESC<br/>(last row to ARRIVE, not largest stamp)
    LOG-->>SVC: map[peer]→Entry
    SVC->>LOG: ListConversations()
    LOG-->>SVC: []ConversationSummary (with UnreadCount)
    SVC->>SVC: decrypt each preview + merge UnreadCount
    Note over SVC: only 1 message per peer<br/>= minimal decryption work
    SVC-->>UI: []ConversationPreview (with UnreadCount)
    alt success
        UI->>UI: seedPreviews(): populate peers map (RouterPeerState per peer)
        UI->>UI: set Preview + Unread in RouterPeerState
        UI->>UI: promote unread peers in peerOrder
        UI->>UI: auto-select first peer, loadConversation()
    else error or empty (node still starting)
        UI->>UI: return (ticker repair will catch up later)
    end
```

*Diagram 6 — Conversation preview loading at startup*

### Database naming

Chatlog does not own a database file of its own. It is one repository inside
the node's shared state database, which `internal/core/storage` opens once at
the composition root — see [storage.md](storage.md).

By default that database is still the historical chatlog file in the data
directory (the platform directory listed in
[privacy.md](privacy.md#where-corsa-keeps-its-data), configurable via
`CORSA_CHATLOG_DIR`; under `go test` it is `.corsa` in the package's working
directory, so every test that runs a node gives it its own `t.TempDir()`):

```
chatlog-<identity_short>-<port>.db
```

- `identity_short` — first 8 characters of the node's identity address (40-char hex SHA256 fingerprint)
- `port` — TCP listen port (same suffix used for identity, trust, queue, and peers files)

This naming scheme ensures:
- Multiple identities on the same machine don't collide
- Multiple node instances on different ports don't collide

The file name no longer decides which tables the file may hold, and
`CORSA_STATE_DB_PATH` overrides the location outright. The owner identity
recorded inside the database — the full address, not the eight-character
prefix — is what actually guards against opening somebody else's file.

### Database schema

The chatlog tables are created by the shared migration catalog
(`internal/core/storage/migrations`), not by this package: chatlog contains no
DDL at all. The statements below are reproduced from migrations `0002`–`0006`
for reference — the catalog is the source of truth, and a schema change is a
new migration there.

The main table is `messages`, with CHECK constraints for enum fields:

```sql
CREATE TABLE IF NOT EXISTS messages (
    id              TEXT PRIMARY KEY,
    topic           TEXT NOT NULL DEFAULT 'dm' CHECK(topic IN ('dm','global')),
    sender          TEXT NOT NULL,
    recipient       TEXT NOT NULL,
    body            TEXT NOT NULL,
    flag            TEXT NOT NULL DEFAULT '' CHECK(flag IN ('','immutable','sender-delete','any-delete','auto-delete-ttl')),
    delivery_status TEXT NOT NULL DEFAULT 'sent' CHECK(delivery_status IN ('sent','delivered','seen','awaiting_key','undeliverable')),
    ttl_seconds     INTEGER NOT NULL DEFAULT 0,
    metadata        TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL DEFAULT ''
);
```

Indexes:
- `idx_messages_peer` — `(topic, sender, recipient, created_at)` for conversation queries
- `idx_messages_status` — `(recipient, delivery_status)` for unread counts
- `idx_messages_created` — `(created_at DESC)` for recent message queries
- `idx_messages_ttl` — partial index on `(flag, created_at) WHERE flag = 'auto-delete-ttl'` for TTL expiration queries

Alongside `messages` the same catalog creates the delivery journals
(`seen_ack`, `delivery_failed`), the decrypt-recovery tables
(`decrypt_recovery_jobs`, `peer_established`, `decrypt_recovery_cycles`,
`decrypt_resend_intents`), the delete-intent table (`message_delete_intents`,
migration `0005`) and the reaction table (`message_reactions`, migration
`0006`, described below):

```sql
CREATE TABLE IF NOT EXISTS message_delete_intents (
    message_id      TEXT PRIMARY KEY,
    peer            TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    next_attempt_at TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    held            INTEGER NOT NULL DEFAULT 0,
    owed            INTEGER NOT NULL DEFAULT 1,
    refuse_until    TEXT NOT NULL DEFAULT ''
);
```

One row is one TASK: this peer still has to be asked to delete this
message.

- **`owed`** — the peer still has to be asked. Always 1 on a row written
  by this build; the column and the filters that read it are kept because
  a rollback to an older binary can still write `owed = 0` rows, and those
  must not be mistaken for work.
- **`refuse_until`** — vestigial, always empty. It used to hold "ignore a
  re-delivery of this id until then", which made the row outlive the
  request and turned it into a durable record that a message had been
  deleted here. Migration `0007_conversation_delete` cleared it; what refuses a replay now is in
  §"Replay after a deletion" of `docs/dm-commands.md`.

The row is removed the moment the peer answers. Nothing takes its place —
that is the contract: a deletion leaves no note of itself, so the only
thing that can name a deleted id is a job that has not finished yet.

`held` says why a row is not due, when it is not. There is exactly one
reason: `HoldPeerAbsent` — the peer could not be asked at all, so a
reconnect pulls the row forward. Zero is not a park: the row is due, or
waiting out the backoff of an attempt that did go out, and resetting a
backoff would ask a peer whose transport reconnects every few seconds
once per handshake.

There is deliberately no park for "not classified yet". A wipe reads
`never_emitted` from the row it is deleting, inside the same transaction,
so a request for a message the peer cannot have is never written at all.
A parked one would have been a privacy rule with a timeout attached: any
stall past the timeout sends it.

A whole-conversation wipe writes ONE row of a different KIND. It names no
message — `message_id` is NULL and `kind` is `conversation` — because the
ids of a thread are the one thing such a request must not carry: some of
them may never have reached the peer, and the request has to outlive the
rows it came from. It shares this table, the scheduler, the pacing, the
parking and the give-up budget with per-message requests; what differs is
the command it dispatches and that the receiver applies it without
consulting authorship. See [dm-commands.md](dm-commands.md) §"Clearing a
chat".

### Entry fields

The `messages` table has columns that map to `chatlog.Entry` fields, plus two
internal-only columns (`topic`, `updated_at`) that are not exposed through the
`Entry` struct or protocol frames.

| Column            | Type   | In `Entry`? | Description                                          |
|-------------------|--------|:-----------:|------------------------------------------------------|
| `id`              | string | yes         | Message UUID (primary key, dedup via INSERT OR IGNORE) |
| `topic`           | string | **no**      | `dm` or `global` (CHECK constraint). Query parameter — callers always pass it explicitly to `Read()`, `Append()`, etc. |
| `sender`          | string | yes         | Sender's identity address (40-char hex)              |
| `recipient`       | string | yes         | Recipient's identity address or `*` for broadcast    |
| `body`            | string | yes         | Raw message body (sealed envelope for DMs, plaintext for global) |
| `flag`            | string | yes         | Message flag (CHECK constraint, see below)            |
| `delivery_status` | `domain.DeliveryStatus` | yes | `sent`, `delivered`, `seen`, `awaiting_key` or `undeliverable` (CHECK constraint, widened by migration `0010`) |
| `ttl_seconds`     | int    | yes         | Auto-delete lifetime in seconds (0 = no TTL)         |
| `metadata`        | string | yes         | Arbitrary JSON for future extensibility (empty string = none) |
| `created_at`      | string | yes         | RFC3339Nano timestamp                                |
| `updated_at`      | string | **no**      | RFC3339Nano timestamp set by `UpdateStatus()`. Internal bookkeeping — not read back through `Entry` or protocol frames. |

#### Domain types in Store API

All exported `chatlog.Store` methods use typed parameters from `domain` package
instead of raw strings. This enforces compile-time distinction between
peer identities, message IDs, and other string-shaped values:

- **`domain.PeerIdentity`** — used for `selfAddress`, `peerAddress`, `identity` parameters (40-char Ed25519 hex fingerprint).
- **`domain.MessageID`** — used for `messageID`, `id` parameters (UUID v4 string).
- **`domain.PeerIdentity`** is also the constructor's own parameter: `NewStore(db storage.Executor, identity domain.PeerIdentity)` takes the owning identity and the shared state database — there is no `listenAddress` parameter, and the store no longer opens a file of its own.

Every method takes `context.Context` first: they reach SQLite through the
shared state database, and cancellation has to travel with the call. Method
signatures:

- `Append(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) error`
- `AppendReportNew(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) (bool, error)`
- `Read(ctx context.Context, topic string, peerAddress domain.PeerIdentity) ([]Entry, error)` — the whole thread in ARRIVAL order, each entry carrying its sequence in `Entry.RowID`
- `ReadLast(ctx context.Context, topic string, peerAddress domain.PeerIdentity, n int) ([]Entry, error)` — the n newest by arrival, oldest first, sequences included
- `ReadLastEntry(ctx context.Context, topic string, peerAddress domain.PeerIdentity) (*Entry, error)` — the LAST ARRIVED row, with its arrival sequence in `Entry.RowID`
- `MessageSeq(ctx context.Context, messageID domain.MessageID) (int64, bool, error)` — where a message landed in the local arrival order, and whether the store holds it at all; the sidebar asks it about a message it learned of from the live event stream, which carries no such number
- `UpdateStatus(ctx context.Context, topic string, peerAddress domain.PeerIdentity, messageID domain.MessageID, status domain.DeliveryStatus) (bool, error)`
- `HasEntryID(ctx context.Context, topic string, peerAddress domain.PeerIdentity, id domain.MessageID) bool`
- `HasEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) bool`
- `LookupEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) (bool, error)`
- `DeleteByID(ctx context.Context, messageID domain.MessageID) (bool, error)`
- `DeleteByPeer(ctx context.Context, identity domain.PeerIdentity) (int64, error)`

#### Message status lifecycle

```
Outgoing DM:  sent → delivered → seen
Incoming DM:       delivered → seen   (starts at delivered, skips sent)
```

- **sent** — outgoing message created by this node (set on `chatLog.Append` when sender = self). Incoming messages **never** have this status because they are already delivered by the time we store them.
- **delivered** — message has reached its destination.
  - *Outgoing:* a delivery receipt was received from the recipient node (transition from `sent`).
  - *Incoming:* set immediately on `chatLog.Append` — if the local node is storing the message, it has already been delivered to us. This is the **initial** status for all incoming DMs.
- **seen** — recipient opened the conversation containing this message
- **awaiting_key** — an outgoing layered message held, sealed locally, until
  the recipient's layer key is known. It is born never emitted and not on the
  wire, never reaches the node, and is excluded from the delivery retry and
  from the solicited-receipt seed.
- **undeliverable** — the terminal status of an outgoing message. Its reason
  (`domain.UndeliverableReason`) is stored in metadata as
  `undeliverable_reason`: `layer_rejected`, `unreadable_by_recipient`,
  `pending_open_failed`, `no_signed_receipt`, `recipient_refused_dm` or
  `file_missing` (a held file announce whose file was gone when its key
  arrived). A `delivered` or `seen` outgoing row its recipient later reported
  unreadable keeps its status and gets `unreadable_reported: true` in metadata
  (`NoteUnreadableAfterConfirmation`): a terminal status is never set over a
  confirmation.

How a status may change is one table, `domain.DeliveryTransitionAllowed`
(`internal/core/domain/delivery_transition.go`), not a rank. Each row names
the operation allowed to take it:

| From | To | Operation | Chatlog method |
|---|---|---|---|
| `awaiting_key` | `sent` | replace the pending row | `ReplaceAwaitingKey` |
| `awaiting_key` | `undeliverable(pending_open_failed \| recipient_refused_dm \| file_missing)` | settle | `MarkUndeliverable` |
| `sent` | `delivered`, `seen` | receipt | `UpdateStatusRef` |
| `delivered` | `seen` | receipt | `UpdateStatusRef` |
| `sent` | `undeliverable(layer_rejected \| unreadable_by_recipient \| no_signed_receipt)` | settle | `MarkUndeliverable`, `MarkLayeredSentUndeliverable` |
| `undeliverable(no_signed_receipt)` | `delivered` | late signed receipt | `RestoreDeliveredFromNoSignedReceipt` |

Nothing else moves. A receipt never touches a pending or terminal row, and
never sets either status; a confirmed message never becomes undeliverable.
Every write is one conditional `UPDATE` whose `WHERE` clause is the table's
source states, so two writers racing on a row cannot both succeed.

```mermaid
stateDiagram-v2
    [*] --> awaiting_key : AppendAwaitingKey
    [*] --> sent : Append (outgoing)
    [*] --> delivered : Append (incoming)
    awaiting_key --> sent : ReplaceAwaitingKey
    awaiting_key --> undeliverable : pending_open_failed / recipient_refused_dm / file_missing
    sent --> delivered : receipt
    sent --> seen : receipt
    delivered --> seen : receipt
    sent --> undeliverable : layer_rejected / unreadable_by_recipient / no_signed_receipt
    undeliverable --> delivered : late signed receipt (no_signed_receipt only)
```

*Diagram 7a — Delivery status transitions with layered delivery (migration 0010)*

The layered methods of `chatlog.Store` (`internal/core/chatlog/layered_delivery.go`):

- `AppendAwaitingKey(ctx, entry) (bool, error)` — inserts the pending row with
  `never_emitted` and `on_wire:false` in the same write, keeping the caller's
  metadata (the decision snapshot, `pending_decision`). The ordinary `Append`/`AppendReportNew`
  refuse both new statuses: the legacy `Append` drops such an entry silently,
  as its `OR IGNORE` used to under the old CHECK; `AppendReportNew` returns
  `ErrInvalidEntry`.
- `ReplaceAwaitingKey(ctx, ref, body, policy) (AwaitingKeyReplacement, error)`
  — puts the sealed envelope into the pending row in place (same rowid, same
  place in the thread; `never_emitted` and the snapshot stay) and moves it to
  `sent`. It never inserts: a deleted or already replaced row is
  `AwaitingKeyRowGone`, and nothing may be sent for it.
- `AwaitingKeyOutgoing(ctx) ([]Entry, error)` — this identity's pending rows in
  rowid order, for the startup wake-up.
- `AwaitingKeyOutgoingTo(ctx, recipient) ([]Entry, error)` — one recipient's
  queue, drained head first: its pending rows ordered by `created_at` (the
  time each joined the queue, UTC whole seconds) and, within one second, by
  rowid. The send path never lets an ordinary message's time go below the
  queue's last one, and gives a recovery re-send its original's time, so a
  re-send takes its original's place ahead of messages composed later.
- `MarkUndeliverable(ctx, ref, from, reason) (bool, error)` — one message;
  a transition the table refuses returns `domain.ErrDeliveryTransitionRefused`
  before anything is written.
- `MarkLayeredSentUndeliverable(ctx, recipient, reason) ([]domain.MessageRef, error)`
  — every `sent` row of a layer profile (`receipt_signature_policy =
  layered_strict`) to one recipient, in one `UPDATE … RETURNING`; classic rows
  and confirmed rows are left alone.
- `RestoreDeliveredFromNoSignedReceipt(ctx, ref) (bool, error)` — the only way
  out of a terminal status; the reason leaves the metadata with the status.
- `NoteUnreadableAfterConfirmation(ctx, ref) (bool, error)` — marks a
  `delivered`/`seen` row `unreadable_reported`; the status does not change, and
  true is returned only by the call that wrote the mark
  (`UnreadableReportedFromMetadata` reads it).
- `RecordUnsignedDelivered(ctx, ref, at) (UnsignedDeliveredOutcome, error)` —
  counts an unsigned delivered receipt for a `sent` layered row in metadata
  (`unsigned_delivered_count`, `unsigned_delivered_first_at`,
  `unsigned_delivered_last_at`). A receipt within ten minutes of the previous
  counted one does not count; the limit is reached at three counted receipts
  AND 24 hours since the first (`domain.UnsignedDeliveredTally`). The moment is
  a parameter, so the store reads no clock for the decision.

`UndeliveredOutgoing` reads only `sent` rows, so neither new status is retried.
`SentMessageRefs` excludes `awaiting_key` and `undeliverable`, except
`undeliverable(no_signed_receipt)`: a late signed receipt must still be
accepted for it after a restart.

How the node's store (`service.MessageStoreAdapter`) uses them:

- `StoreMessage` with `node.StoreModeOwnReplacement` calls `ReplaceAwaitingKey`
  and nothing else: `AwaitingKeyRowGone` is answered `node.StoreDiscarded`, and
  the node then marks, keeps, sends and announces nothing. The other two modes
  append as before.
- `RecordUnsignedDelivered` (node.MessageStore) counts through the method of the
  same name; at `UnsignedDeliveredLimitReached` it calls
  `MarkUndeliverable(ref, sent, no_signed_receipt)` and answers "settled" only if
  that write moved the row. The two writes are not one transaction: a count
  whose settlement failed stands, and the next receipt settles it.
- `UpdateDeliveryStatus` tries the ordinary `UpdateStatusRef` first; when it
  changed nothing and the receipt is signed and confirms this identity's
  message, it calls `RestoreDeliveredFromNoSignedReceipt`, then moves a signed
  `seen` on to `seen`.

See [protocol/layered-encryption.md](protocol/layered-encryption.md) §20.

The desktop view applies the same table (`receiptViewStep`,
`internal/core/service/delivery_view_status.go`): a status it does not know is
not the bottom of a ladder — a receipt neither replaces it nor is replaced by
it — and a reload never lets a stale or unknown live status overwrite a pending
or terminal one.

#### Status lifecycle: detailed flow with SQL operations

```mermaid
stateDiagram-v2
    [*] --> sent : Outgoing DM\nMessageStore.StoreMessage()\n⤷ chatLog.Append()\n⤷ INSERT OR IGNORE … delivery_status='sent'
    [*] --> delivered : Incoming DM\nMessageStore.StoreMessage()\n⤷ chatLog.Append()\n⤷ INSERT OR IGNORE … delivery_status='delivered'

    sent --> delivered : delivery receipt received\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='delivered'\n  WHERE delivery_status IN ('sent')
    delivered --> seen : seen receipt / conversation opened\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='seen'\n  WHERE delivery_status IN ('sent','delivered')
    sent --> seen : seen receipt (skips delivered)\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='seen'\n  WHERE delivery_status IN ('sent','delivered')
```

*Diagram 7 — Message delivery status state machine*

| Transition | Trigger | Code path | SQL |
|---|---|---|---|
| `[new]` → `sent` | User sends DM | `DesktopClient.SendDirectMessage()` → `storeIncomingMessage()` → `MessageStore.StoreMessage()` → `chatLog.Append()` | `INSERT OR IGNORE INTO messages (..., delivery_status) VALUES (..., 'sent')` |
| `[new]` → `delivered` | Incoming DM arrives | `storeIncomingMessage()` → `MessageStore.StoreMessage()` → `chatLog.Append()` | `INSERT OR IGNORE INTO messages (..., delivery_status) VALUES (..., 'delivered')` |
| `sent` → `delivered` | Delivery receipt from recipient | `storeDeliveryReceipt()` → `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` | `UPDATE messages SET delivery_status='delivered', updated_at=? WHERE id=? AND delivery_status IN ('sent')` |
| `delivered` → `seen` | Seen receipt / user opens conversation | `storeDeliveryReceipt()` → `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` | `UPDATE messages SET delivery_status='seen', updated_at=? WHERE id=? AND delivery_status IN ('sent','delivered')` |
| `seen` → `delivered` | Late receipt (rejected) | `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` — WHERE clause doesn't match | `UPDATE … WHERE delivery_status IN ('sent','delivered')` → 0 rows affected |

**Code references:**

- `chatLog.Append()` — `internal/core/chatlog/chatlog.go` (`Store.Append`)
- `chatLog.UpdateStatus()` — `internal/core/chatlog/chatlog.go` (`Store.UpdateStatus`, guarded by the transition table: the `WHERE` clause lists the states a receipt may move to the new status)
- `storeIncomingMessage()` — `internal/core/node/service.go` (calls `MessageStore.StoreMessage()` for local messages; sets `isOutgoing` flag for the handler)
- `storeDeliveryReceipt()` — `internal/core/node/service.go` (calls `MessageStore.UpdateDeliveryStatus()` before emitting `LocalChangeEvent`)
- `SendDirectMessage()` — `internal/core/service/desktop.go` (encrypts via `EncryptForParticipants`, sends to node)
- `handleEvent()` → `onReceiptUpdate()` — `internal/core/service/dm_router.go` (updates cache status in-place; reloads from SQLite if message missing)

Status transitions are **monotonic** — a status can only advance forward
(sent → delivered → seen). `UpdateStatus()` enforces this: an attempt to
regress (e.g. seen → delivered from a late-arriving receipt) is silently
ignored. This prevents duplicate or out-of-order network events from
corrupting the persisted status.

Status is the **source of truth** after restart. The desktop client reads
`delivery_status` from SQLite via `ChatEntryFrame.DeliveryStatus` and uses
it as the baseline. In-memory delivery receipts (from `fetch_delivery_receipts`)
are layered on top, but only if they advance the status further. This ensures
that statuses (delivered/seen) survive node restarts without depending on
volatile runtime data.

Unread messages are incoming DMs with `delivery_status != 'seen'`.

On startup, `DMRouter.initializeFromDB()` restores sidebar state from the chatlog:

- **Sidebar peers**: all chatlog conversation peers are added to the
  `peers` map (`RouterPeerState` entries), so they appear in the sidebar
  even if the peer is not in trusted/network contacts.
- **Unread badges**: `UnseenIncomingIDs()` returns the IDS of unseen incoming
  DMs per peer, and the router keeps them as a set whose size is the badge.
  IDs rather than a count because the database is ahead of the event stream —
  the same message arrives from both — and adding an id twice changes nothing.
  Peers with unread messages are promoted to the front of `peerOrder`.
- **Which row is LAST, and in which order the thread reads**: `Read()`,
  `ReadLast()`, `ReadLastEntry()`, `ReadLastEntryPerPeer()` and
  `ListConversations()` answer this by `rowid` — the local insertion counter —
  and not by `created_at`. The column holds what the SENDER printed, and the
  node accepts a message dated up to ten minutes into the future and
  arbitrarily far into the past, so the largest stamp is not the last message:
  a peer whose clock lags writes an answer that ranks below the reply we sent
  before it, and the sidebar goes on showing our own message while the badge
  counts theirs. Text order is not time order either, which the same file
  documents at `LastIncomingAtPerPeer` below. `rowid` is the order in which
  THIS node learned of the rows. Reuse after a delete cannot invert the order
  of the rows that are STILL THERE — SQLite hands out `max(rowid)+1`, so a
  reused value only ever goes to a row inserted after every remaining row —
  but it does mean a deleted row and its replacement can share a number, so
  nothing outside the store may treat equal sequences as proof of being the
  same message; the router separates those by its own deletion epoch.

  The thread was once excluded from this and read in `created_at` order, on
  the argument that a conversation should be shown as the chronology its
  authors dated. It does not survive a peer whose clock lags: the user sends a
  message, the answer arrives a second later dated a minute earlier, and it is
  drawn ABOVE the message it answers. The two orders also disagreed with each
  other — a message arriving into an OPEN conversation is placed live, by
  arrival, while any reload re-read it by stamp — so the same exchange
  rendered one way until something re-read it and another way afterwards.
  Both surfaces now answer by arrival. The cost is stated rather than hidden:
  a message delivered long after it was written lands at the END of the
  thread carrying its older timestamp, instead of being spliced into the
  middle where the user would never notice it had arrived. The timestamp
  shown is still the author's — what changed is the position, not the claim.
  What arrival order does not give is agreement between the two ends: each
  node orders by what it saw, so crossing messages can sit differently on the
  two screens, and closing that needs a causal reference carried by the
  message itself — a protocol change, tracked separately.
- **Last-online evidence**: `LastIncomingAtPerPeer()` returns, per
  conversation, the creation time of the newest message the peer wrote. The
  sidebar spends it as the weakest form of "last online" — a message can only
  have been written by a node that was running — so the query excludes our own
  rows: an outgoing message says nothing about the recipient. A conversation
  with no incoming message is absent from the map rather than present with a
  zero time. Both forms take `now` and refuse rows dated after it — created_at
  is what the SENDER's node printed — and refusing one does not refuse the
  conversation: the honest message behind a forged future date is still the
  answer. Both also pick the winner in Go rather than in SQL, because neither
  SQL ordering is trustworthy for this column: text order is not time order
  ("…00Z" sorts above the later "…00.5Z", and a zone offset moves the instant
  by hours while the digits keep their printed order), and `julianday` is a
  float that collapses timestamps inside one microsecond, leaving the winner
  to a `rowid` tie-break — insertion order, which for out-of-order arrivals is
  not time order either. The scan stays inside `idx_messages_peer`, which
  covers every column read. The result is held in memory as
  `RouterPeerState.LastIncomingAt` and deliberately not persisted: it is
  derived from these very rows, so a durable copy would be a second value to
  keep in step with the first, and ordering its writers needs a version that a
  sidebar label does not justify. Recomputing it costs this one scan per
  launch. `LastIncomingAtFor()` is the single-conversation form
  used by the delete path, where a removed row can legitimately move the
  in-memory value backwards; it is one unordered pass over the peer's rows,
  because asking SQLite to order by `julianday(created_at)` is ordering by a
  function of a column and costs a temp b-tree over the same rows it was
  meant to avoid reading.
- **Read state for headers and for the delete path**:
  `StoredMessageStatuses()` returns the `delivery_status` of every one of a
  list of ids the database holds; an absent id is one it does not hold at
  all. One query answers both callers, about the same moment. The header path
  (`repairUnreadFromHeaders`) learns about messages from the node's in-memory
  topic, which carries no status, so a header cannot say whether the user
  already read the message — and on the first sync after launch that matters,
  because a desktop attaching to a long-running node is offered back every
  message of the previous session. It suppresses exactly the ids the database
  calls `seen` and decides for the rest itself, so no other read has to
  succeed first. The delete path asks the same query the opposite question:
  an id absent from the result is not "read", it is "not written yet", and
  keeps its badge.
- **Auto-selection**: the first peer in `peerOrder` is auto-selected as
  `activePeer` (with `peerClicked = false`), and its conversation is loaded
  via `loadConversation()`.

`initializeFromDB()` runs once in a startup goroutine with retry (up to 3
attempts with linear backoff: 1s, 2s). If all attempts fail, the sidebar
starts empty and the 5-second ticker's `repairUnreadFromHeaders()` catches
up for new incoming messages as DMHeaders arrive. Historical read-only
conversations without new headers will not recover until the next app restart.

#### Message flags

| Flag               | Description                                   |
|--------------------|-----------------------------------------------|
| `` (empty)         | Default — no special behavior                 |
| `immutable`        | Nobody may delete the message                 |
| `sender-delete`    | Only the sender may delete it                 |
| `any-delete`       | Any participant may delete it                 |
| `auto-delete-ttl`  | Message is deleted automatically after `ttl_seconds` |

The `flag` column has a CHECK constraint enforcing these values.

### Message deletion

Two deletion methods are available:

- **`DeleteByID(messageID domain.MessageID)`** — removes a single message by primary key, together with every per-message trace under the same id: its `seen_ack` and `delivery_failed` journal rows (migration 0003), any resend intents keyed on it (migration 0004) and its reactions (migration 0006). Those rows are durable records that a message with this id existed and how its delivery went, so leaving them behind would keep exactly the metadata the deletion was for. Nothing is written down about the id whose traces these were — a row saying "reactions naming this id are refused" would outlive the deletion and record it. Per-PEER state (`decrypt_recovery_jobs`, `peer_established`, `decrypt_recovery_cycles`) describes the conversation rather than the message and is untouched. All of it commits in one transaction, so a row can never outlive its journal entries or the reverse. Returns true if a message row was found.
- **`DeleteByPeer(identity)`** — the whole-conversation wipe: its messages, their journal rows, the peer's pending delete intents and every reaction in that conversation, in one transaction. The reactions go by `scope` rather than through a join on `messages`, which is the interesting half: a reaction that arrived before the message it is about has no message row to join through, and matching by scope is the only thing that reaches it. The intents go because their ids are the last rows naming an erased thread; the cost is that peer-side deletions scheduled earlier are abandoned.
- **`CheckpointWAL()`** — folds the write-ahead log back into the file and truncates it. `secure_delete` (see [storage.md](storage.md)) overwrites the freed page, but in WAL mode that overwrite is itself a log frame and the original bytes live in the `-wal` until a checkpoint retires them. Best-effort: a busy checkpoint is not a failed deletion. Called after every deletion commits — our own, the ones a peer asks us to perform, and the TTL sweep.
- **`DeleteExpired()`** — removes every auto-delete-ttl message whose lifetime has elapsed. It READS the ids first and then deletes each through the same path `DeleteByID` takes, all in one transaction:
  ```sql
  SELECT id FROM messages
  WHERE flag = 'auto-delete-ttl'
    AND ttl_seconds > 0
    AND datetime(created_at) < datetime('now', '-' || ttl_seconds || ' seconds')
  ```
  The partial index `idx_messages_ttl` makes the read efficient even with large tables.

  Per id rather than one bulk `DELETE`, and that is the point rather than an inefficiency: a message is never only its row. Its journals, its resend intents and its reactions are the same message seen from other tables, there is no cascading foreign key to take them, and a bulk delete would leave a reaction whose message no longer exists — which the UI still draws and the re-offer still sends, indefinitely, because both read reactions without joining `messages`. Reading and deleting in ONE transaction is what keeps an expiry from half-happening.

  > **Status: not yet wired.** The `DeleteExpired()` method exists in
  > `chatlog.Store` but is not called by any runtime path. Currently the node
  > only cleans in-memory `s.topics`; persisted messages with
  > `auto-delete-ttl` survive restarts and continue appearing in
  > `FetchConversation()` / previews. Periodic SQLite cleanup will be added
  > in a future release.

#### Delete intents

Deleting one's own message removes the row immediately, whether or not
the recipient is reachable — a copy of something the user asked to
destroy must not survive on disk. What survives instead is the INTENT to
have the peer delete their copy, in `message_delete_intents`
(`delete_intents.go`):

- **`DeleteWithIntent(intent)`** — the entry point: removes the message
  and records the intent in ONE transaction. Separate commits leave a
  crash window with the local copy destroyed and nobody left to ask the
  peer. The intent is also what refuses a replay of the same envelope
  while it is owed, so no second row is written for that.
- **`DeleteByID(id)`** — the same commit minus the intent, for a deletion
  that owes the peer nothing.
- **`DeleteMessages(ids)`** — a batch in ONE transaction,
  reporting which ids were actually there. The receiver of a
  conversation wipe deletes a thread this way: one commit per row meant
  one fsync per message, an order of magnitude more than the sender's
  side of the same wipe. All-or-nothing per batch, so a caller that hits
  an error can retry (delete is idempotent) or fall back to one at a
  time to isolate the row that fails.
- **`OwedDeleteIntentMessageIDs()`** — the ids of the deletions still in
  flight, read once at startup into the router's in-memory refusal set.
- **`NoteDeleteIntent(intent)`** — records or re-arms one intent on its
  own (used by the recovery path, where there is no row to delete). A
  re-issue takes the new due time and attempt count but keeps the
  original `CreatedAt`, which the give-up deadline is measured from — so
  re-clicking cannot make an unanswered request immortal. The peer is
  never rewritten on conflict: a message id belongs to one conversation,
  and re-pointing a pending deletion at somebody else is the one thing
  that must not follow from a caller bug.
- **`DueDeleteIntents(now, limit)`** — the scheduler sweep: intents due
  now, oldest first, bounded by `limit` (a non-positive limit returns
  nothing, so an unbounded sweep is not reachable by accident).
- **`DeleteIntentByID(messageID)`** — used to check an inbound ack
  against the peer the request was actually addressed to.
- **`RecordDeleteIntentAttempt(messageID, nextAttemptAt)`** — charges one
  dispatch and moves the due time. A no-op if the ack already retired
  the intent.
- **`HoldDeleteIntent(messageID, until)`** — parks an intent (sets
  `held`) WITHOUT charging it, for a peer that cannot answer or has had
  its share of the sweep. What keeps one absent contact's backlog from
  starving the queue.
- **`ReviveDeleteIntentsForPeer(peer, now)`** — pulls a peer's PARKED
  intents forward when they come back, so the request goes out on the
  next tick instead of at the end of the parking interval. Rows waiting
  out a real backoff are left alone.
- **`DropDeleteIntent(messageID)`** — terminal removal, idempotent.
- **`DropDeleteIntentsForPeer(peer)`** — used when a peer's history goes
  wholesale; see `DeleteByPeer`.
- **`DeleteIntentCountsByPeer()`** — the per-conversation "N waiting for
  the peer to delete" number the chat header renders.

The row carries no body, no sender and no original timestamp: only the
addressing the request needs. That is the reason it is a separate table
rather than a blanked-out message row, which would leave a tombstone in
the conversation for anyone reading the database. The lifecycle and the
retry policy live in [dm-commands.md](dm-commands.md) §"Scheduled
deletion".

The whole-conversation wipe goes through the same table:

- **`DeleteConversationWithIntent(peer, scope, intent)`** —
  removes every deletable row of the thread and their per-message journal
  traces, plants the refusal of every id it takes, and writes ONE
  conversation request — in ONE transaction. Immutable rows stay: the flag
  is a promise no gesture overrides. Returns the ids actually removed, so
  the caller can run what a database cannot: file-transfer cleanup and UI
  eviction. All-or-nothing by design — a wipe that cannot record what the
  peer owes us must leave the thread standing rather than erase it with
  nobody scheduled to ask. An EMPTY scope still writes the request: a
  thread already emptied here is exactly the case a request naming no ids
  exists for.
- **`DeleteConversationForPeerRequest(peer, scope, requestID)`** records
  the incoming wipe in `applied_conversation_deletes` (migration 0012).
  Its only column is a unique 32-byte fingerprint of this request and both
  identities. The same transaction removes the selected rows. A duplicate
  leaves the thread intact. No outbound intent is scheduled. See
  [retry handling and recovery](dm-commands.md#how-the-recipient-recognizes-retries).
- **`ConversationCandidateIDs(peer)`** — the same row set, read on its
  own. The caller marks those ids BEFORE the transaction takes them,
  because inside a transaction there is no moment at which anything could
  act on them, and the wipe deletes exactly the set that was read: a
  second read inside the transaction would destroy rows nobody marked and
  nobody will ask the peer for.

### Metadata column

Migration `0006` adds the reaction table. One row is one FACT — "this actor set
(or cleared) this emoji on this message, and that decision is their Nth" — and
the count under a message is a fold over the rows, never a number in a column:

```sql
CREATE TABLE IF NOT EXISTS message_reactions (
    scope         TEXT    NOT NULL,   -- conversation: the peer today, a group id later
    message_id    TEXT    NOT NULL,
    actor         TEXT    NOT NULL,   -- 40-hex identity of the fact's author
    emoji         TEXT    NOT NULL,
    op            INTEGER NOT NULL,   -- 0 cleared (a TOMBSTONE), 1 set
    clock         INTEGER NOT NULL,   -- the ACTOR's own monotonic counter
    pending       INTEGER NOT NULL DEFAULT 0,
    first_seen_at TEXT    NOT NULL,   -- never moves; the held-row TTL measures from it
    updated_at    TEXT    NOT NULL,
    PRIMARY KEY (message_id, actor, emoji)
);
```

Four things about it are not obvious from the columns:

- the key has exactly ONE writer, the actor, which the signed envelope enforces
  on arrival. So merging is `if incoming.clock > local.clock`, and none of the
  usual conflict machinery is needed;
- `op = 0` is a tombstone, not an absence. Deleting the row on "cleared" would
  leave a delayed duplicate of the "set" with nothing to compare against, and
  the reaction would come back;
- `pending = 1` was a fact that arrived BEFORE the message it talks about,
  released when the message landed and swept if it never did. **Nothing writes
  it any more** and migration `0007_conversation_delete` deleted the rows that
  had it. Such a row names a message this node does not have, which is exactly
  what a message the user DELETED looks like from here, and the offers kept
  putting the id back for an hour at a time. A fact about a message that is not
  here is now dropped, and its author's periodic re-offer applies it once the
  message arrives (`service/reaction_control.go`). The column and its indexes
  stay: applied facts read `pending = 0`, and a rollback to an older build must
  still find the shape its ledger promises;
- a conversation wipe erases the ORPHANED reactions of the scope — the ones with
  no message left in the conversation — rather than reaching them through the
  message rows, and the TTL sweep deletes each expired message through the same path a
  user-issued deletion takes. Both for the same reason: a reaction is not
  reachable from the message row in every case that matters — a held fact has no
  message row at all — and there is no cascading foreign key to take it. A
  message the wipe KEEPS (an immutable one) keeps its reactions with it: erasing
  those would not stick, because the peer re-offers the fact, the message is
  still there, and the chip comes back;
- an APPLIED fact is refused unless its message is in `messages`, and the check
  is a clause of the upsert rather than a question the caller asks first. Asking
  first is a check-then-act: a per-message delete landing between the question
  and the write erases the reactions and then has the write put one back, for a
  message that no longer exists — a row no deletion path reaches afterwards. A
  HELD fact is exempt, because waiting for a message that is not here yet is the
  whole point of it;
- `first_seen_at` and `updated_at` are two clocks for two questions. The sweep
  measures the first, because the second is refreshed on every write and the
  SENDER chooses when to write.

Its indexes answer four readers: `(scope, message_id)` the conversation view,
`(pending, actor, first_seen_at)` the sweep and the per-actor ceiling,
`(actor, clock)` the local user's next counter value, and
`(actor, scope, pending, updated_at DESC, message_id DESC, emoji DESC)` the
re-offer, which runs on a timer once per conversation and would otherwise scan
every fact this user ever stated and sort the result in a temporary B-tree. The
tiebreak columns are what removes the sort entirely: the query needs a TOTAL
order to page safely, and rowid — the obvious tiebreak — cannot go in an index.

The same migration added a second, much smaller table, `reaction_refusals`:
the ids whose reactions this node refuses because the message is not here and
did not come. **It is retired.** Migration `0007_conversation_delete` empties it and nothing writes
it any more.

It was there to end a loop: the author of a reaction re-offers the facts it
holds for as long as it holds them, so an offer for a message that is gone was
held, swept an hour later, and offered again, indefinitely. A permanent record
of the id ended that — and was also a permanent record, on this disk, that
something in this conversation was deleted, kept long after the deletion itself
had finished. That is the one trace a deletion must not leave, so the loop is
accepted instead: the offers are held invisibly, bounded by the per-actor
ceilings, swept on the same timer, and they stop when the sender stops offering.

The table itself is left in place, empty, so that a rollback to a build between
migrations 0006 and 0007 still finds the schema its ledger says exists.

How a deletion is replayed, and why no record of deleted ids is kept, is described in
`docs/dm-commands.md` §"Replay after a deletion".


The `metadata` column stores arbitrary JSON for fields that don't have their own
column. This provides forward compatibility — new message properties can be stored
without schema migrations. Examples of future metadata:

- `{"edited": true, "edit_at": "2026-..."}` — edit history
When `metadata` is empty string, it means no extra data is present.

Reactions are NOT one of these, and the reason is worth stating because this
column was the obvious home for them. A counter in JSON cannot say WHO reacted,
which in a group is the only thing worth knowing, and it cannot be merged: two
nodes that each saw one reaction have `{"👍": 1}` twice and no way to tell
whether that is one person or two. It would also mean an UPDATE of the message
row competing with the guarded `UpdateStatus`. So they live in their own table,
one row per fact — see below.

**`never_emitted`** is the one mark the delivery path writes there. The node
tracks in memory whether an outgoing envelope has ever been handed to the wire,
and a deletion depends on the answer: only a message that PROVABLY never went
out may be dropped without asking the peer, because asking is how they would
learn an id they have never seen. That memory dies with the process, so the
mark carries it across a restart.

It is stored as the negative on purpose. Absence means emitted, which makes
every row written before the mark existed — and every ordinary send, where the
message goes out the moment it is stored — correct while carrying nothing at
all; the common path pays no write. A row is marked only when the send was
WITHHELD because the recipient was unreachable, and the mark is removed once
the message does go out. The removal is durable BEFORE the frame is written and
the mark may land after the hold it describes, because the two errors are not
equal: a lost mark costs the peer one id they cannot resolve, a stale one costs
the user a deletion that is never asked for.

That asymmetry decides two rules elsewhere. A frame is NOT written when the
removal fails — sending anyway would put the message on the peer while the
disk still claims it never left, and after a restart that claim is what makes
the deletion skip them; the message stays with the retry engine and the next
tick tries both halves again. And a conversation wipe reads the mark inside
its own transaction rather than asking the node afterwards, because the row
it is about to destroy is the last thing that still holds the answer — but
only while the node's deliveries for it are FROZEN — which both the
conversation wipe and the single-message delete now take before they
read. The mark says
what was true when it was written; without the freeze a message can go out
between the read and the delete, so a wipe that could not freeze makes no
classification at all and asks about everything. See dm-commands.md
§"Bulk wipe".

**Receipt policy keys.** A `dm` row records what its delivery receipts must
carry, written once when the row is stored — on the author's side and on the
recipient's — and read without opening the body
(`Store.ReceiptSignaturePolicy`, `chatlog.ReceiptSignaturePolicyFromMetadata`):

| Policy (`domain.ReceiptSignaturePolicy`) | Metadata written |
| --- | --- |
| `unsigned` | nothing |
| `negotiated` | `"negotiated_signed_receipts":true` |
| `strict` | `"signed_receipt_required":true` |
| `layered_strict` | `"negotiated_signed_receipts":true,"receipt_signature_policy":"layered_strict"` |

`receipt_signature_policy` names a policy the two older booleans cannot
express, and wins when present. A layered row carries
`negotiated_signed_receipts` too, so a build that predates the key still
demands a signed receipt for it after a rollback. Rows without the new key read
exactly as before: `negotiated_signed_receipts` → `negotiated`,
`signed_receipt_required` → `strict`, neither → `unsigned`; a body with the
`dm-v2` prefix is `strict` whatever its metadata says, and a missing row is
`unsigned`. A build that predates the new key reads a layered row as
`negotiated`: after a rollback it still refuses an unsigned receipt relayed for
it, but accepts one over a proved direct session with a legacy build — the
relaxation `layered_strict` forbids.

The adapter stores exactly the policy the node admitted the envelope with
(`storedReceiptSignature`); a `dm-v1` envelope without one, or with a value
that is not a policy, is not stored as `unsigned`: the metadata writer refuses
it, the write is deferred and the message stays with the sender. An outbox row
whose policy metadata does not parse is reseeded with no policy, which the node
replaces with what the envelope itself reads to and otherwise treats as the
strictest policy. See [protocol/layered-encryption.md](protocol/layered-encryption.md) §15.

**Layer open outcome.** A `dm` row flagged unreadable (`decrypt_failed`)
records what the reader that failed learned about the outer layer, under
`layer_open_outcome` (`domain.LayerOpenOutcome` as text), in the same write as
the flag (`MarkDecryptFailed`), so the `decrypt_failed` notice copies it
instead of reconstructing it. A live flagged row an older build flagged
without the key gets it back-filled by the next reader that fails on it; a
stored outcome is never overwritten, and the back-fill never counts as a new
flag. A row without the key reads as "outcome not stored"
(`chatlog.LayerOpenOutcomeFromMetadata`), never as a default outcome: the
notice for it is built only when its envelope shows the outcome by itself (a
classic envelope, once the sender's key is known), and otherwise it is owed
none. See
[protocol/layered-encryption.md](protocol/layered-encryption.md) §16.

**Own send note.** An outgoing `dm` row records, after its send, what only the
send knew (`NoteOwnSend`, one `json_set`; an empty note writes nothing):
`classic_reason` (`domain.ClassicSendReason` as text) when it went without the
post-quantum layer, and `"layer_key_conflict":true` when it was sealed under the
pin of a contact with a key conflict. A waiting (`awaiting_key`) row the author
chose to send without the layer carries `"send_without_layer":true`
(`MarkSendWithoutLayer`: one update over the named ids, only `awaiting_key` rows
from self to that recipient); the queue's drain reads it. Each is read by its
own function (`OwnSendNoteFromMetadata`, `SendWithoutLayerFromMetadata`), which
refuses a value it does not know rather than reading it as absent. See
[protocol/layered-encryption.md](protocol/layered-encryption.md) §21.

**Design note on `reply_to`:** reply threading is implemented via the `ReplyTo`
field inside `PlainMessage`, which is fully encrypted within the AES-GCM envelope.
The relay server and the local chatlog SQLite never see this value in plaintext.
The UI extracts `reply_to` after decryption. This is an intentional privacy
decision — the reply graph is not observable without the decryption key, even
with direct access to the SQLite file. `reply_to` is NOT duplicated into
the `metadata` column.

**Receive-side sanitization:** both the chatlog reload path (`decryptDirectMessagesWithOpener`)
and the live-event path (`DecryptIncomingMessage`) validate that a decrypted
`reply_to` references a message ID that exists within the same DM conversation.
If the referenced ID is missing — whether due to a malicious sender crafting a
cross-thread reference or a message that was deleted/expired — the `ReplyTo`
field is silently cleared. This preserves the invariant that `reply_to` always
resolves within the same thread, so the UI never encounters broken quote links.

Cleared on an ESTABLISHED absence, never on a failed lookup. The two are told
apart by `LookupEntryInConversation`: the bool-only form returned false for a
cancelled context and for an unhealthy database exactly as it did for a genuine
miss, so a valid quote was stripped and the caller was handed the edited
messages as a successful read. The reload path now fails the read instead —
history is not silently edited — while the live-event path, which builds one
message and has no error to return, KEEPS the reference and logs the failure. A
kept reference is what every renderer already tolerates; a dropped one is
invisible.

### Integrity and startup failures

Integrity checking is no longer a chatlog concern. `storage.Open` runs
`PRAGMA integrity_check` before writing anything, verifies the file's
`application_id` and owner identity, and migrates the schema to the version
this binary knows. Any failure aborts startup.

The old behaviour — rename a corrupt file to `*.corrupt` and continue with an
empty history — is deliberately gone. It was tolerable while the file held only
chat history; the same file now holds several kinds of state, so a silent
rebuild would be silent multi-subsystem data loss. The corrupt file is left
untouched and recovery from a backup is an explicit operation.

There is likewise no "running without persistence" mode: the repository is
built on an executor that is already open and migrated, so a store that
silently swallows writes cannot exist.

### Graceful shutdown

Shutdown is split between the node layer and the service layer:

**Node layer** (`Service.Run()`, on `ctx.Done()`):

1. The TCP listener is closed — no new inbound connections are accepted.
2. `s.closeAllInboundConns()` forcibly closes every tracked inbound TCP
   connection so that `handleConn` goroutines unblock from their
   `ReadString` call and exit.
3. `s.connWg.Wait()` blocks until all active `handleConn` goroutines
   finish. This ensures in-flight `storeIncomingMessage` /
   `storeDeliveryReceipt` calls (which may call `MessageStore`) complete
   before shutdown proceeds.

**Composition root** (`storage.Database.Close()`, called via `defer` in
`app.go` and from `Runtime.Close` in the SDK):

4. `Database.Close()` runs the SQLite WAL checkpoint and releases the file
   handles. It is idempotent and must be the last thing to run — neither
   `chatlog.Store` nor `ChatlogGateway` can close the database, because
   neither owns it.

Without steps 2–3, a slow peer could still be calling `MessageStore` after
the close, causing "database is closed" errors and potential data loss.
Without step 2, `connWg.Wait()` could block indefinitely if a peer keeps
its connection open (e.g. a persistent session from another node).

### Structured logging (zerolog)

The project uses [`rs/zerolog`](https://github.com/rs/zerolog) for structured
logging. The `crashlog` package (`internal/core/crashlog`) provides the
initialization point:

1. **Dual output** — logs go to both stdout (via `zerolog.ConsoleWriter` with
   coloured human-friendly format) and `.corsa/corsa.log`. The file uses a
   human-readable console-style format by default (unlike stdout, file
   timestamps include the date);
   `CORSA_LOG_FORMAT=json` switches it to raw JSON lines for machine parsing.
   At startup and every 24 hours thereafter, the logger checks the file size.
   At 10 MiB or more, it keeps only the last ~200 KiB (line-aligned) in place.
   It creates no rotated copies and deletes legacy `corsa.log.<timestamp>`
   copies at startup. See [debug.md](debug.md) for details.
2. **Startup logging** — application start time and log path are recorded on
   every launch, making it easy to correlate crashes with sessions.
3. **Panic recovery** — when a panic occurs, the stack trace is written to
   `.corsa/crash-<YYYYMMDD-HHMMSS>.log` before the process terminates.
   Up to 10 crash files are kept; older ones are automatically cleaned up.
   Recovery works in three layers:
   - `defer cleanup()` in `main()` catches panics in the main goroutine.
   - `defer crashlog.DeferRecover()` in the desktop UI goroutine
     (`Window.Run`) catches panics from the Gio event loop and
     background polling.
   - `defer crashlog.DeferRecover()` in node-side goroutines:
     `bootstrapLoop`, `handleConn`, `runPeerSession`, `readPeerSession`,
     `gossipMessage`, `pushToSubscriberSnapshot`, `pushReceiptToSubscribers`,
     `emitDeliveryReceipt`, `gossipReceipt`, `gossipNotice`,
     `sendMessageToPeer`, `sendNoticeToPeer`, `sendReceiptToPeer`,
     `writePushFrame`, `pushBacklogToSubscriber`. This ensures panics
     in any node goroutine produce crash files.
4. **Goroutine safety** — background goroutines in the DMRouter are wrapped
   in `safeHandleEvent()` and `safePollHealth()` which catch panics and log
   them via `log.Error()` instead of crashing the entire application.

**Log levels used:**

| Level   | Usage                                                       |
|---------|-------------------------------------------------------------|
| `Debug` | Routing attempts, subscription details, verbose tracing     |
| `Info`  | Normal operations: connections, message storage, state      |
| `Warn`  | Recoverable issues: peer rejected, NAT detected, retries   |
| `Error` | Failures: persistence errors, panics, crash reports         |
| `Fatal` | Unrecoverable: main() exit on startup failure               |

**Runtime fatal capture:** Go's `fatal: concurrent map read and map write` is
not a panic — it is a runtime `fatal` (SIGABRT) that `recover()` cannot catch.
To capture these, `crashlog.Setup()` redirects stderr (fd 2) to
`.corsa/stderr.log` via `syscall.Dup2` (Unix only) and calls
`debug.SetTraceback("all")` so that all goroutine stacks are dumped. After a
silent crash, check `.corsa/stderr.log` for the runtime error message and
stack trace. The proper fix for the root cause is mutex protection (see
"Concurrency protection" below).

Setup is done in `main()` of both `corsa-desktop` and `corsa-node`:

```go
import "github.com/rs/zerolog/log"

func main() {
    cleanup := crashlog.Setup()
    defer cleanup()
    log.Info().Msg("corsa-desktop starting")
    // ...
}
```

Structured log calls look like:
```go
log.Info().Str("topic", msg.Topic).Str("id", msg.ID).Msg("stored message")
log.Error().Err(err).Str("message_id", id).Msg("chatlog update status failed")
log.Warn().Str("address", ip).Int("score", score).Msg("blacklisted peer")
```

The log directory is the data directory (same as chatlog: the platform
directory listed in [privacy.md](privacy.md#where-corsa-keeps-its-data),
`.corsa` in the package's working directory under `go test`) and respects
`CORSA_CHATLOG_DIR`.

The log level defaults to `info` and can be changed via `CORSA_LOG_LEVEL`
environment variable. Supported values: `trace`, `debug`, `info`, `warn`,
`error`. Use `CORSA_LOG_LEVEL=debug` to enable routing/delivery tracing
(route attempts, subscriber details, relay retries).

### Body encoding

```mermaid
flowchart LR
    subgraph INCOMING["Incoming DM"]
        I1["Peer sends sealed envelope"] --> I2["Node receives base64 ciphertext"]
        I2 --> I3["chatLog.Append(body as-is)"]
    end

    subgraph OUTGOING["Outgoing DM"]
        O1["Desktop encrypts message"] --> O2["Creates sealed envelope:\n• recipient-part (Bob's key)\n• sender-part (own key)"]
        O2 --> O3["Node stores envelope"]
        O3 --> O4["chatLog.Append(body as-is)"]
    end

    subgraph ONDISK["On Disk"]
        D1["body = base64(sealed_envelope)\n\nrecipient-part: encrypted with recipient X25519\nsender-part: encrypted with sender X25519\nsignature: ed25519 of sender\n\nNo additional encryption layer"]
    end

    I3 --> D1
    O4 --> D1
```

*Diagram 8 — Message body encoding and storage process*

- **Incoming DMs**: stored as-is. The body is already a base64-encoded sealed envelope
  that can only be decrypted by the recipient's or sender's identity key via
  `directmsg.DecryptForIdentity()`.
- **Outgoing DMs**: the body is the same sealed envelope, which includes a sender-part
  encrypted with the sender's own box key — so the sender can always decrypt their own
  messages.
- **Global/broadcast messages**: stored as-is (plaintext body).

No additional encryption layer is applied. The sealed envelope itself provides
end-to-end encryption for DMs.

### Write flow

```
storeIncomingMessage()
  ├── validate timestamp and signatures
  ├── if isLocalMessage() && messageStore != nil:
  │     ├── messageStore.StoreMessage(ctx, envelope, isOutgoing) → StoreResult
  │     │     └── DesktopClient: chatLog.AppendReportNew() → INSERT OR IGNORE
  │     ├── StoreInserted:
  │     │     ├── add to s.topics (in-memory)
  │     │     ├── emitLocalChange() → notify UI
  │     │     └── delivery receipt + push to DM subscribers
  │     ├── StoreDuplicate:
  │     │     └── skip s.topics, skip event, skip delivery receipt
  │     │         (closes both event-path and DMHeaders header-path)
  │     └── StoreFailed:
  │           ├── add to s.topics (don't lose from network)
  │           └── skip event (stale data)
  ├── if !isLocal or messageStore == nil:
  │     └── add to s.topics — except a control DM, and a transit DM under
  │         CORSA_TRANSIT_FORWARD_ONCE, which are forwarded but not stored;
  │         a stored transit DM that is routed also gets its relayRetry
  │         entry (armRelayMessageRetryLocked) in the same
  │         deliveryMu → gossipMu commit as the append
  └── gossip to peers (if routing, via shouldRouteStoredMessage)
```

The node delegates persistence to the registered `MessageStore` handler
(implemented by `DesktopClient`). The handler calls `chatLog.AppendReportNew()`
synchronously and returns a `StoreResult` enum:

- **`StoreInserted`** — genuinely new message (INSERT affected rows > 0). Added to `s.topics`, UI event emitted, delivery receipt sent.
- **`StoreDuplicate`** — already in chatlog (INSERT OR IGNORE affected 0 rows). **Not** added to `s.topics`, event skipped, delivery receipt skipped. This is the durable deduplication layer: `s.seen` is ephemeral and does not survive process restarts, but the chatlog on disk is the source of truth. Keeping duplicates out of `s.topics` also prevents `fetchDMHeadersFrame()` from including them in DMHeaders, which would let `repairUnreadFromHeaders()` re-increment unread counts on the UI.
- **`StoreFailed`** — write error. Added to `s.topics` (message is not lost from the network) but event is skipped. Errors are logged by `DesktopClient`; network propagation always proceeds.
- **`StoreDeferred`** — the store cannot decide yet: the refusals of deleted ids are unreadable, the conversation is being removed, the row cannot represent the message's receipt policy, or the caller's context had already ended when the call began (nothing is written then). **Not** added to `s.topics`, no event, no receipt, the frame is not acked — the sender keeps the message and tries again. A call refused at the door is deferred and never failed: `StoreFailed` is acknowledged to the sender while the message lives only in this node's memory, which is exactly what a shutdown loses.

**Whose context the store runs under.** Every `MessageStore` method takes a
`context.Context` first. The adapter checks it once, at the door
(`beginStoreCall`): a context that has already ended stops the call before
anything is read or written. A call past the door runs to completion under
`context.WithoutCancel` of that context — its values travel on, its
cancellation and its deadline do not (a caller's send timeout no longer
bounds a write already past the door; SQLite's `busy_timeout` of 5 s per
statement does) — because every write behind the door is one autocommit
statement or one transaction, and the SQLite driver reports `ctx.Err()` for a
statement that has already committed when the cancellation lands while it
runs. A cancellation mid-call therefore prevents nothing and could only make a
committed row read as "deferred": a send the client is told failed and retries
as a duplicate, a receipt the node keeps retrying. The database outlives every
call, because the composition root joins the node before closing it.

One read on the `StoreMessage` path does not take the caller's context: the
refusal gate (`refusesDeletedID` → `wipeTombstoneSet.RefusesRef`) reloads an
unloaded set with `Hydrate(context.Background())`. That reload is a slot
shared by every caller and booked by `claimReload` for the next
`wipeTombstoneReloadFloor`; run under one caller's context, a cancelled caller
would spend the slot for all of them and leave the set unloaded — every DM
deferred — until the next one.

The node passes the context of the work that asked:

| Caller | Context |
|---|---|
| `PublishGlobalMessage`, `OwnDMProvenancePort.Submit` | the caller's request context |
| frames arriving from the mesh (inbound connections, outbound sessions, relay) | the Service lifecycle `runCtx` — no request owns them |
| `HandleLocalFrame` (`send_message`, `import_message`, `send_delivery_receipt`) | `runCtx` — `HandleLocalFrame` carries no context of its own |
| background receipt jobs (`emitDeliveryReceipt`, `resendDeliveryReceipt`, `sendSeenAckVia`), control DMs the node authors, the seen-journal reseed in `RegisterDeliveryOutbox` | `runCtx` — they outlive the arrival or request that started them |

`runCtx` is cancelled when `Run` exits, so store calls that BEGIN after that
end as deferred (`StoreMessage`), not recorded (`UpdateDeliveryStatus` returns
false) or an error (`ReceiptSignaturePolicy`) — each one the answer that keeps
the fact with the peer that can repeat it, and each one true, because nothing
was written. A call already past the door when `runCtx` ends is finished and
answers with what the database did. The dm-v2 store extensions
(`StoreDirectDMV2ForReceipt`, `StoredDirectDMV2Outgoing`) take the context the
same way; `StoreDirectDMV2ForReceipt` has one door for its insert and the
duplicate check after it.

**Relay-only nodes (`corsa-node`) have `messageStore = nil`.** Messages are
stored in-memory and relayed, but never persisted to SQLite.

**Transit messages are NOT persisted.** When a full node relays a DM
where neither sender nor recipient is the local identity, `MessageStore` is
not called. The message is stored only in-memory (`s.topics[dm]`) for
gossip/relay purposes, so the local chat history only contains conversations
this node actually participates in. Transit relay state (`relayRetry`,
forward states, receipts) is likewise **in-memory only** — it is NOT written
to disk and does **not** survive a restart (see `docs/protocol/relay.md`
INV-8). A restarted relay re-learns paths and the sender retries end-to-end.

### Receipt write flow

```
storeDeliveryReceipt()
  ├── dedup check (seenReceipts)
  ├── store in-memory receipt (s.receipts[recipient])
  ├── clear pending/outbound/relay state
  ├── messageStore.UpdateDeliveryStatus(ctx, receipt)    ← DB FIRST
  │     └── DesktopClient: chatLog.UpdateStatus()
  │           └── UPDATE messages SET delivery_status=?, updated_at=?
  │                 WHERE <exact ref> AND delivery_status IN (table sources for a receipt)
  └── emitLocalChange()                              ← event AFTER DB
```

**Receipt vocabulary:** a receipt confirms `delivered` or `seen` and nothing
else. `MessageStore.UpdateDeliveryStatus()` refuses any other status before the
write (returns false, logged at `Warn`): `awaiting_key` and `undeliverable` are
this node's own verdicts, and a peer naming one in a receipt would otherwise be
answered "already past it" — recorded — which ends the node's retry for a
message nobody confirmed.

**Critical ordering invariant:** `MessageStore.UpdateDeliveryStatus()` must
complete **before** `emitLocalChange()`. The desktop UI subscribes to local
change events and immediately re-reads the chatlog via `loadConversation()`.
If the event fires before the DB write, the UI sees stale `delivery_status`
(race condition). This matches the ordering in `storeIncomingMessage()`,
where `MessageStore.StoreMessage()` happens before `emitLocalChange()`.

**Failure guard:** if `UpdateDeliveryStatus` returns false (SQLite write
failed — disk full, database closed, corruption — or was never attempted
because the caller's context had already ended), `emitLocalChange()` is
**skipped**. Waking the UI after a failed write would cause it to re-read
stale data, violating the invariant above. A write failure is logged at
`Error` level by `MessageStoreAdapter` so the operator can investigate; a call
refused at the door is a node stopping, not a fault, and is logged at
`Debug`.

### Read flow

Desktop client uses three read strategies depending on context:

| Strategy                        | When                          | What is read                    | Decryption |
|---------------------------------|-------------------------------|---------------------------------|------------|
| `fetch_dm_headers` (via node)   | Every 5s poll                 | ID + sender + recipient + ts (local only) | None       |
| `FetchConversationPreviews()`   | App startup (with retry)      | Last entry per conversation     | 1 msg/peer |
| `FetchConversation()`           | User opens a conversation     | All entries for one peer        | Full       |

```
# Lightweight poll (every 5 seconds) — still goes through node
HandleLocalFrame("fetch_dm_headers")
  └── return message headers from s.topics[dm] — local only (sender/recipient = this node), no body, no disk I/O

# Preview load (on startup with retry + on new message) — DesktopClient reads chatlog directly
FetchConversationPreviews(ctx)
  ├── chatLog.ReadLastEntryPerPeer(ctx)
  │     └── ROW_NUMBER() window per peer, ORDER BY rowid DESC
  ├── chatLog.ListConversations(ctx)
  │     └── returns []ConversationSummary with UnreadCount
  └── decrypt each preview + merge UnreadCount
# Startup: retries up to 3 times (linear backoff 1s, 2s) if chatlog is not ready

# Full conversation load (on demand) — DesktopClient reads chatlog directly
FetchConversation(ctx, peerAddress)
  ├── chatLog.Read(ctx, "dm", peerAddress)
  │     └── SELECT from messages WHERE conversation matches → return []Entry
  └── decrypt via decryptDirectMessagesWithOpener()

# Single preview reload (after new message arrives)
FetchSinglePreview(ctx, peerAddress)
  ├── chatLog.ReadLastEntry(ctx, "dm", peerAddress)
  │     └── SELECT … ORDER BY rowid DESC LIMIT 1
  └── decrypt single preview
```

### Console commands

| Command                                    | Handler              | Description                              |
|--------------------------------------------|----------------------|------------------------------------------|
| `fetch_chatlog [topic] <peer_address>`     | DesktopClient        | Read chat history for a peer (reads chatlog directly) |
| `fetch_chatlog_previews`                   | DesktopClient        | Last message for each conversation (reads chatlog directly) |
| `fetch_dm_headers`                         | node.Service         | Lightweight DM headers (no body, local only — transit filtered out) |
| `fetch_conversations`                      | DesktopClient        | List all conversations with counts (reads chatlog directly) |

> **Refactored handlers:** `fetch_chatlog`, `fetch_chatlog_previews`, and
> `fetch_conversations` were removed from `node.HandleLocalFrame()` after the
> chatlog ownership was moved to `DesktopClient`. Console commands for these
> are now intercepted by `ExecuteConsoleCommand()` and handled directly by
> `DesktopClient` via `chatLog.Read()`, `chatLog.ReadLastEntryPerPeer()`,
> and `chatLog.ListConversations()` — no node frame protocol round-trip needed.
>
> **Context-aware queries:** EVERY `Store` method — readers, writes, delivery
> journals and the recovery transactions — takes a `context.Context` as its
> first argument and uses the `*Context` driver calls, so a caller's deadline
> reaches SQLite. There is no context-free variant of any of them, and
> `storage.Executor` does not offer one: two APIs for the same query with
> different cancellation is how a deadline gets lost. Desktop `Fetch*` methods
> pass the caller's `ctx` through.
>
> Two places have no caller context to pass and supply their own:
> `DMRouter.opContext()` hands UI actions and ebus handlers the router's
> lifetime context, so a shutdown aborts them; `MessageStoreAdapter` uses
> Background for the delivery-outbox and journal callbacks
> (`DeliveryOutbox`, `DeliveryEmissionJournal`, `DeliveryFailureJournal`,
> `SeenAckJournal`), which carry no context yet, and those writes are
> protected by the shutdown order joining the node before the database closes
> rather than by cancellation. `node.MessageStore` itself is not among them: it
> takes the caller's context (see "Whose context the store runs under").

### Config

| Environment Variable  | Config Field          | Default   | Description                  |
|-----------------------|-----------------------|-----------|------------------------------|
| `CORSA_CHATLOG_DIR`   | `Node.ChatLogDir`     | the data directory ([privacy.md](privacy.md#where-corsa-keeps-its-data); `.corsa` under `go test`) | Directory for chatlog files (auto-created if missing) |

### Deduplication

Messages are deduplicated by the full primary key
`(topic, id, sender, recipient)`. `AppendReportNew` uses an explicit conflict
target for that key; invalid enum values return `ErrInvalidEntry`, rather than
being mistaken for an already stored message. Legacy `Append` retains its
separate compatibility behavior. In-memory message state also uses the full
reference, so another author or recipient may reuse a wire ID independently.

### Conversation listing

`ListConversations()` queries the messages table, groups by conversation peer,
and returns results sorted with unread conversations first, then by most recent
message. The unread count is computed as `SUM(CASE WHEN sender != self AND
recipient = self AND delivery_status != 'seen' THEN 1 ELSE 0 END)`.

### Memory optimization

The desktop client minimizes memory usage by following these principles:

1. **No bulk DM decryption in poll loop** — `ProbeNode()` fetches only lightweight
   `DMHeaders` (no message bodies) every 5 seconds.
2. **Previews loaded once** — on startup via `initializeFromDB()`, one message
   per conversation is decrypted for the sidebar; updated incrementally when new
   messages arrive via `updateSidebarFromEvent()`.
3. **Deduplicated preview refresh** — when new headers arrive via repair path,
   `refreshPreviewForPeer()` is called once per unique peer, not once per message.
4. **Conversation loaded on demand** — full chat history is read from disk and
   decrypted only when the user switches to a specific peer.
5. **Only active conversation in memory** — switching to another peer replaces
   the previous conversation data via `ConversationCache.Load()`.
6. **Transit messages excluded from chatlog** — DMs relayed through a full node
   (where neither party is local) are only stored in-memory for gossip; they are
   never persisted to disk — transit relay state is in-memory only and does not
   survive a restart (see `docs/protocol/relay.md` INV-8).
7. **Transit DMs filtered from `fetch_dm_headers`** — the poll loop returns only
   headers where the local node is sender or recipient; `seenMessageIDs` map
   records only local headers to avoid unbounded memory growth from transit traffic.

---

## Русский

### Текущая идентичность сообщения

Миграция 0009 меняет локальную идентичность на `(topic, id, sender, recipient)`.
Один ID не является глобальным ключом сообщения. Точные API передают все четыре
поля; старые операции только с ID отказывают при неоднозначном локальном выборе.
Привязка журналов, обработка дубликатов и границы обновления/отката описаны в
[исправлении локальной идентичности S6](operations/s6-local-message-identity.md).
Примеры схемы и `INSERT OR IGNORE` ниже описывают прежние миграции; текущий
каталог миграций и приведённые здесь правила идентичности имеют приоритет.

### Обзор

Пакет `chatlog` обеспечивает хранение сообщений в SQLite базе данных.
Desktop-клиент **не** хранит все чаты в памяти. Сообщения записываются
в SQLite БД по мере поступления и читаются обратно по запросу, когда
пользователь переключается на диалог. В памяти хранятся только легковесные
метаданные (заголовки сообщений и превью) для боковой панели.

### Модульная многослойная архитектура

См. [dm_router.md](dm_router.md) для полной документации трёхуровневой архитектуры
(Network → DMRouter → UI), защиты конкурентного доступа и справочника публичного API.

### Диаграмма архитектуры

```mermaid
flowchart TB
    subgraph MEMORY["Память (runtime)"]
        TOPICS["s.topics[dm]\n(буфер для gossip/relay)"]
        SEEN["s.seen map\n(ID для дедупликации)"]
        HEADERS["DMHeaders\n(id, sender, recipient, ts)\nбез тела — легковесно"]
        PEERS["peers map\n(RouterPeerState для каждого peer)\nPreview + Unread count"]
        CACHE["ConversationCache\n(только активный чат)\nрасшифровывается по запросу"]
    end

    subgraph SVC["Сервисный слой (DesktopClient)"]
        CHATLOG["chatlog.Store\n(реализует node.MessageStore)"]
    end

    subgraph DISK["Диск (.corsa/)"]
        DB["chatlog-<identity_short>-<port>.db\n(SQLite, WAL режим)"]
    end

    TOPICS -->|"MessageStore.StoreMessage()\nтолько если isLocalMessage()"| CHATLOG
    CHATLOG -->|"chatLog.Append()"| DB
    DB -->|"chatLog.Read()\n(по запросу)"| CACHE
    DB -->|"ReadLastEntryPerPeer()\n(при запуске)"| PEERS
    TOPICS -->|"fetch_dm_headers\n(каждые 5с, без тела)"| HEADERS
```

*Диаграмма 1 — Архитектура chatlog*

### Что где хранится

```mermaid
flowchart LR
    subgraph MEM["В памяти"]
        direction TB
        M1["DMHeaders — легковесные\nid + sender + recipient + ts\nдля отслеживания непрочитанных"]
        M2["peers map — RouterPeerState\nдля каждого peer: Preview + Unread\nдля боковой панели"]
        M3["ConversationCache —\nполные расшифрованные сообщения\nтолько для активного peer"]
        M4["topics[dm] — зашифрованные\nконверты для gossip/relay\n(уровень ноды)"]
    end

    subgraph DSK["На диске"]
        direction TB
        D1["Chatlog (SQLite)\nsealed envelopes\nодна БД на identity+port"]
        D2["Входящие ЛС:\nхранятся как есть"]
        D3["Исходящие ЛС:\nsealed envelope с\nsender-readable частью"]
    end

    MEM -->|"MessageStore.StoreMessage()\nтолько локальные сообщения"| D1
    D1 -->|"чтение по запросу\n(DesktopClient читает напрямую)"| MEM
```

*Диаграмма 2 — Место хранения сообщений в памяти и на диске*

### Flow поступления сообщения

```mermaid
sequenceDiagram
    participant NET as Сетевой peer
    participant NODE as Локальная нода
    participant SVC as DesktopClient<br/>(MessageStore)
    participant LOG as Chatlog (SQLite)
    participant UI as Desktop UI

    NET->>NODE: relay DM (зашифрованный конверт)
    NODE->>NODE: валидация timestamp
    NODE->>NODE: проверка подписи ed25519
    NODE->>NODE: проверка дедупликации (s.seen)
    NODE->>NODE: запись в s.topics[dm]
    alt локальное сообщение (sender или recipient — эта нода)
        NODE->>SVC: MessageStore.StoreMessage(ctx, envelope, isOutgoing)
        SVC->>LOG: chatLog.AppendReportNew(entry)
        Note over LOG: INSERT OR IGNORE в таблицу messages<br/>sealed envelope хранится как есть<br/>без доп. шифрования
        alt новое сообщение (RowsAffected > 0)
            SVC-->>NODE: true
            NODE-->>UI: LocalChangeEvent(new_message, ciphertext)
            NODE->>NODE: push подписчикам DM
            UI->>UI: если совпадает с активным разговором:
            UI->>UI:   DecryptIncomingMessage(event)
            Note over UI: сначала trusted contacts,<br/>затем fallback на network contacts
            UI->>UI:   cache.AppendMessage (мгновенно)
            Note over UI: расшифровка одного сообщения,<br/>НЕ полное перечитывание разговора
        else дубликат (уже есть в chatlog)
            SVC-->>NODE: false
            Note over NODE: LocalChangeEvent не эмиттится<br/>нет звука, нет инкремента непрочитанных
        end
    else транзитное сообщение (ни одна сторона — не эта нода)
        Note over NODE: НЕ записывается в chatlog<br/>(MessageStore не вызывается)
        alt forward-once выключен (по умолчанию)
            NODE->>NODE: append в s.topics + взвод relayRetry (один коммит)
        else CORSA_TRANSIT_FORWARD_ONCE
            Note over NODE: не сохраняется, записи relayRetry нет
        end
        NODE->>NODE: gossip другим peers
    end
```

*Диаграмма 3 — Последовательность поступления и обработки сообщения*

### Flow отправки сообщения

```mermaid
sequenceDiagram
    participant UI as Desktop UI
    participant SVC as DesktopClient<br/>(MessageStore)
    participant NODE as Локальная нода
    participant LOG as Chatlog (SQLite)

    UI->>SVC: SendDirectMessage(peer, body)
    SVC->>SVC: шифрование: EncryptForParticipants()
    Note over SVC: создаёт sealed envelope<br/>с recipient-part + sender-part<br/>оба зашифрованы, ed25519 подписан
    SVC->>NODE: send_message(dm, envelope)
    NODE->>NODE: валидация + запись в s.topics[dm]
    NODE->>SVC: MessageStore.StoreMessage(envelope, true)
    SVC->>LOG: chatLog.Append(entry)
    Note over LOG: body = base64(sealed envelope)<br/>отправитель может расшифровать свои<br/>сообщения через sender-part
    SVC-->>UI: возврат *DirectMessage (plaintext)
    UI->>UI: cache.AppendMessage (мгновенное обновление UI)
    NODE-->>UI: LocalChangeEvent (new_message)
    Note over UI: идемпотентно: уже в кеше
    NODE->>NODE: gossip к peers
```

*Диаграмма 4 — Flow отправки сообщения и шифрования*

### Flow загрузки диалога (по запросу)

```mermaid
sequenceDiagram
    participant UI as Desktop Window
    participant SVC as DesktopClient
    participant LOG as Chatlog (SQLite)

    UI->>UI: пользователь нажимает на peer в боковой панели
    UI->>SVC: FetchConversation(peerAddress)
    SVC->>LOG: chatLog.Read("dm", peerAddress)
    Note over LOG: SELECT из таблицы messages<br/>WHERE диалог совпадает с peer<br/>ORDER BY rowid ASC<br/>(порядок прибытия — см. «Какая строка ПОСЛЕДНЯЯ»)
    LOG-->>SVC: []Entry
    SVC->>SVC: получение trusted contacts
    SVC->>SVC: decryptDirectMessagesWithOpener()
    Note over SVC: расшифровка каждого sealed envelope<br/>используя локальный ключ identity
    SVC-->>UI: []DirectMessage (расшифрованные)
    UI->>UI: отображение диалога
    Note over UI: только ЭТОТ диалог<br/>в памяти, остальные — нет
```

*Диаграмма 5 — Загрузка полного диалога по требованию*

### Flow загрузки превью (при запуске)

```mermaid
sequenceDiagram
    participant UI as Desktop Window
    participant SVC as DesktopClient
    participant LOG as Chatlog (SQLite)

    UI->>SVC: FetchConversationPreviews()
    SVC->>LOG: ReadLastEntryPerPeer()
    Note over LOG: ROW_NUMBER() оконная функция<br/>по peer, ORDER BY rowid DESC<br/>(последняя ПРИБЫВШАЯ строка, а не наибольший штамп)
    LOG-->>SVC: map[peer]→Entry
    SVC->>LOG: ListConversations()
    LOG-->>SVC: []ConversationSummary (с UnreadCount)
    SVC->>SVC: расшифровка превью + merge UnreadCount
    Note over SVC: только 1 сообщение на peer<br/>= минимальная работа дешифрации
    SVC-->>UI: []ConversationPreview (с UnreadCount)
    alt успех
        UI->>UI: seedPreviews(): заполнение peers map (RouterPeerState для каждого peer)
        UI->>UI: установка Preview + Unread в RouterPeerState
        UI->>UI: продвижение unread peers в peerOrder
        UI->>UI: авто-выбор первого peer, loadConversation()
    else ошибка или пусто (chatlog ещё не готов)
        UI->>UI: возврат (тикер repair подхватит позже)
    end
```

*Диаграмма 6 — Загрузка превью диалогов при запуске*

### Именование БД

У chatlog нет собственного файла БД. Это один из repositories внутри общей базы
состояния ноды, которую `internal/core/storage` открывает один раз в
composition root — см. [storage.md](storage.md).

По умолчанию эта база — по-прежнему исторический файл chatlog в директории
данных (платформенный каталог из [privacy.md](privacy.md#где-corsa-хранит-данные),
настраивается через `CORSA_CHATLOG_DIR`; под `go test` это `.corsa` в рабочем
каталоге пакета, поэтому каждый тест, запускающий ноду, задаёт ей собственный
`t.TempDir()`):

```
chatlog-<identity_short>-<port>.db
```

- `identity_short` — первые 8 символов адреса identity ноды (40-символьный hex SHA256 fingerprint)
- `port` — TCP порт (тот же суффикс, что для identity, trust, queue и peers файлов)

Эта схема гарантирует:
- Разные identity на одной машине не пересекаются
- Разные инстансы ноды на разных портах не пересекаются

Имя файла больше не определяет, какие таблицы в нём допустимы, а
`CORSA_STATE_DB_PATH` переопределяет расположение полностью. От открытия чужого
файла защищает записанная внутри базы identity владельца — полный адрес, а не
восьмисимвольный префикс.

### Схема БД

Таблицы chatlog создаются общим каталогом миграций
(`internal/core/storage/migrations`), а не этим пакетом: в chatlog нет DDL
вообще. Ниже приведена справочная копия из миграций `0002`–`0006` — источник
истины именно каталог, и изменение схемы делается новой миграцией там.

Основная таблица — `messages`, с CHECK-ограничениями для enum-полей:

```sql
CREATE TABLE IF NOT EXISTS messages (
    id              TEXT PRIMARY KEY,
    topic           TEXT NOT NULL DEFAULT 'dm' CHECK(topic IN ('dm','global')),
    sender          TEXT NOT NULL,
    recipient       TEXT NOT NULL,
    body            TEXT NOT NULL,
    flag            TEXT NOT NULL DEFAULT '' CHECK(flag IN ('','immutable','sender-delete','any-delete','auto-delete-ttl')),
    delivery_status TEXT NOT NULL DEFAULT 'sent' CHECK(delivery_status IN ('sent','delivered','seen','awaiting_key','undeliverable')),
    ttl_seconds     INTEGER NOT NULL DEFAULT 0,
    metadata        TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL DEFAULT ''
);
```

Индексы:
- `idx_messages_peer` — `(topic, sender, recipient, created_at)` для запросов диалогов
- `idx_messages_status` — `(recipient, delivery_status)` для подсчёта непрочитанных
- `idx_messages_created` — `(created_at DESC)` для запросов последних сообщений
- `idx_messages_ttl` — частичный индекс `(flag, created_at) WHERE flag = 'auto-delete-ttl'` для запросов истечения TTL

Рядом с `messages` тот же каталог создаёт журналы доставки (`seen_ack`,
`delivery_failed`), таблицы decrypt-recovery (`decrypt_recovery_jobs`,
`peer_established`, `decrypt_recovery_cycles`, `decrypt_resend_intents`) и
таблицу delete-intent-ов (`message_delete_intents`, миграция `0005`):

```sql
CREATE TABLE IF NOT EXISTS message_delete_intents (
    message_id      TEXT PRIMARY KEY,
    peer            TEXT NOT NULL,
    created_at      TEXT NOT NULL,
    next_attempt_at TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    held            INTEGER NOT NULL DEFAULT 0,
    owed            INTEGER NOT NULL DEFAULT 1,
    refuse_until    TEXT NOT NULL DEFAULT ''
);
```

Одна строка — это одно ЗАДАНИЕ: этого пира ещё нужно попросить удалить это
сообщение.

- **`owed`** — пира ещё нужно попросить. В строках, которые пишет этот
  билд, всегда 1; столбец и читающие его фильтры сохранены потому, что
  откат на старый бинарь всё ещё может записать строки с `owed = 0`, и
  принимать их за работу нельзя.
- **`refuse_until`** — рудимент, всегда пуст. Раньше здесь лежало
  «игнорировать повторную доставку этого id до такого-то момента», из-за
  чего строка переживала запрос и превращалась в долговечную запись о том,
  что здесь удалили сообщение. Миграция `0007_conversation_delete` его очистила; чем повторная
  доставка отклоняется теперь — см. §«Повторная доставка после удаления» в
  `docs/dm-commands.md`.

Строка уходит в тот момент, когда пир ответил. На её место не приходит
ничего — в этом и контракт: удаление не оставляет записи о себе, поэтому
назвать удалённый id может только ещё не законченная работа.

`held` говорит, ПОЧЕМУ строка не наступила, если не наступила. Причина
ровно одна: `HoldPeerAbsent` — пира вообще нельзя было спросить, и
возвращение пира подтягивает строку вперёд. Ноль — не парковка: строка
наступила либо ждёт backoff после реально ушедшей попытки, а сброс
backoff-а спрашивал бы пира, транспорт которого переподключается каждые
несколько секунд, по разу на хендшейк.

Парковки «ещё не классифицировано» намеренно нет. Очистка читает
`never_emitted` с той самой строки, которую удаляет, внутри той же
транзакции, поэтому запрос по сообщению, которого у пира быть не может,
не пишется вообще. Припаркованный был бы приватным правилом с
приделанным таймаутом: любое зависание дольше таймаута его отправляет.

Очистка всей переписки пишет ОДНУ строку другого ВИДА. Она не называет
сообщений — `message_id` равен NULL, а `kind` равен `conversation`, —
потому что идентификаторы треда как раз и есть то, чего такой запрос нести
не должен: часть из них могла не дойти до пира, а сам запрос обязан
пережить строки, из которых родился. Таблица, планировщик, темп, парковка
и бюджет отказа у неё общие с поштучными запросами; различаются только
команда, которую она отправляет, и то, что получатель применяет её, не
проверяя авторство. См. [dm-commands.md](dm-commands.md) §«Очистка чата».

### Поля записи

Таблица `messages` содержит колонки, которые соответствуют полям `chatlog.Entry`,
плюс две внутренние колонки (`topic`, `updated_at`), которые не экспонируются
через структуру `Entry` и протокольные фреймы.

| Колонка           | Тип    | В `Entry`?  | Описание                                                      |
|-------------------|--------|:-----------:|---------------------------------------------------------------|
| `id`              | string | да          | UUID сообщения (первичный ключ, дедуп через INSERT OR IGNORE) |
| `topic`           | string | **нет**     | `dm` или `global` (CHECK ограничение). Параметр запроса — вызывающий код всегда передаёт его явно в `Read()`, `Append()` и т.д. |
| `sender`          | string | да          | Адрес отправителя (40-символьный hex)                         |
| `recipient`       | string | да          | Адрес получателя или `*` для broadcast                        |
| `body`            | string | да          | Тело сообщения (sealed envelope для DM, plaintext для global) |
| `flag`            | string | да          | Флаг сообщения (CHECK ограничение, см. ниже)                  |
| `delivery_status` | `domain.DeliveryStatus` | да | `sent`, `delivered`, `seen`, `awaiting_key` или `undeliverable` (CHECK ограничение, расширено миграцией `0010`) |
| `ttl_seconds`     | int    | да          | Время жизни для авто-удаления в секундах (0 = без TTL)        |
| `metadata`        | string | да          | Произвольный JSON для будущей расширяемости (пустая строка = нет данных) |
| `created_at`      | string | да          | Временная метка RFC3339Nano                                   |
| `updated_at`      | string | **нет**     | Временная метка RFC3339Nano, устанавливаемая `UpdateStatus()`. Внутренняя бухгалтерия — не читается обратно через `Entry` или протокольные фреймы. |

#### Доменные типы в API Store

Все экспортируемые методы `chatlog.Store` используют типизированные параметры
из пакета `domain` вместо сырых строк. Это обеспечивает компайл-тайм
разграничение между peer identity, message ID и другими строковыми значениями:

- **`domain.PeerIdentity`** — для параметров `selfAddress`, `peerAddress`, `identity` (40-символьный Ed25519 hex fingerprint).
- **`domain.MessageID`** — для параметров `messageID`, `id` (строка UUID v4).
- **`domain.PeerIdentity`** — это и параметр самого конструктора: `NewStore(db storage.Executor, identity domain.PeerIdentity)` принимает identity владельца и общую state-базу; параметра `listenAddress` нет, и store больше не открывает собственный файл.

Каждый метод принимает `context.Context` первым аргументом: они доходят до
SQLite через общую state-базу, и отмена обязана ехать вместе с вызовом.
Сигнатуры методов:

- `Append(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) error`
- `AppendReportNew(ctx context.Context, topic string, selfAddress domain.PeerIdentity, entry Entry) (bool, error)`
- `Read(ctx context.Context, topic string, peerAddress domain.PeerIdentity) ([]Entry, error)` — весь тред в порядке ПРИБЫТИЯ, каждая запись несёт свой номер в `Entry.RowID`
- `ReadLast(ctx context.Context, topic string, peerAddress domain.PeerIdentity, n int) ([]Entry, error)` — n самых свежих по прибытию, старые первыми, с номерами
- `ReadLastEntry(ctx context.Context, topic string, peerAddress domain.PeerIdentity) (*Entry, error)` — ПОСЛЕДНЯЯ ПРИБЫВШАЯ строка, её порядковый номер приходит в `Entry.RowID`
- `MessageSeq(ctx context.Context, messageID domain.MessageID) (int64, bool, error)` — куда сообщение легло в локальном порядке прибытия и держит ли хранилище его вообще; сайдбар спрашивает это про сообщение, о котором узнал из живого потока событий, где такого номера нет
- `UpdateStatus(ctx context.Context, topic string, peerAddress domain.PeerIdentity, messageID domain.MessageID, status domain.DeliveryStatus) (bool, error)`
- `HasEntryID(ctx context.Context, topic string, peerAddress domain.PeerIdentity, id domain.MessageID) bool`
- `HasEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) bool`
- `LookupEntryInConversation(ctx context.Context, peerAddress domain.PeerIdentity, id domain.MessageID) (bool, error)`
- `DeleteByID(ctx context.Context, messageID domain.MessageID) (bool, error)`
- `DeleteByPeer(ctx context.Context, identity domain.PeerIdentity) (int64, error)`

#### Жизненный цикл статуса

```
Исходящий DM:  sent → delivered → seen
Входящий DM:        delivered → seen   (начинает с delivered, пропускает sent)
```

- **sent** — исходящее сообщение создано этой нодой (устанавливается при `chatLog.Append` когда sender = self). Входящие сообщения **никогда** не имеют этот статус, т.к. они уже доставлены к моменту сохранения.
- **delivered** — сообщение доставлено до адресата.
  - *Исходящие:* получен delivery receipt от ноды получателя (переход из `sent`).
  - *Входящие:* устанавливается сразу при `chatLog.Append` — если локальная нода сохраняет сообщение, оно уже доставлено нам. Это **начальный** статус для всех входящих DM.
- **seen** — получатель открыл диалог с этим сообщением
- **awaiting_key** — исходящее слоёное сообщение, запечатанное локально и
  ожидающее, пока станет известен ключ слоя получателя. Рождается
  never_emitted и не на проводе, ноде не передаётся и исключено из повторной
  доставки и из затравки ожидаемых receipt-ов.
- **undeliverable** — терминальный статус исходящего сообщения. Причина
  (`domain.UndeliverableReason`) хранится в metadata как
  `undeliverable_reason`: `layer_rejected`, `unreadable_by_recipient`,
  `pending_open_failed`, `no_signed_receipt`, `recipient_refused_dm` или
  `file_missing` (удержанный анонс файла, чьего файла к приходу ключа уже не
  было). Исходящая строка в `delivered` или `seen`, о которой получатель позже
  сообщил, что не может её прочесть, сохраняет статус и получает
  `unreadable_reported: true` в metadata (`NoteUnreadableAfterConfirmation`):
  конечный статус поверх подтверждения не ставится никогда.

Как может меняться статус, задаёт одна таблица —
`domain.DeliveryTransitionAllowed` (`internal/core/domain/delivery_transition.go`),
а не ранг. Каждая строка называет операцию, которой переход разрешён:

| Из | В | Операция | Метод chatlog |
|---|---|---|---|
| `awaiting_key` | `sent` | замена ожидающей строки | `ReplaceAwaitingKey` |
| `awaiting_key` | `undeliverable(pending_open_failed \| recipient_refused_dm \| file_missing)` | вердикт | `MarkUndeliverable` |
| `sent` | `delivered`, `seen` | receipt | `UpdateStatusRef` |
| `delivered` | `seen` | receipt | `UpdateStatusRef` |
| `sent` | `undeliverable(layer_rejected \| unreadable_by_recipient \| no_signed_receipt)` | вердикт | `MarkUndeliverable`, `MarkLayeredSentUndeliverable` |
| `undeliverable(no_signed_receipt)` | `delivered` | поздний подписанный receipt | `RestoreDeliveredFromNoSignedReceipt` |

Больше ничего не движется. Receipt не трогает ожидающую и терминальную
строку и не ставит ни один из этих статусов; подтверждённое сообщение никогда
не становится undeliverable. Каждая запись — один условный `UPDATE`, чей
`WHERE` перечисляет исходные состояния таблицы, поэтому два писателя,
гонящиеся за одной строкой, не могут оба преуспеть.

```mermaid
stateDiagram-v2
    [*] --> awaiting_key : AppendAwaitingKey
    [*] --> sent : Append (исходящее)
    [*] --> delivered : Append (входящее)
    awaiting_key --> sent : ReplaceAwaitingKey
    awaiting_key --> undeliverable : pending_open_failed / recipient_refused_dm / file_missing
    sent --> delivered : receipt
    sent --> seen : receipt
    delivered --> seen : receipt
    sent --> undeliverable : layer_rejected / unreadable_by_recipient / no_signed_receipt
    undeliverable --> delivered : поздний подписанный receipt (только no_signed_receipt)
```

*Диаграмма 7a — Переходы статуса доставки со слоёной доставкой (миграция 0010)*

Слоёные методы `chatlog.Store` (`internal/core/chatlog/layered_delivery.go`):

- `AppendAwaitingKey(ctx, entry) (bool, error)` — вставляет ожидающую строку
  с `never_emitted` и `on_wire:false` той же записью, сохраняя metadata
  вызывающего (снимок решения, `pending_decision`). Обычные `Append`/`AppendReportNew` оба новых
  статуса отвергают: legacy `Append` молча отбрасывает такую запись, как раньше
  это делал его `OR IGNORE` при старом CHECK; `AppendReportNew` возвращает
  `ErrInvalidEntry`.
- `ReplaceAwaitingKey(ctx, ref, body, policy) (AwaitingKeyReplacement, error)`
  — кладёт запечатанный конверт в ожидающую строку на месте (тот же rowid, то
  же место в диалоге; `never_emitted` и снимок остаются) и переводит её в
  `sent`. Никогда не вставляет: удалённая или уже заменённая строка —
  `AwaitingKeyRowGone`, и отправлять по ней ничего нельзя.
- `AwaitingKeyOutgoing(ctx) ([]Entry, error)` — ожидающие строки этой
  identity в порядке rowid, для пробуждения при старте.
- `AwaitingKeyOutgoingTo(ctx, recipient) ([]Entry, error)` — очередь одного
  получателя, разбираемая с головы: его ожидающие строки по `created_at`
  (время, когда каждая встала в очередь, UTC с точностью до секунды), а в
  пределах одной секунды — по rowid. Путь отправки не даёт времени обычного
  сообщения опуститься ниже последнего в очереди, а переотправке
  восстановления даёт время её оригинала, поэтому переотправка встаёт на место
  оригинала впереди сообщений, набранных позже.
- `MarkUndeliverable(ctx, ref, from, reason) (bool, error)` — одно сообщение;
  переход, который таблица запрещает, возвращает
  `domain.ErrDeliveryTransitionRefused` до любой записи.
- `MarkLayeredSentUndeliverable(ctx, recipient, reason) ([]domain.MessageRef, error)`
  — все `sent`-строки слоёного профиля (`receipt_signature_policy =
  layered_strict`) одному получателю, одним `UPDATE … RETURNING`; классические
  и подтверждённые строки не трогаются.
- `RestoreDeliveredFromNoSignedReceipt(ctx, ref) (bool, error)` — единственный
  выход из терминального статуса; причина уходит из metadata вместе со статусом.
- `NoteUnreadableAfterConfirmation(ctx, ref) (bool, error)` — отмечает строку в
  `delivered`/`seen` как `unreadable_reported`; статус не меняется, и true
  возвращает только вызов, записавший отметку (читает её
  `UnreadableReportedFromMetadata`).
- `RecordUnsignedDelivered(ctx, ref, at) (UnsignedDeliveredOutcome, error)` —
  считает неподписанный delivered receipt для `sent`-строки слоёного профиля в
  metadata (`unsigned_delivered_count`, `unsigned_delivered_first_at`,
  `unsigned_delivered_last_at`). Receipt в пределах десяти минут от
  предыдущего засчитанного не считается; предел достигнут при трёх
  засчитанных И 24 часах с первого (`domain.UnsignedDeliveredTally`). Момент —
  параметр, поэтому для решения хранилище часов не читает.

`UndeliveredOutgoing` читает только `sent`-строки, поэтому ни один из новых
статусов не повторяется. `SentMessageRefs` исключает `awaiting_key` и
`undeliverable`, кроме `undeliverable(no_signed_receipt)`: поздний подписанный
receipt для него обязан приниматься и после рестарта.

Как ими пользуется хранилище узла (`service.MessageStoreAdapter`):

- `StoreMessage` с `node.StoreModeOwnReplacement` вызывает `ReplaceAwaitingKey`
  и ничего больше: на `AwaitingKeyRowGone` отвечает `node.StoreDiscarded`, и
  узел после этого ничего не помечает, не держит, не отправляет и не
  объявляет. Два других режима дописывают строку, как раньше.
- `RecordUnsignedDelivered` (node.MessageStore) считает через одноимённый
  метод; на `UnsignedDeliveredLimitReached` вызывает
  `MarkUndeliverable(ref, sent, no_signed_receipt)` и отвечает «завершено»,
  только если эта запись сдвинула строку. Две записи — не одна транзакция:
  подсчёт, чьё завершение не удалось, остаётся, и завершает следующая квитанция.
- `UpdateDeliveryStatus` сначала пробует обычный `UpdateStatusRef`; если он
  ничего не изменил, а квитанция подписана и подтверждает сообщение этой
  идентичности, вызывает `RestoreDeliveredFromNoSignedReceipt`, а подписанную
  `seen` затем доводит до `seen`.

См. [protocol/layered-encryption.md](protocol/layered-encryption.md) §20.

Desktop-представление применяет ту же таблицу (`receiptViewStep`,
`internal/core/service/delivery_view_status.go`): неизвестный ему статус — не
дно лестницы: receipt его не заменяет и им не заменяется, — а перезагрузка
никогда не даёт устаревшему или неизвестному живому статусу затереть
ожидающий или терминальный.

#### Жизненный цикл статуса: детальный flow с SQL-операциями

```mermaid
stateDiagram-v2
    [*] --> sent : Исходящий DM\nMessageStore.StoreMessage()\n⤷ chatLog.Append()\n⤷ INSERT OR IGNORE … delivery_status='sent'
    [*] --> delivered : Входящий DM\nMessageStore.StoreMessage()\n⤷ chatLog.Append()\n⤷ INSERT OR IGNORE … delivery_status='delivered'

    sent --> delivered : получен delivery receipt\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='delivered'\n  WHERE delivery_status IN ('sent')
    delivered --> seen : получен seen receipt / открыт диалог\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='seen'\n  WHERE delivery_status IN ('sent','delivered')
    sent --> seen : seen receipt (минуя delivered)\nMessageStore.UpdateDeliveryStatus()\n⤷ chatLog.UpdateStatus()\n⤷ UPDATE … SET delivery_status='seen'\n  WHERE delivery_status IN ('sent','delivered')
```

*Диаграмма 7 — Жизненный цикл статуса доставки сообщения*

| Переход | Триггер | Путь в коде | SQL |
|---|---|---|---|
| `[new]` → `sent` | Пользователь отправляет DM | `DesktopClient.SendDirectMessage()` → `storeIncomingMessage()` → `MessageStore.StoreMessage()` → `chatLog.Append()` | `INSERT OR IGNORE INTO messages (..., delivery_status) VALUES (..., 'sent')` |
| `[new]` → `delivered` | Поступает входящий DM | `storeIncomingMessage()` → `MessageStore.StoreMessage()` → `chatLog.Append()` | `INSERT OR IGNORE INTO messages (..., delivery_status) VALUES (..., 'delivered')` |
| `sent` → `delivered` | Delivery receipt от получателя | `storeDeliveryReceipt()` → `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` | `UPDATE messages SET delivery_status='delivered', updated_at=? WHERE id=? AND delivery_status IN ('sent')` |
| `delivered` → `seen` | Seen receipt / пользователь открыл диалог | `storeDeliveryReceipt()` → `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` | `UPDATE messages SET delivery_status='seen', updated_at=? WHERE id=? AND delivery_status IN ('sent','delivered')` |
| `seen` → `delivered` | Запоздавший receipt (отклоняется) | `MessageStore.UpdateDeliveryStatus()` → `chatLog.UpdateStatus()` — WHERE не совпадает | `UPDATE … WHERE delivery_status IN ('sent','delivered')` → 0 затронутых строк |

**Ссылки на код:**

- `chatLog.Append()` — `internal/core/chatlog/chatlog.go` (`Store.Append`)
- `chatLog.UpdateStatus()` — `internal/core/chatlog/chatlog.go` (`Store.UpdateStatus`, защищён таблицей переходов: `WHERE` перечисляет состояния, из которых receipt может перевести строку в новый статус)
- `storeIncomingMessage()` — `internal/core/node/service.go` (вызывает `MessageStore.StoreMessage()` для локальных сообщений; устанавливает флаг `isOutgoing` для обработчика)
- `storeDeliveryReceipt()` — `internal/core/node/service.go` (вызывает `MessageStore.UpdateDeliveryStatus()` перед генерацией `LocalChangeEvent`)
- `SendDirectMessage()` — `internal/core/service/desktop.go` (шифрует через `EncryptForParticipants`, отправляет ноде)
- `handleEvent()` → `onReceiptUpdate()` — `internal/core/service/dm_router.go` (обновляет статус в кеше; перечитывает из SQLite если сообщение отсутствует)

Переходы статуса **монотонны** — статус может только продвигаться вперёд
(sent → delivered → seen). `UpdateStatus()` это обеспечивает: попытка
регрессии (напр. seen → delivered от запоздавшего receipt) тихо игнорируется.
Это предотвращает повреждение сохранённого статуса дублирующими или
неупорядоченными сетевыми событиями.

Статус — **источник истины** после рестарта. Desktop-клиент читает
`delivery_status` из SQLite через `ChatEntryFrame.DeliveryStatus` и использует
его как базовое значение. In-memory delivery receipts (из `fetch_delivery_receipts`)
накладываются поверх, но только если продвигают статус дальше. Это гарантирует,
что статусы (delivered/seen) переживают рестарт ноды без зависимости от
волатильных runtime-данных.

Непрочитанные — входящие DM со статусом `delivery_status != 'seen'`.

При запуске `DMRouter.initializeFromDB()` восстанавливает состояние боковой
панели из chatlog:

- **Peers в боковой панели**: все peers из chatlog добавляются в map `peers`
  (записи `RouterPeerState`), чтобы они появились в sidebar даже если peer
  не в trusted/network contacts.
- **Unread badges**: `UnseenIncomingIDs()` возвращает ID непрочитанных
  входящих DM по каждому peer-у, и роутер держит их множеством, размер
  которого и есть бейдж. Именно ID, а не счёт: база опережает поток событий —
  одно сообщение приходит из обоих источников, — а повторное добавление id
  ничего не меняет. Peers с непрочитанными продвигаются в начало `peerOrder`.
- **Какая строка ПОСЛЕДНЯЯ и в каком порядке читается тред**: `Read()`,
  `ReadLast()`, `ReadLastEntry()`, `ReadLastEntryPerPeer()` и
  `ListConversations()` отвечают на это по `rowid` — локальному счётчику
  вставки, — а не по `created_at`. В колонке лежит то, что напечатал
  ОТПРАВИТЕЛЬ, а нода принимает сообщение с датой до десяти минут вперёд и
  сколь угодно далеко назад, поэтому наибольший штамп — не последнее
  сообщение: у peer'а с отстающими часами ответ оказывается ниже нашей
  реплики, отправленной до него, и сайдбар продолжает показывать наше
  сообщение, пока бейдж считает их. Текстовый порядок тоже не равен
  временному — это задокументировано ниже, у `LastIncomingAtPerPeer`.
  `rowid` — это порядок, в котором ЭТОТ узел узнал о строках. Переиспользование
  после удаления не переворачивает порядок ОСТАВШИХСЯ строк: SQLite выдаёт
  `max(rowid)+1`, поэтому переиспользованное значение достаётся только строке,
  вставленной позже всех оставшихся. Но это значит, что удалённая строка и её
  замена могут делить один номер, поэтому за пределами хранилища равные
  последовательности нельзя считать доказательством, что это одно и то же
  сообщение; роутер различает их своей эпохой удалений.

  Тред раньше был исключением и читался в порядке `created_at` — на том
  основании, что диалог показывают как хронологию, которую проставили его
  авторы. Это не выживает при собеседнике с отстающими часами: пользователь
  отправляет сообщение, через секунду приходит ответ, датированный минутой
  раньше, и он рисуется ВЫШЕ сообщения, на которое отвечает. Вдобавок два
  порядка расходились между собой — сообщение, пришедшее в ОТКРЫТЫЙ диалог,
  размещается живым потоком, по прибытию, а любая перезагрузка перечитывала
  его по штампу, — и одна и та же переписка выглядела одним образом до того,
  как что-то её перечитало, и другим после. Теперь обе поверхности отвечают
  по прибытию. Цена названа, а не спрятана: сообщение, доставленное сильно
  позже написания, встаёт в КОНЕЦ треда со своей старой датой, вместо того
  чтобы вклиниться в середину, где пользователь не заметил бы, что оно вообще
  пришло. Показываемое время по-прежнему авторское — изменилась позиция, а не
  заявление. Чего порядок прибытия НЕ даёт — согласия между двумя концами:
  каждый узел упорядочивает по тому, что видел, поэтому встречные сообщения
  могут стоять на двух экранах по-разному; закрыть это можно только причинной
  ссылкой в самом сообщении, то есть изменением протокола — отдельной
  задачей.
- **Свидетельство last-online**: `LastIncomingAtPerPeer()` возвращает по
  каждому диалогу время создания самого свежего сообщения, написанного
  собеседником. Sidebar тратит это как самую слабую форму «последний раз
  онлайн» — сообщение мог написать только работающий узел, — поэтому запрос
  исключает наши строки: исходящее сообщение ничего не говорит о получателе.
  Диалог без входящих сообщений отсутствует в map, а не присутствует с нулевым
  временем. Обе формы принимают `now` и отвергают строки с датой позже него —
  created_at печатает нода ОТПРАВИТЕЛЯ, — причём отказ от строки не означает
  отказа от диалога: честное сообщение за поддельной будущей датой остаётся
  ответом. Победитель выбирается в Go, а не в SQL, потому что для этой колонки
  ни один SQL-порядок не надёжен: текстовый порядок не равен временному («…00Z»
  сортируется выше более позднего «…00.5Z», а смещение зоны сдвигает момент на
  часы, пока цифры сохраняют печатный порядок), а `julianday` — float, который
  схлопывает timestamps внутри одной микросекунды, оставляя выбор за tie-break
  по `rowid`, то есть за порядком вставки, который при приходе не по порядку
  тоже не является временным. Скан остаётся внутри `idx_messages_peer`,
  покрывающего все читаемые колонки. Результат живёт в памяти как
  `RouterPeerState.LastIncomingAt` и намеренно не сохраняется: он выведен из
  этих же строк, поэтому durable-копия была бы вторым значением, которое надо
  согласовывать с первым, а упорядочивание её писателей требует версии,
  которой строчка в сайдбаре не оправдывает. Пересчёт стоит одного этого скана
  на запуск. `LastIncomingAtFor()` — форма для одного диалога,
  используемая на пути удаления, где удалённая строка законно уводит значение
  в памяти назад; это один неупорядоченный проход по строкам диалога, потому
  что `ORDER BY julianday(created_at)` — сортировка по функции от колонки, и
  она стоит temp b-tree по тем же строкам, чтения которых должна была
  избежать.
- **Состояние прочитанности для headers и для пути удаления**:
  `StoredMessageStatuses()` возвращает `delivery_status` всех переданных id,
  которые база держит; отсутствующий id — тот, которого у неё нет вовсе. Один
  запрос отвечает обоим вызывающим и про один и тот же момент. Путь headers
  (`repairUnreadFromHeaders`) узнаёт о сообщениях из in-memory топика ноды, а
  тот статуса не несёт, поэтому header не может сказать, прочитал ли
  пользователь сообщение — и на первом синке после запуска это важно: desktop,
  подключившийся к долгоживущей ноде, получает назад все сообщения прошлой
  сессии. Он гасит ровно те id, которые база называет `seen`, а про остальные
  решает сам, так что ждать успеха другого чтения ему не нужно. Путь удаления
  задаёт тому же запросу обратный вопрос: id, которого в ответе нет, — не
  «прочитан», а «ещё не записан», и бейдж сохраняет.
- **Авто-выбор**: первый peer в `peerOrder` авто-выбирается как `activePeer`
  (с `peerClicked = false`), и его диалог загружается через `loadConversation()`.

`initializeFromDB()` выполняется один раз в стартовой горутине с retry
(до 3 попыток с линейным backoff: 1с, 2с). Если все попытки неудачны,
sidebar остаётся пустым, а 5-секундный тикер через `repairUnreadFromHeaders()`
подхватывает данные для новых входящих сообщений по мере поступления DMHeaders.
Исторические read-only диалоги без новых headers не восстановятся до рестарта.

#### Флаги сообщений

| Флаг               | Описание                                               |
|--------------------|--------------------------------------------------------|
| `` (пусто)         | По умолчанию — нет особого поведения                   |
| `immutable`        | Никто не может удалить сообщение                       |
| `sender-delete`    | Только отправитель может удалить                       |
| `any-delete`       | Любой участник может удалить                           |
| `auto-delete-ttl`  | Сообщение удаляется автоматически после `ttl_seconds`  |

Столбец `flag` имеет CHECK ограничение, допускающее только эти значения.

### Удаление сообщений

Два метода удаления:

- **`DeleteByID(messageID domain.MessageID)`** — удаляет одно сообщение по первичному ключу вместе со всеми per-message следами под тем же id: строками журналов `seen_ack` и `delivery_failed` (миграция 0003), resend-intent-ами, ключёванными на него (миграция 0004), и его реакциями (миграция 0006). Эти строки — долговечная запись о том, что сообщение с таким id существовало и как прошла доставка, поэтому оставлять их — значит сохранять ровно ту метаинформацию, ради которой удаляли. Про id, которому эти следы принадлежали, не записывается ничего: строка «реакции с этим id отклоняются» пережила бы удаление и тем самым его зафиксировала. Per-PEER состояние (`decrypt_recovery_jobs`, `peer_established`, `decrypt_recovery_cycles`) описывает переписку, а не сообщение, и не трогается. Всё это коммитится одной транзакцией, поэтому строка не может пережить свои журнальные записи и наоборот. Возвращает true, если строка сообщения найдена.
- **`DeleteByPeer(identity)`** — очистка всей переписки: её сообщения, их журнальные строки, ожидающие delete intent-ы этого пира и все реакции этой беседы, одной транзакцией. Реакции удаляются по `scope`, а не через join с `messages`, и это самая интересная половина: у реакции, пришедшей раньше своего сообщения, строки для join-а нет вовсе, и достать её можно только по scope. Intent-ы уходят, потому что их id — последние строки, называющие стёртую переписку; цена в том, что запланированные ранее удаления у пира отменяются.
- **`CheckpointWAL()`** — сворачивает write-ahead log обратно в файл и усекает его. `secure_delete` (см. [storage.md](storage.md)) перезаписывает освобождённую страницу, но в режиме WAL сама эта перезапись — тоже фрейм лога, и исходные байты живут в `-wal` до чекпойнта. Best-effort: busy — это не провал удаления. Вызывается после коммита каждого удаления — своего, выполненного по просьбе пира и TTL-свипа.
- **`DeleteExpired()`** — удаляет все auto-delete-ttl сообщения, время жизни которых истекло. Сначала ЧИТАЕТ их id, затем удаляет каждое тем же путём, что и `DeleteByID`, всё одной транзакцией:
  ```sql
  SELECT id FROM messages
  WHERE flag = 'auto-delete-ttl'
    AND ttl_seconds > 0
    AND datetime(created_at) < datetime('now', '-' || ttl_seconds || ' seconds')
  ```
  Частичный индекс `idx_messages_ttl` делает это чтение эффективным даже на больших таблицах.

  По одному id, а не одним массовым `DELETE`, и это именно замысел, а не неэффективность: сообщение — это никогда не только его строка. Его журналы, resend-intent-ы и реакции — то же сообщение, увиденное из других таблиц, каскадного внешнего ключа здесь нет, а массовое удаление оставило бы реакцию, сообщения которой больше не существует, — её и рисует UI, и бесконечно отправляет переанонс, потому что оба читают реакции без join с `messages`. Чтение и удаление в ОДНОЙ транзакции не дают истечению произойти наполовину.

  > **Статус: пока не подключено.** Метод `DeleteExpired()` реализован в
  > `chatlog.Store`, но ни один runtime-путь его не вызывает. Сейчас нода
  > чистит только in-memory `s.topics`; persisted сообщения с
  > `auto-delete-ttl` переживают рестарты и продолжают появляться в
  > `FetchConversation()` / превью. Периодическая очистка SQLite будет
  > добавлена в следующем релизе.

#### Delete intents

Удаление собственного сообщения убирает строку сразу — достижим
получатель или нет: копия того, что пользователь попросил уничтожить, не
должна оставаться на диске. Вместо неё остаётся INTENT попросить пира
удалить свою копию — в `message_delete_intents` (`delete_intents.go`):

- **`DeleteWithIntent(intent)`** — основная точка входа: удаляет
  сообщение и записывает intent в ОДНОЙ транзакции. Раздельные коммиты
  оставляют окно, в котором локальная копия уничтожена, а попросить пира
  уже некому. Пока intent не закрыт, он же отклоняет повторную доставку
  того же конверта — отдельной строки для этого не пишется.
- **`DeleteByID(id)`** — тот же коммит без intent, для удаления, которое
  пиру ничего не должно.
- **`DeleteMessages(ids)`** — пачка в ОДНОЙ транзакции с
  отчётом, какие id реально были. Получатель очистки переписки удаляет
  тред именно так: коммит на строку означал fsync на сообщение — на
  порядок дороже стороны отправителя за ту же работу. Пачка «всё или
  ничего», поэтому вызывающий может повторить (удаление идемпотентно)
  или перейти на построчный режим, чтобы изолировать сбойную строку.
- **`OwedDeleteIntentMessageIDs()`** — id незакрытых удалений; читается
  один раз на старте в набор отказов роутера в памяти.
- **`NoteDeleteIntent(intent)`** — записывает или перевзводит intent сам
  по себе (нужно recovery-пути, где удалять нечего). Повторная выдача
  берёт новый срок и новый счётчик попыток, но сохраняет исходный
  `CreatedAt`, от которого отсчитывается дедлайн отказа, — поэтому
  повторные клики не делают неотвеченный запрос бессмертным. Пир при
  конфликте не переписывается: id сообщения принадлежит одной переписке,
  и перенаправление ожидающего удаления на другого — единственное, что
  из ошибки вызывающего следовать не должно.
- **`DueDeleteIntents(now, limit)`** — свип планировщика: наступившие
  intent-ы, старейшие первыми, не больше `limit` (неположительный limit
  возвращает пусто, поэтому безлимитный свип нельзя получить случайно).
- **`DeleteIntentByID(messageID)`** — проверка входящего ack против пира,
  которому запрос действительно адресовался.
- **`RecordDeleteIntentAttempt(messageID, nextAttemptAt)`** — списывает
  одну отправку и двигает срок. No-op, если ack уже снял intent.
- **`HoldDeleteIntent(messageID, until)`** — паркует intent (ставит
  `held`) БЕЗ списания попытки: для пира, который не может ответить, или
  уже исчерпавшего свою долю свипа. Именно это не даёт backlog-у одного
  отсутствующего контакта заблокировать очередь.
- **`ReviveDeleteIntentsForPeer(peer, now)`** — снимает парковку с
  ПРИПАРКОВАННЫХ intent-ов пира, когда он вернулся, чтобы запрос ушёл на
  ближайшем тике, а не в конце интервала парковки. Строки, ждущие
  честный backoff, не трогаются.
- **`DropDeleteIntent(messageID)`** — терминальное удаление, идемпотентно.
- **`DropDeleteIntentsForPeer(peer)`** — используется, когда история пира
  уходит целиком; см. `DeleteByPeer`.
- **`DeleteIntentCountsByPeer()`** — число «N ждут удаления у
  собеседника» для заголовка переписки.

В строке нет ни тела, ни отправителя, ни исходной метки времени — только
адресация, нужная запросу. Именно поэтому это отдельная таблица, а не
затёртая строка сообщения: та оставила бы надгробие прямо в переписке для
всякого, кто откроет базу. Жизненный цикл и политика retry —
в [dm-commands.md](dm-commands.md) §«Плановое удаление».

Очистка всей переписки идёт через ту же таблицу:

- **`DeleteConversationWithIntent(peer, scope, intent)`** —
  удаляет каждую удаляемую строку треда и их per-message журнальные следы,
  ставит отказ по каждому забранному id и пишет ОДИН запрос про переписку —
  ОДНОЙ транзакцией. Immutable-строки остаются: этот флаг — обещание,
  которое жест очистки не отменяет. Возвращает id, которые действительно
  удалены, чтобы вызывающий выполнил то, чего база не умеет: cleanup
  file-transfer и вытеснение из UI. «Всё или ничего» намеренно: очистка,
  которая не смогла записать долг пира, обязана оставить тред на месте, а
  не стереть его, не запланировав никого, кто спросит. ПУСТОЙ scope всё
  равно пишет запрос: тред, уже опустошённый здесь, — ровно тот случай,
  ради которого запрос не называет id.
- **`DeleteConversationForPeerRequest(peer, scope, requestID)`** сохраняет
  отпечаток входящего запроса в `applied_conversation_deletes` (миграция
  0012). Единственный столбец содержит уникальный 32-байтный отпечаток
  запроса и обоих участников. Та же транзакция удаляет выбранные строки.
  Повтор сохраняет переписку. Встречный запрос не создаётся. См.
  [повторы и восстановление](dm-commands.md#как-получатель-распознаёт-повтор).
- **`ConversationCandidateIDs(peer)`** — тот же набор строк, прочитанный
  отдельно. Вызывающий помечает эти id ДО того, как их заберёт транзакция
  (внутри транзакции нет момента, в который на них можно среагировать), и
  очистка удаляет ровно прочитанный набор: второе чтение внутри транзакции
  уничтожило бы строки, которых никто не пометил и о которых никто не
  спросит пира.

### Столбец metadata

Миграция `0006` добавляет таблицу реакций. Одна строка — один ФАКТ: «этот актор
поставил (или снял) этот эмодзи на этом сообщении, и это его N-е решение»; счёт
под сообщением — свёртка по строкам, а не число в колонке:

```sql
CREATE TABLE IF NOT EXISTS message_reactions (
    scope         TEXT    NOT NULL,   -- беседа: пара identity сейчас, group id потом
    message_id    TEXT    NOT NULL,
    actor         TEXT    NOT NULL,   -- 40-hex identity автора факта
    emoji         TEXT    NOT NULL,
    op            INTEGER NOT NULL,   -- 0 cleared (НАДГРОБИЕ), 1 set
    clock         INTEGER NOT NULL,   -- собственный монотонный счётчик АКТОРА
    pending       INTEGER NOT NULL DEFAULT 0,
    first_seen_at TEXT    NOT NULL,   -- не двигается; от него меряется TTL придержанных
    updated_at    TEXT    NOT NULL,
    PRIMARY KEY (message_id, actor, emoji)
);
```

Четыре вещи, не очевидные из колонок:

- у ключа ровно ОДИН писатель — сам актор, и это обеспечивает подписанный
  конверт на приёме. Поэтому слияние — это «если `incoming.clock > local.clock`»,
  и никакой обычной машинерии разрешения конфликтов не нужно;
- `op = 0` — надгробие, а не отсутствие. Удаление строки на «снял» оставило бы
  задержавшийся дубль «поставил» без того, с чем сравнивать, и реакция
  вернулась бы;
- `pending = 1` — факт, пришедший РАНЬШЕ своего сообщения: раньше он
  освобождался, когда сообщение приходило, и выметался, если не приходило.
  **Больше туда никто не пишет**, а миграция `0007_conversation_delete` удалила
  такие строки. Строка называет сообщение, которого у узла нет, — а именно так
  отсюда выглядит УДАЛЁННОЕ пользователем сообщение, и предложения возвращали
  его id на диск каждый час заново. Факт о сообщении, которого здесь нет, теперь
  отбрасывается, а периодическое перепредложение автора применит его, когда
  сообщение придёт (`service/reaction_control.go`). Столбец и индексы остаются:
  применённые факты читаются по `pending = 0`, а откат на старый билд должен
  найти форму, обещанную его журналом;
- стирание беседы удаляет ОСИРОТЕВШИЕ реакции этого scope — те, для которых в
  беседе не осталось сообщения, — а не достаёт их через строки сообщений, а
  TTL-сметка удаляет каждое истёкшее сообщение тем же путём, что и удаление,
  инициированное пользователем. Причина одна: реакция достижима из строки
  сообщения не во всех значимых случаях — у придержанного факта строки сообщения
  нет вовсе, — а каскадного внешнего ключа здесь нет. Сообщение, которое стирание
  СОХРАНЯЕТ (immutable), сохраняет и свои реакции: стереть их не удержится —
  пир предложит факт заново, сообщение на месте, и чип вернётся;
- ПРИМЕНЁННЫЙ факт не пишется, если его сообщения нет в `messages`, и проверка
  живёт условием самого upsert, а не вопросом вызывающего перед записью. Вопрос
  перед записью — это check-then-act: удаление одного сообщения, попавшее между
  вопросом и записью, сначала стирает реакции, а потом запись создаёт строку
  заново — для сообщения, которого больше нет, и до неё потом не дотягивается ни
  один путь удаления. ПРИДЕРЖАННЫЙ факт из-под этого правила выведен: ждать
  сообщение, которого ещё нет, — его прямое назначение;
- `first_seen_at` и `updated_at` — два времени на два вопроса. Sweep меряет
  первое, потому что второе обновляется каждой записью, а когда писать — решает
  ОТПРАВИТЕЛЬ.

Её индексы отвечают четырём читателям: `(scope, message_id)` — вид беседы,
`(pending, actor, first_seen_at)` — sweep и потолок на актора, `(actor, clock)` —
следующее значение счётчика локального пользователя и
`(actor, scope, pending, updated_at DESC, message_id DESC, emoji DESC)` —
переанонс, который ходит по таймеру на каждую беседу и иначе сканировал бы все
факты пользователя и сортировал результат во временном B-дереве. Колонки
тайбрейка убирают сортировку целиком: пагинации нужен ТОТАЛЬНЫЙ порядок, а
очевидный тайбрейк `rowid` в индекс не кладётся.

Та же миграция добавляла вторую, куда более скромную таблицу
`reaction_refusals` — идентификаторы сообщений, реакции на которые узел не
принимает, потому что сообщения здесь нет и оно не пришло. **Она выведена из
употребления.** Миграция `0007_conversation_delete` её опустошает, и больше в неё никто не пишет.

Она закрывала цикл: автор реакции предлагает удерживаемые факты столько,
сколько их держит, поэтому предложение по удалённому сообщению зависало,
через час его забирала сметка, и следующее предложение возвращало его снова —
и так бесконечно. Постоянная запись об id этот цикл заканчивала — и была при
этом постоянной записью на этом диске о том, что в этой беседе что-то удалили,
живущей заметно дольше самого удаления. Это ровно тот след, которого удаление
оставлять не должно, поэтому цикл принят как плата: предложения невидимо висят,
ограничены потолками на актора, вычищаются тем же таймером и прекращаются,
когда отправитель перестаёт их слать.

Сама таблица оставлена на месте пустой, чтобы откат на билд между миграциями
0006 и 0007 нашёл схему, о наличии которой говорит его собственный журнал.

Как повторяется удаление и почему список удалённых id не хранится — в
`docs/dm-commands.md` §«Повторная доставка после удаления».


Столбец `metadata` хранит произвольный JSON для полей, у которых нет собственной
колонки. Это обеспечивает совместимость вперёд — новые свойства сообщений можно
хранить без миграций схемы. Примеры будущих метаданных:

- `{"edited": true, "edit_at": "2026-..."}` — история редактирования
- `{"reactions": {"👍": 2}}` — реакции на сообщения

Пустая строка означает отсутствие дополнительных данных.

**`never_emitted`** — единственная отметка, которую пишет туда путь доставки.
Узел держит в памяти, уходил ли исходящий конверт на провод, и от ответа
зависит удаление: без запроса к собеседнику можно снять только сообщение,
которое ДОКАЗУЕМО не уходило, потому что запрос — это и есть способ, которым
он узнал бы про id, которого никогда не видел. Память умирает вместе с
процессом, и отметка переносит ответ через перезапуск.

Хранится она нарочно как отрицание. Отсутствие значит «уходило», и потому
каждая строка, написанная до появления отметки, — как и любая обычная
отправка, где сообщение уходит в момент записи, — верна, не неся вообще
ничего: общий путь не платит записью. Отметка ставится только тогда, когда
отправку ПРИДЕРЖАЛИ из-за недоступности получателя, и снимается, когда
сообщение всё-таки уходит. Снятие обязано лечь на диск ДО записи фрейма, а
сама отметка может лечь после придержания, которое описывает: две ошибки не
равны — потерянная отметка стоит собеседнику одного нерезолвимого id, а
устаревшая стоит пользователю неотправленного запроса на удаление.

Из этой асимметрии следуют два правила в других местах. Фрейм НЕ пишется,
если снятие не удалось: отправить всё равно — значит положить сообщение
собеседнику, пока диск утверждает, что оно не уходило, а после перезапуска
именно это утверждение заставит удаление обойти его стороной; сообщение
остаётся у движка ретраев, и следующий тик пробует обе половины заново. И
очистка переписки читает отметку внутри собственной транзакции, а не
спрашивает узел после: строка, которую она вот-вот уничтожит, — последнее,
что ещё держит ответ, — но только пока доставки этого треда у узла
ЗАМОРОЖЕНЫ, — а заморозку теперь берут перед чтением и очистка
переписки, и удаление одного сообщения. Отметка говорит о том, что было верно в момент записи; без
заморозки сообщение успевает уйти между чтением и удалением, поэтому
очистка, которой не удалось заморозить, не классифицирует вовсе и
спрашивает про всё. См. dm-commands.md §«Массовая очистка».

**Ключи политики квитанций.** Строка `dm` фиксирует, что обязаны нести её
квитанции доставки; запись делается один раз при сохранении строки — и у
автора, и у получателя — и читается без открытия тела
(`Store.ReceiptSignaturePolicy`, `chatlog.ReceiptSignaturePolicyFromMetadata`):

| Политика (`domain.ReceiptSignaturePolicy`) | Что пишется в metadata |
| --- | --- |
| `unsigned` | ничего |
| `negotiated` | `"negotiated_signed_receipts":true` |
| `strict` | `"signed_receipt_required":true` |
| `layered_strict` | `"negotiated_signed_receipts":true,"receipt_signature_policy":"layered_strict"` |

`receipt_signature_policy` называет политику, которую два старых булевых ключа
выразить не могут, и при наличии побеждает. Многослойная строка несёт и
`negotiated_signed_receipts`, поэтому сборка, не знающая нового ключа, после
отката всё равно требует для неё подписанной квитанции. Строки без нового ключа
читаются ровно как раньше: `negotiated_signed_receipts` → `negotiated`,
`signed_receipt_required` → `strict`, ни одного → `unsigned`; тело с префиксом
`dm-v2` — `strict` независимо от metadata, отсутствующая строка — `unsigned`.
Сборка, не знающая нового ключа, читает многослойную строку как `negotiated`:
после отката она по-прежнему отвергает неподписанную квитанцию, пришедшую через
relay, но принимает её по доказанной прямой сессии со старой сборкой — то
послабление, которое `layered_strict` запрещает.

Адаптер сохраняет ровно ту политику, с которой узел принял конверт
(`storedReceiptSignature`); конверт `dm-v1` без политики или со значением, не
являющимся политикой, не сохраняется как `unsigned`: писатель metadata его
отвергает, запись откладывается, и сообщение остаётся у отправителя. Строка
outbox, metadata политики которой не разбирается, восстанавливается без
политики; узел заменяет её тем, что даёт чтение самого конверта, а иначе
считает самой строгой. См. [protocol/layered-encryption.md](protocol/layered-encryption.md) §15.

**Исход открытия слоя.** Строка `dm`, помеченная нечитаемой
(`decrypt_failed`), фиксирует, что читатель, на котором она не открылась,
узнал о внешнем слое, под ключом `layer_open_outcome`
(`domain.LayerOpenOutcome` текстом) в той же записи, что и флаг
(`MarkDecryptFailed`), поэтому уведомление `decrypt_failed` копирует его, а не
восстанавливает. Живой помеченной строке, которую старая сборка пометила без
ключа, его дописывает следующий читатель, на котором она не открылась;
сохранённый исход никогда не перезаписывается, а дописывание не считается
новой пометкой. Строка без ключа читается как «исход не сохранён»
(`chatlog.LayerOpenOutcomeFromMetadata`), а не как исход по умолчанию:
уведомление для неё строится, только если её конверт сам показывает исход
(классический конверт, когда ключ отправителя известен), иначе оно ей не
положено. См.
[protocol/layered-encryption.md](protocol/layered-encryption.md) §16.

**Отметка своей отправки.** Исходящая строка `dm` после отправки записывает
то, что знала только отправка (`NoteOwnSend`, один `json_set`; пустая отметка
ничего не пишет): `classic_reason` (`domain.ClassicSendReason` текстом), если
сообщение ушло без постквантового слоя, и `"layer_key_conflict":true`, если
оно запечатано под пином контакта с конфликтом ключа. Ждущая (`awaiting_key`)
строка, которую автор решил отправить без слоя, несёт
`"send_without_layer":true` (`MarkSendWithoutLayer`: одно обновление по
названным id, только строки `awaiting_key` от себя этому получателю); её
читает выгрузка очереди. Каждый ключ читает своя функция
(`OwnSendNoteFromMetadata`, `SendWithoutLayerFromMetadata`), которая отвергает
незнакомое значение, а не читает его как отсутствие. См.
[protocol/layered-encryption.md](protocol/layered-encryption.md) §21.

**Архитектурное решение по `reply_to`:** цепочки ответов реализованы через
поле `ReplyTo` внутри `PlainMessage`, которое полностью шифруется в AES-GCM
конверте. Relay-сервер и локальный chatlog SQLite никогда не видят это значение
в открытом виде. UI извлекает `reply_to` после расшифровки. Это осознанное
решение в пользу приватности — граф ответов не наблюдаем без ключа расшифровки,
даже при прямом доступе к файлу SQLite. `reply_to` НЕ дублируется в столбец
`metadata`.

**Санитизация на стороне получателя:** оба пути — загрузка из chatlog
(`decryptDirectMessagesWithOpener`) и обработка live-события (`DecryptIncomingMessage`) —
проверяют, что расшифрованный `reply_to` ссылается на ID сообщения, существующего
в той же DM-беседе. Если указанный ID отсутствует — будь то из-за злонамеренного
отправителя, создавшего кросс-тредовую ссылку, или из-за удалённого/просроченного
сообщения — поле `ReplyTo` молча очищается. Это поддерживает инвариант: `reply_to`
всегда разрешается внутри того же треда, и UI никогда не встретит битые ссылки
на цитаты.

Очищается при УСТАНОВЛЕННОМ отсутствии и никогда — при неудавшемся поиске. Их
различает `LookupEntryInConversation`: форма с одним `bool` возвращала false и
для отменённого контекста, и для больной базы ровно так же, как для настоящего
промаха, поэтому корректная цитата исчезала, а вызывающий получал
отредактированные сообщения как успешное чтение. Путь перезагрузки истории
теперь возвращает ошибку — история не правится молча, — а путь live-события,
который строит одно сообщение и не имеет куда вернуть ошибку, СОХРАНЯЕТ ссылку
и пишет предупреждение в лог. Сохранённую ссылку любой рендерер и так обязан
переживать; потерянная не видна никому.

### Целостность и ошибки старта

Проверка целостности больше не относится к chatlog. `storage.Open` выполняет
`PRAGMA integrity_check` до любой записи, проверяет `application_id` файла и
identity владельца и мигрирует схему до версии, известной этому бинарю. Любая
ошибка останавливает запуск.

Прежнее поведение — переименовать повреждённый файл в `*.corrupt` и продолжить
с пустой историей — убрано намеренно. Оно было терпимо, пока в файле лежала
только история чата; теперь в том же файле несколько видов состояния, и тихая
пересборка означала бы тихую потерю данных сразу нескольких подсистем.
Повреждённый файл остаётся нетронутым, восстановление из бэкапа — явная
операция.

Режима «работа без персистенции» тоже нет: repository строится на executor-е,
который уже открыт и мигрирован, поэтому store, молча проглатывающий записи,
существовать не может.

### Корректное завершение (graceful shutdown)

Завершение разделено между сетевым уровнем и сервисным уровнем:

**Сетевой уровень** (`Service.Run()`, при `ctx.Done()`):

1. TCP-листенер закрывается — новые входящие соединения не принимаются.
2. `s.closeAllInboundConns()` принудительно закрывает все отслеживаемые
   входящие TCP-соединения, чтобы горутины `handleConn` разблокировались
   из `ReadString` и завершились.
3. `s.connWg.Wait()` блокируется до завершения всех активных горутин
   `handleConn`. Это гарантирует, что незавершённые вызовы
   `storeIncomingMessage` / `storeDeliveryReceipt` (которые могут вызвать
   `MessageStore`) завершатся до продолжения shutdown.

**Composition root** (`storage.Database.Close()`, вызывается через `defer` в
`app.go` и из `Runtime.Close` в SDK):

4. `Database.Close()` выполняет SQLite WAL checkpoint и освобождает файловые
   дескрипторы. Вызов идемпотентен и обязан быть последним: ни
   `chatlog.Store`, ни `ChatlogGateway` закрыть базу не могут — они ей не
   владеют.

Без шагов 2–3 медленный peer мог бы ещё вызывать `MessageStore` после
закрытия, вызывая ошибки «database is closed» и потенциальную потерю данных.
Без шага 2 `connWg.Wait()` мог бы блокироваться бесконечно, если peer
удерживает соединение открытым (например, персистентная сессия другой ноды).

### Структурированное логирование (zerolog)

Проект использует [`rs/zerolog`](https://github.com/rs/zerolog) для
структурированного логирования. Пакет `crashlog` (`internal/core/crashlog`) —
точка инициализации:

1. **Двойной вывод** — логи идут в stdout (через `zerolog.ConsoleWriter`
   с цветным человекочитаемым форматом) и в `.corsa/corsa.log`. Файл по
   умолчанию использует человекочитаемый console-формат (в отличие от
   stdout, timestamp в файле включает дату); `CORSA_LOG_FORMAT=json` переключает его на сырые JSON
   lines для машинного парсинга. При запуске и затем каждые 24 часа
   приложение проверяет размер файла. Если он достиг 10 МиБ, приложение
   оставляет в нём последние ~200 КиБ (по границе строки). Архивные копии
   не создаются. Старые копии `corsa.log.<timestamp>` удаляются при запуске. Подробности —
   в [debug.md](debug.md).
2. **Логирование старта** — при запуске записывается время старта и путь к
   лог-файлу, что помогает привязать краши к сессиям.
3. **Перехват паник** — при panic стек-трейс записывается в
   `.corsa/crash-<YYYYMMDD-HHMMSS>.log` до завершения процесса.
   Хранится до 10 файлов крэшей; старые автоматически удаляются.
   Перехват работает в три слоя:
   - `defer cleanup()` в `main()` ловит паники в главной горутине.
   - `defer crashlog.DeferRecover()` в горутине desktop UI
     (`Window.Run`) ловит паники из event loop Gio и фонового
     поллинга.
   - `defer crashlog.DeferRecover()` во всех горутинах ноды:
     `bootstrapLoop`, `handleConn`, `runPeerSession`, `readPeerSession`,
     `gossipMessage`, `pushToSubscriberSnapshot`, `pushReceiptToSubscribers`,
     `emitDeliveryReceipt`, `gossipReceipt`, `gossipNotice`,
     `sendMessageToPeer`, `sendNoticeToPeer`, `sendReceiptToPeer`,
     `writePushFrame`, `pushBacklogToSubscriber`. Паники в любой
     горутине ноды создают crash-файлы.
4. **Безопасность горутин** — фоновые горутины обёрнуты в
   `safeHandleEvent()` и `safePollHealth()`, которые ловят паники и логируют
   их через `log.Error()`, не роняя всё приложение.

**Уровни логов:**

| Уровень | Использование                                               |
|---------|-------------------------------------------------------------|
| `Debug` | Попытки роутинга, подписки, подробная трассировка           |
| `Info`  | Штатные операции: подключения, хранение, состояния          |
| `Warn`  | Восстановимые проблемы: отклонён peer, NAT, ретраи         |
| `Error` | Ошибки: персистенции, паники, крэш-отчёты                  |
| `Fatal` | Невосстановимые: выход main() при ошибке старта             |

**Перехват runtime fatal:** `fatal: concurrent map read and map write` в Go —
это не panic, а runtime `fatal` (SIGABRT), который `recover()` не может
перехватить. Для захвата таких ошибок `crashlog.Setup()` перенаправляет stderr
(fd 2) в `.corsa/stderr.log` через `syscall.Dup2` (только Unix) и вызывает
`debug.SetTraceback("all")`, чтобы дамп содержал стеки всех горутин. После
тихого краша проверяйте `.corsa/stderr.log` — там будет сообщение об ошибке
и стек-трейс. Корневое решение — защита mutex'ами (см. «Защита конкурентного
доступа» ниже).

Инициализация выполняется в `main()` обоих бинарников:

```go
import "github.com/rs/zerolog/log"

func main() {
    cleanup := crashlog.Setup()
    defer cleanup()
    log.Info().Msg("corsa-desktop starting")
    // ...
}
```

Примеры структурированных вызовов:
```go
log.Info().Str("topic", msg.Topic).Str("id", msg.ID).Msg("stored message")
log.Error().Err(err).Str("message_id", id).Msg("chatlog update status failed")
log.Warn().Str("address", ip).Int("score", score).Msg("blacklisted peer")
```

Директория логов — каталог данных (совпадает с chatlog: платформенный каталог из [privacy.md](privacy.md#где-corsa-хранит-данные), под `go test` — `.corsa` в рабочем каталоге пакета), учитывает `CORSA_CHATLOG_DIR`.

Уровень логирования по умолчанию — `info`, меняется через переменную окружения
`CORSA_LOG_LEVEL`. Допустимые значения: `trace`, `debug`, `info`, `warn`,
`error`. Используйте `CORSA_LOG_LEVEL=debug` для включения трассировки
маршрутизации/доставки (попытки роутинга, подписчики, ретраи relay).

### Кодирование тела сообщения

```mermaid
flowchart LR
    subgraph INCOMING["Входящее ЛС"]
        I1["Peer отправляет sealed envelope"] --> I2["Нода получает base64 шифротекст"]
        I2 --> I3["chatLog.Append(body как есть)"]
    end

    subgraph OUTGOING["Исходящее ЛС"]
        O1["Desktop шифрует сообщение"] --> O2["Создаёт sealed envelope:\n• recipient-part (ключ Bob)\n• sender-part (свой ключ)"]
        O2 --> O3["Нода сохраняет конверт"]
        O3 --> O4["chatLog.Append(body как есть)"]
    end

    subgraph ONDISK["На диске"]
        D1["body = base64(sealed_envelope)\n\nrecipient-part: зашифрован X25519 получателя\nsender-part: зашифрован X25519 отправителя\nподпись: ed25519 отправителя\n\nНикакого доп. слоя шифрования"]
    end

    I3 --> D1
    O4 --> D1
```

*Диаграмма 8 — Кодирование и сохранение тела сообщения*

- **Входящие ЛС**: хранятся как есть. Body — это base64-encoded sealed envelope,
  который может быть расшифрован только ключом получателя или отправителя через
  `directmsg.DecryptForIdentity()`.
- **Исходящие ЛС**: тот же sealed envelope, который содержит sender-part,
  зашифрованный box-ключом отправителя — поэтому отправитель всегда может расшифровать
  свои сообщения.
- **Global/broadcast**: хранятся как есть (plaintext body).

Никакой дополнительный слой шифрования не применяется. Sealed envelope сам по себе
обеспечивает end-to-end шифрование для ЛС.

### Flow записи

```
storeIncomingMessage()
  ├── валидация timestamp и подписей
  ├── если isLocalMessage() && messageStore != nil:
  │     ├── messageStore.StoreMessage(ctx, envelope, isOutgoing) → StoreResult
  │     │     └── DesktopClient: chatLog.AppendReportNew() → INSERT OR IGNORE
  │     ├── StoreInserted:
  │     │     ├── добавить в s.topics (в памяти)
  │     │     ├── emitLocalChange() → уведомление UI
  │     │     └── delivery receipt + push подписчикам DM
  │     ├── StoreDuplicate:
  │     │     └── пропустить s.topics, event, delivery receipt
  │     │         (закрывает оба пути: event-path и DMHeaders header-path)
  │     └── StoreFailed:
  │           ├── добавить в s.topics (не терять из сети)
  │           └── пропустить event (устаревшие данные)
  ├── если !isLocal или messageStore == nil:
  │     └── добавить в s.topics — кроме control DM и транзитного DM при
  │         CORSA_TRANSIT_FORWARD_ONCE: они пересылаются, но не хранятся;
  │         сохранённый маршрутизируемый транзитный DM получает и запись
  │         relayRetry (armRelayMessageRetryLocked) в том же коммите
  │         deliveryMu → gossipMu, что и append
  └── gossip к peers (если relay, через shouldRouteStoredMessage)
```

Нода делегирует персистентность зарегистрированному обработчику `MessageStore`
(реализован `DesktopClient`). Обработчик вызывает `chatLog.AppendReportNew()`
синхронно и возвращает enum `StoreResult`:

- **`StoreInserted`** — реально новое сообщение (INSERT затронул строки > 0). Добавляется в `s.topics`, UI event эмитится, delivery receipt отправляется.
- **`StoreDuplicate`** — уже есть в chatlog (INSERT OR IGNORE затронул 0 строк). **Не** добавляется в `s.topics`, event пропускается, delivery receipt пропускается. Это надёжный слой дедупликации: `s.seen` эфемерна и не переживает рестарт процесса, но chatlog на диске — источник истины. Исключение дубликатов из `s.topics` также предотвращает попадание в DMHeaders через `fetchDMHeadersFrame()`, что не даёт `repairUnreadFromHeaders()` повторно инкрементить счётчик непрочитанных.
- **`StoreFailed`** — ошибка записи. Добавляется в `s.topics` (сообщение не теряется из сети), но event пропускается. Ошибки логируются `DesktopClient`; сетевое распространение продолжается в любом случае.
- **`StoreDeferred`** — хранилище пока не может решить: отказы по удалённым id нечитаемы, диалог прямо сейчас удаляется, строка не может представить политику квитанций сообщения, либо контекст вызывающего уже закончился к началу вызова (тогда ничего не пишется). **Не** добавляется в `s.topics`, события нет, квитанции нет, фрейм не подтверждается — сообщение остаётся у отправителя, и он повторит попытку. Вызов, остановленный на входе, — всегда deferred и никогда не failed: `StoreFailed` подтверждается отправителю, хотя сообщение живёт только в памяти этой ноды, а именно её shutdown и теряет.

**Под чьим контекстом работает хранилище.** Каждый метод `MessageStore`
принимает `context.Context` первым аргументом. Адаптер проверяет его один раз,
на входе (`beginStoreCall`): уже закончившийся контекст останавливает вызов до
любого чтения или записи. Вызов, прошедший вход, доводится до конца под
`context.WithoutCancel` этого контекста — значения передаются дальше, отмена
и дедлайн нет (таймаут отправки у вызывающего больше не ограничивает запись,
прошедшую вход; её ограничивает `busy_timeout` SQLite — 5 с на оператор), —
потому что каждая запись за входом — один autocommit-оператор или одна
транзакция, а SQLite-драйвер возвращает `ctx.Err()` для оператора, который уже
закоммичен, если отмена пришла во время его выполнения. Отмена посреди вызова
поэтому ничего не предотвращает и могла бы только выдать закоммиченную строку
за «deferred»: клиенту сказали бы, что отправка не удалась, и он отправил бы
дубль, а нода продолжала бы ретраить квитанцию. База переживает каждый вызов:
composition root джойнит ноду до её закрытия.

Одно чтение на пути `StoreMessage` контекст вызывающего не берёт: шлюз отказов
(`refusesDeletedID` → `wipeTombstoneSet.RefusesRef`) перечитывает незагруженный
набор через `Hydrate(context.Background())`. Это перечитывание — слот, общий
для всех вызывающих и забронированный `claimReload` до следующего
`wipeTombstoneReloadFloor`; под контекстом одного вызывающего его отмена
израсходовала бы слот за всех и оставила набор незагруженным — каждый DM
deferred — до следующего слота.

Нода передаёт контекст той работы, которая попросила:

| Вызывающий | Контекст |
|---|---|
| `PublishGlobalMessage`, `OwnDMProvenancePort.Submit` | контекст запроса вызывающего |
| фреймы из mesh (входящие соединения, исходящие сессии, relay) | контекст жизни Service `runCtx` — ни один запрос ими не владеет |
| `HandleLocalFrame` (`send_message`, `import_message`, `send_delivery_receipt`) | `runCtx` — у `HandleLocalFrame` собственного контекста нет |
| фоновые задачи квитанций (`emitDeliveryReceipt`, `resendDeliveryReceipt`, `sendSeenAckVia`), control DM, которые нода пишет сама, reseed seen-журнала в `RegisterDeliveryOutbox` | `runCtx` — они переживают приход или запрос, который их запустил |

`runCtx` отменяется при выходе из `Run`, поэтому вызовы хранилища, НАЧАТЫЕ
после этого, заканчиваются как deferred (`StoreMessage`), как незаписанные
(`UpdateDeliveryStatus` возвращает false) или ошибкой (`ReceiptSignaturePolicy`)
— в каждом случае это ответ, оставляющий факт у peer-а, который может его
повторить, и в каждом случае правдивый, потому что ничего не записано. Вызов,
уже прошедший вход к моменту отмены `runCtx`, доводится до конца и отвечает
тем, что сделала база. Расширения хранилища для dm-v2
(`StoreDirectDMV2ForReceipt`, `StoredDirectDMV2Outgoing`) принимают контекст
так же; у `StoreDirectDMV2ForReceipt` один вход на вставку и следующую за ней
проверку дубля.

**Relay-only ноды (`corsa-node`) имеют `messageStore = nil`.** Сообщения
хранятся в памяти и ретранслируются, но не записываются в SQLite.

**Транзитные сообщения НЕ персистируются.** Когда полная нода пересылает ЛС,
где ни отправитель, ни получатель не являются локальной identity, `MessageStore`
не вызывается. Сообщение хранится только в памяти (`s.topics[dm]`) для
gossip/relay, поэтому локальная история чата содержит только те диалоги, в
которых эта нода реально участвует. Транзитное relay-состояние (`relayRetry`,
forward states, receipts) тоже **только в памяти** — на диск не пишется и
**не** переживает рестарт (см. `docs/protocol/relay.md` INV-8). Перезапущенный
relay переучивает пути, а отправитель ретраит end-to-end.

### Flow записи receipt

```
storeDeliveryReceipt()
  ├── проверка дедупликации (seenReceipts)
  ├── запись receipt в память (s.receipts[recipient])
  ├── очистка pending/outbound/relay state
  ├── messageStore.UpdateDeliveryStatus(ctx, receipt)    ← СНАЧАЛА БД
  │     └── DesktopClient: chatLog.UpdateStatus()
  │           └── UPDATE messages SET delivery_status=?, updated_at=?
  │                 WHERE <точная ссылка> AND delivery_status IN (источники таблицы для receipt)
  └── emitLocalChange()                              ← событие ПОСЛЕ БД
```

**Словарь receipt-а:** receipt подтверждает `delivered` или `seen` и ничего
больше. `MessageStore.UpdateDeliveryStatus()` отвергает любой другой статус до
записи (возвращает false, лог на уровне `Warn`): `awaiting_key` и
`undeliverable` — собственные вердикты этой ноды, и peer, назвавший один из них
в receipt-е, иначе получил бы ответ «уже дальше» — записано, — что завершило бы
повтор доставки сообщения, которое никто не подтвердил.

**Критический инвариант порядка:** `MessageStore.UpdateDeliveryStatus()` должен
завершиться **до** `emitLocalChange()`. Desktop UI подписывается на события
локальных изменений и немедленно перечитывает chatlog через `loadConversation()`.
Если событие отправляется до записи в БД, UI видит устаревший `delivery_status`
(гонка). Этот порядок соответствует `storeIncomingMessage()`, где
`MessageStore.StoreMessage()` происходит до `emitLocalChange()`.

**Защита при ошибке:** если `UpdateDeliveryStatus` вернул false (запись в SQLite
не удалась — диск полон, БД закрыта, повреждение — или даже не начиналась,
потому что контекст вызывающего уже закончился), `emitLocalChange()`
**пропускается**. Пробуждение UI после неудачной записи привело бы к чтению
устаревших данных, нарушая инвариант выше. Ошибка записи логируется
`MessageStoreAdapter` на уровне `Error` для расследования; вызов, остановленный на
входе, — это остановка ноды, а не сбой, и логируется на уровне `Debug`.

### Flow чтения

Стратегии чтения в зависимости от контекста:

| Стратегия                          | Когда                             | Что читается                       | Дешифрация      |
|------------------------------------|-----------------------------------|------------------------------------|-----------------|
| `fetch_dm_headers` (через ноду)    | Каждые 5с (poll)                  | ID + sender + recipient + ts (только локальные) | Нет             |
| `FetchConversationPreviews()`      | При запуске (с retry)             | Последняя запись каждого диалога   | 1 сообщ./peer   |
| `FetchConversation()`              | При открытии диалога              | Все записи для одного peer         | Полная          |

### Консольные команды

| Команда                                    | Обработчик           | Описание                                   |
|--------------------------------------------|----------------------|--------------------------------------------|
| `fetch_chatlog [topic] <peer_address>`     | DesktopClient        | Прочитать историю чата с peer (читает chatlog напрямую) |
| `fetch_chatlog_previews`                   | DesktopClient        | Последнее сообщение для каждого диалога (читает chatlog напрямую) |
| `fetch_dm_headers`                         | node.Service         | Легковесные заголовки DM (без тела, только локальные — транзитные отфильтрованы) |
| `fetch_conversations`                      | DesktopClient        | Список всех диалогов со счётчиками (читает chatlog напрямую) |

> **Рефакторинг обработчиков:** `fetch_chatlog`, `fetch_chatlog_previews` и
> `fetch_conversations` удалены из `node.HandleLocalFrame()` после переноса
> владения chatlog в `DesktopClient`. Консольные команды для них теперь
> перехватываются в `ExecuteConsoleCommand()` и обрабатываются `DesktopClient`
> напрямую через `chatLog.Read()`, `chatLog.ReadLastEntryPerPeer()` и
> `chatLog.ListConversations()` — без round-trip через фреймовый протокол ноды.
>
> **Context-aware запросы:** КАЖДЫЙ метод `Store` — чтения, записи, журналы
> доставки и recovery-транзакции — принимает `context.Context` первым
> аргументом и использует `*Context`-вызовы драйвера, поэтому дедлайн
> вызывающего доходит до SQLite. Безконтекстного варианта нет ни у одного из
> них, и `storage.Executor` его не предоставляет: два API для одного запроса с
> разной отменой — это способ потерять дедлайн. Desktop `Fetch*` методы
> пробрасывают `ctx` вызывающего.
>
> Двум местам контекст брать неоткуда, и они дают свой:
> `DMRouter.opContext()` отдаёт UI-действиям и ebus-обработчикам контекст
> жизни роутера, чтобы shutdown их прерывал; `MessageStoreAdapter` использует
> Background для колбэков outbox-а доставки и журналов (`DeliveryOutbox`,
> `DeliveryEmissionJournal`, `DeliveryFailureJournal`, `SeenAckJournal`),
> которые контекста пока не несут, а эти записи защищены порядком остановки —
> нода джойнится до закрытия базы, — а не отменой. Сам `node.MessageStore` к
> ним не относится: он принимает контекст вызывающего (см. «Под чьим
> контекстом работает хранилище»).

### Конфигурация

| Переменная окружения  | Поле конфига         | По умолчанию | Описание                    |
|-----------------------|----------------------|--------------|-----------------------------|
| `CORSA_CHATLOG_DIR`   | `Node.ChatLogDir`    | каталог данных ([privacy.md](privacy.md#где-corsa-хранит-данные); `.corsa` под `go test`) | Директория для chatlog файлов (создаётся автоматически) |

### Дедупликация

Сообщения дедуплицируются по полному первичному ключу
`(topic, id, sender, recipient)`. `AppendReportNew` задаёт явную цель конфликта
для этого ключа; недопустимые enum возвращают `ErrInvalidEntry`, а не считаются
уже сохранённым сообщением. Старый `Append` сохраняет отдельное поведение
совместимости. Состояние сообщений в памяти тоже использует полную ссылку,
поэтому другой автор или получатель может независимо использовать тот же wire ID.

### Список диалогов

`ListConversations()` выполняет запрос к таблице messages, группирует по собеседнику
и возвращает результаты: сначала диалоги с непрочитанными, затем по времени последнего
сообщения. Количество непрочитанных вычисляется как `SUM(CASE WHEN sender != self AND
recipient = self AND delivery_status != 'seen' THEN 1 ELSE 0 END)`.

### Оптимизация памяти

Desktop-клиент минимизирует использование памяти, следуя этим принципам:

1. **Нет массовой расшифровки DM в цикле опроса** — `ProbeNode()` получает только
   легковесные `DMHeaders` (без тел сообщений) каждые 5 секунд.
2. **Превью загружаются один раз** — при запуске через `initializeFromDB()`,
   расшифровывается по одному сообщению на диалог для боковой панели;
   обновляется инкрементально через `updateSidebarFromEvent()`.
3. **Дедупликация обновления превью** — при получении новых заголовков через repair-путь
   `refreshPreviewForPeer()` вызывается один раз на уникального собеседника, а не
   на каждое сообщение.
4. **Диалог загружается по запросу** — полная история читается с диска и расшифровывается
   только когда пользователь переключается на конкретного собеседника.
5. **Только активный диалог в памяти** — переключение на другого собеседника заменяет
   предыдущие данные диалога через `ConversationCache.Load()`.
6. **Транзитные сообщения исключены из chatlog** — ЛС, пересылаемые через полную ноду
   (где ни одна из сторон не является локальной), хранятся только в памяти для gossip;
   на диск они не пишутся — транзитное relay-состояние только в памяти и не
   переживает рестарт (см. `docs/protocol/relay.md` INV-8).
7. **Транзитные DM отфильтрованы из `fetch_dm_headers`** — цикл опроса возвращает только
   заголовки, где локальная нода является отправителем или получателем; карта `seenMessageIDs`
   записывает только локальные заголовки, чтобы избежать неограниченного роста памяти от
   транзитного трафика.
