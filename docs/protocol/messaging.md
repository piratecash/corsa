# Messaging Protocol

## Overview

The messaging system supports two topics: direct messages (`dm`) and global broadcasts (`global`). Direct messages are cryptographically signed; global broadcasts carry unsigned sender claims. Messages are deduplicated and support various deletion flags. Direct messages use TTL for expiry and require sender pubkey to be known (boxkey-binding is verified when available); global messages skip DM-specific validation and are treated as broadcasts.

### PlainMessage extensions

The encrypted DM body (`PlainMessage`) may carry optional `command` and `command_data` fields (`json:",omitempty"`). When `command` is set, the message is a protocol command rather than a regular text message. Two command families are defined:

- **Data DMs** — `file_announce`. These persist in chatlog and surface as visible chat rows. See [file_transfer.md](file_transfer.md). The `body` field remains required; for `file_announce` it contains either the user's description text or the sentinel `"[file]"` when no description is provided.

- **Control DMs** — `message_delete`, `message_delete_ack`. These do NOT persist in chatlog and never surface as a visible row; they're routed through a dedicated control wire path (`dm-control` topic) so a deletion request never appears as a "[delete]" message in the sender's own chat. The `body` field is empty for control DMs. See [`docs/dm-commands.md`](../dm-commands.md) for the full pessimistic-delete contract: outgoing-delete senders keep their local row alive until the recipient's `message_delete_ack` confirms, while incoming-delete recipients run the local-only synchronous removal without dispatching anything over the wire.

File transfer operations other than the announce use a separate protocol frame (`FileCommandFrame`) routed through `file_router`. See [file_transfer.md](file_transfer.md) for the full specification.

### Расширения PlainMessage

Зашифрованное тело DM (`PlainMessage`) может содержать необязательные поля `command` и `command_data` (`json:",omitempty"`). Когда `command` установлен, сообщение является протокольной командой, а не обычным текстом. Определены два класса команд:

- **Data-DM** — `file_announce`. Сохраняются в chatlog и появляются как видимая строка чата. Подробности в [file_transfer.md](file_transfer.md). Поле `body` остаётся обязательным; для `file_announce` оно содержит текст описания от пользователя или сентинел `"[file]"`, когда описание не предоставлено.

- **Control-DM** — `message_delete`, `message_delete_ack`. НЕ сохраняются в chatlog и никогда не появляются в виде видимой строки; маршрутизируются через отдельный control-канал (топик `dm-control`), чтобы запрос на удаление не показывался как сообщение «[delete]» в собственном чате отправителя. Поле `body` пустое для control-DM. Полный пессимистичный контракт удаления — в [`docs/dm-commands.md`](../dm-commands.md): отправитель исходящего удаления держит локальную строку живой до прихода `message_delete_ack` от получателя, а получатель входящего удаления выполняет локальную синхронную очистку без отправки чего-либо в сеть.

Все файловые операции, кроме анонса, используют отдельный протокольный фрейм (`FileCommandFrame`), маршрутизируемый через `file_router`. Полная спецификация — в [file_transfer.md](file_transfer.md).

## Commands

> **Transport scope:** All commands in this section are **LOCAL ONLY** — available through RPC HTTP (`/rpc/v1/exec`) and `handleLocalFrameDispatch`. They are not available on the TCP data port; a remote peer sending any of these commands receives `unknown_command`. For P2P message delivery between peers, see the [Realtime delivery](realtime.md) protocol (`push_message`, auth-time inbox subscription).
>
> **Область транспорта:** Все команды в этой секции доступны **ТОЛЬКО ЛОКАЛЬНО** — через RPC HTTP (`/rpc/v1/exec`) и `handleLocalFrameDispatch`. Они недоступны на TCP data port; удалённый пир получит `unknown_command`. Для P2P-доставки сообщений между пирами см. [Realtime delivery](realtime.md) (`push_message`, auth-time подписка на inbox).

### send_message

Publish a new message to the network. For DM topics the sender's signature is validated; global sender claims are unsigned. Messages are deduplicated by UUID. Clock drift is checked against a configurable threshold (default 600 seconds).

**Request:**
```json
{
  "type": "send_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "address": "a1b2c3",
  "recipient": "d4e5f6",
  "flag": "sender-delete",
  "created_at": "2026-03-19T12:00:05Z",
  "ttl_seconds": 3600,
  "body": "<ciphertext>"
}
```

**Fields:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `type` | string | Yes | Always `"send_message"` |
| `topic` | string | Yes | Either `"dm"` or `"global"` |
| `id` | UUID v4 | Yes | Unique message identifier |
| `address` | string | Yes | Sender's fingerprint (public key hash) |
| `recipient` | string | Yes | Target fingerprint, or `"*"` for broadcast |
| `flag` | string | Yes | `"immutable"`, `"sender-delete"`, `"any-delete"`, or `"auto-delete-ttl"` |
| `created_at` | RFC3339 | Yes | Message timestamp (UTC) |
| `ttl_seconds` | int | Optional | TTL in seconds; 0 = no expiry. Also used as delivery lifetime for DM retries |
| `body` | string | Yes | Plaintext for public topics; ciphertext for DM |

**Validation:**

- Ed25519 envelope signature must be valid
- Boxkey binding signature verified when known
- Clock drift check: `|now - created_at| <= drift_threshold` (default 600s)
- Deduplication: reject if UUID already seen
- DM-specific validation: sender pubkey must be known; boxkey binding verified only when boxkey and boxsig are both available; global messages skip this check entirely

**Responses:**

| Response | Condition |
|----------|-----------|
| `message_stored` | New message accepted and stored |
| `message_known` | UUID already in seen map; silently accepted (idempotent) |
| `error` with code `message-timestamp-out-of-range` | Clock drift exceeded; message rejected |
| `error` with code `layered-envelope-refused` | A layered `dm` addressed to this node that it refuses for good ([layered-encryption.md](layered-encryption.md) §16); nothing is stored and the author is not sent `layer_rejected` |

`message_stored` carries an optional `status` field. It is `"queued"` while no sink has confirmed taking the message — which is the case for every locally-authored DM at the moment the reply is written, since the sinks are still working, and stays the case indefinitely when the recipient is unreachable or every writer refused the frame (see [message_delivery.md](message_delivery.md)). `ebus.TopicMessageEmitted` moves the status to `sent` when a sink confirms. The field is absent when there is no delivery entry to report on. Only the LOCAL sender ever sees a non-empty value — a remote peer has no delivery entry of ours to report on and always receives it empty. An older client that does not know the field reads the reply exactly as before.

`message_known`, the idempotent answer to a re-send of an id the node already holds, carries the same `status`.

**Side effects:**

- Message is persisted to storage
- The sender-owned retry entry is registered BEFORE anything is sent, so a sink's confirmation always has somewhere to land
- Pushed to subscribers, unless the reachability gate is holding it
- Gossiped to peers, unless the reachability gate is holding it

---

### import_message

Import a message from historical sync (e.g., backfill from peer). Identical to `send_message` except:
- Clock drift check is **skipped** (old timestamps accepted)
- Signature validation still enforced
- Deduplication still enforced

**Request:**
```json
{
  "type": "import_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "address": "a1b2c3",
  "recipient": "d4e5f6",
  "flag": "sender-delete",
  "created_at": "2024-01-15T10:30:00Z",
  "ttl_seconds": 0,
  "body": "<ciphertext>"
}
```

**Responses:**

Same as `send_message` (minus `message-timestamp-out-of-range` error), plus `layered-envelope-refused`: a layered envelope addressed to this node that it refuses for good ([layered-encryption.md](layered-encryption.md) §16). An import has no delivery side effects, so the refusal is answered to the caller and the author is not sent `layer_rejected`.

---

### fetch_messages

Retrieve all messages from a topic.

**Request:**
```json
{
  "type": "fetch_messages",
  "topic": "dm"
}
```

**Response:**
```json
{
  "type": "messages",
  "topic": "dm",
  "count": 3,
  "messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "flag": "sender-delete",
      "created_at": "2026-03-19T12:00:05Z",
      "ttl_seconds": 3600,
      "sender": "a1b2c3",
      "recipient": "d4e5f6",
      "body": "<ciphertext>"
    }
  ]
}
```

---

### fetch_message

Retrieve a single message by UUID.

**Request:**
```json
{
  "type": "fetch_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001"
}
```

**Response:**
```json
{
  "type": "message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "item": {
    "id": "550e8400-e29b-41d4-a716-446655440001",
    "flag": "sender-delete",
    "created_at": "2026-03-19T12:00:05Z",
    "ttl_seconds": 3600,
    "sender": "a1b2c3",
    "recipient": "d4e5f6",
    "body": "<ciphertext>"
  }
}
```

---

### fetch_message_ids

Lightweight sync: retrieve only message UUIDs from a topic, no payloads.

**Request:**
```json
{
  "type": "fetch_message_ids",
  "topic": "dm"
}
```

**Response:**
```json
{
  "type": "message_ids",
  "topic": "dm",
  "count": 3,
  "ids": [
    "550e8400-e29b-41d4-a716-446655440001",
    "550e8400-e29b-41d4-a716-446655440002",
    "550e8400-e29b-41d4-a716-446655440003"
  ]
}
```

---

### fetch_inbox

Retrieve messages filtered by recipient (only readable by that recipient).

**Request:**
```json
{
  "type": "fetch_inbox",
  "topic": "dm",
  "recipient": "d4e5f6"
}
```

**Response:**
```json
{
  "type": "inbox",
  "topic": "dm",
  "recipient": "d4e5f6",
  "count": 2,
  "messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "flag": "sender-delete",
      "created_at": "2026-03-19T12:00:05Z",
      "ttl_seconds": 3600,
      "sender": "a1b2c3",
      "recipient": "d4e5f6",
      "body": "<ciphertext>"
    }
  ]
}
```

---

### fetch_pending_messages

Retrieve messages that are queued for delivery (not yet sent or delivery failed).

**Request:**
```json
{
  "type": "fetch_pending_messages",
  "topic": "dm"
}
```

**Response:**
```json
{
  "type": "pending_messages",
  "topic": "dm",
  "count": 2,
  "pending_messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "recipient": "d4e5f6",
      "status": "retrying",
      "queued_at": "2026-03-19T12:00:05Z",
      "last_attempt_at": "2026-03-19T12:05:05Z",
      "retries": 2,
      "error": "connection timeout"
    }
  ],
  "pending_ids": [
    "550e8400-e29b-41d4-a716-446655440001"
  ]
}
```

**Status values:**

| Status | Meaning |
|--------|---------|
| `queued` | Waiting for first delivery attempt |
| `retrying` | Delivery failed; scheduling retry |
| `failed` | Delivery abandoned. No longer reachable for a MESSAGE — there is no attempt cap; it remains for the seen-receipt retry and for pending-ring paths |
| `expired` | TTL exceeded before delivery |

**UI Interpretation:**

- Pending message in response → show delivery status
- No pending entry + no delivery receipt → "sent"
- Receipt received → "delivered" or "seen"

---

## DM Opt-Out (Relay-Only Nodes)

A headless `corsa-node` accepts direct messages addressed to its own
identity only when started with `CORSA_ACCEPT_DM=1` (`"1"`/`"true"`/
`"yes"`/`"on"`); the default is opt-out — a console node has no user
reading messages, so accepting them would only accumulate unread spam in
memory and emit misleading `delivered` receipts. The desktop client
always accepts. The opt-out has two halves:

**Advertisement (prevention, best-effort).** The node keeps its box key
out of the contact plane: `fetch_contacts` serves no box key for the
node's own identity, and a previously persisted self box key is purged
from the trust store on the next start after the policy flip. Clients
cannot encrypt a DM without the recipient's box key, so a sender whose
node never obtained it fails client-side with "recipient box key is
unknown". This is best-effort only: `hello`/`welcome` still carry
`boxkey`/`boxsig` — responders issue the session-auth challenge only
when all four identity fields are present, so omitting the key would
break outbound authenticated sessions — which means direct peers do
cache the key and may have redistributed it before the flip. Such DMs
are handled by the enforcement gate below. The node also omits
`"messages"` from its `services` list.

**Enforcement (inbound gate).** Any DM-class message (`dm` or
`dm-control`) whose final recipient is the node itself and whose sender
is someone else is dropped before signature verification or any lock
traffic. The drop deliberately mirrors duplicate semantics so hop-level
retries stop instead of looping: on the relay path the previous hop
receives a successful hop-ack for both classes; on the push path a
dropped data DM (`dm`) is answered with `ack_delete`, while `dm-control`
gets no `ack_delete` there — by design control DMs never occupy
node-level backlog on any node (their retry lives at the application
layer, see `docs/dm-commands.md`), so there is no per-hop push resource
to release. No delivery receipt is emitted — the sender's end-to-end
retry expires by `ttl_seconds`, which is the honest outcome: nobody will
ever read the message.

Relay and transit are unaffected: the node keeps relaying DMs between
other parties, and broadcast/global topics are stored and gossiped as
usual.

**Interaction with attached sender keys (ProtocolVersion 27).** DM
transport frames carry the origin sender's self-certifying public key
triple (see relay.md, "Self-certifying sender keys"). An opt-out node
attaches only its Ed25519 signing key to its own outgoing DMs — the box
pair is absent from its contact plane by construction — so recipients
can verify its envelopes while still being unable to compose a DM back.
The opt-out contract is unchanged.

---

## Message Flags

Deletion policies are enforced server-side:

| Flag | Behavior |
|------|----------|
| `immutable` | Nobody may delete; permanent storage |
| `sender-delete` | Only sender may delete this message |
| `any-delete` | Any participant (sender or recipient) may delete |
| `auto-delete-ttl` | Automatically deleted after `ttl_seconds` elapses |

---

## DM Expiry

**TTL-based expiry:**

Messages with `ttl_seconds > 0` are automatically deleted when:
```
created_at + ttl_seconds < now
```

**No TTL:**

Messages with `ttl_seconds = 0` never expire due to age alone. They persist until:
- Manually deleted (if flag permits)
- System cleanup (if applicable)

**TTL also as delivery lifetime:**

The `ttl_seconds` value also specifies how long the system will retry delivery. After expiry, the message is marked `expired` in pending queue.

---

## Flow Diagram

```mermaid
sequenceDiagram
    participant Client
    participant Handler
    participant Service
    participant Store
    participant Gossip
    participant Push

    Client->>Handler: send_message (JSON)
    activate Handler
    Handler->>Service: validate signature & clock
    activate Service
    alt validation fails
        Service-->>Handler: error
        Handler-->>Client: error response
    else validation passes
        Service->>Store: check dedup (seen map)
        activate Store
        alt UUID exists
            Store-->>Service: message_known
            Service-->>Handler: message_known
            Handler-->>Client: message_known
        else UUID new
            Store->>Store: persist message
            Store-->>Service: stored
            deactivate Store
            Service->>Gossip: announce (broadcast to peers)
            Service->>Push: notify subscribers
            Service-->>Handler: message_stored
            Handler-->>Client: message_stored response
        end
    end
    deactivate Service
    deactivate Handler
```

---

# Протокол обмена сообщениями

## Обзор

Система обмена сообщениями поддерживает два типа тем: прямые сообщения (`dm`) и глобальные трансляции (`global`). Прямые сообщения криптографически подписаны; global содержит неподписанный claimed sender. Сообщения дедублицированы и поддерживают различные флаги удаления. Прямые сообщения используют TTL для истечения и требуют наличия pubkey отправителя (привязка boxkey проверяется при наличии); глобальные сообщения пропускают DM-специфичную валидацию и обрабатываются как broadcast.

## Команды

### send_message

Опубликовать новое сообщение в сеть. Подпись отправителя проверяется, сообщение дедублицируется по UUID. Проверяется смещение часов относительно настраиваемого порога (по умолчанию 600 секунд).

**Запрос:**
```json
{
  "type": "send_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "address": "a1b2c3",
  "recipient": "d4e5f6",
  "flag": "sender-delete",
  "created_at": "2026-03-19T12:00:05Z",
  "ttl_seconds": 3600,
  "body": "<ciphertext>"
}
```

**Поля:**

| Поле | Тип | Обязательно | Описание |
|------|-----|-------------|---------|
| `type` | string | Да | Всегда `"send_message"` |
| `topic` | string | Да | Либо `"dm"`, либо `"global"` |
| `id` | UUID v4 | Да | Уникальный идентификатор сообщения |
| `address` | string | Да | Отпечаток отправителя (хеш открытого ключа) |
| `recipient` | string | Да | Отпечаток получателя или `"*"` для трансляции |
| `flag` | string | Да | `"immutable"`, `"sender-delete"`, `"any-delete"` или `"auto-delete-ttl"` |
| `created_at` | RFC3339 | Да | Временная метка сообщения (UTC) |
| `ttl_seconds` | int | Опционально | TTL в секундах; 0 = без истечения. Также используется как время жизни доставки для повторов DM |
| `body` | string | Да | Открытый текст для публичных тем; зашифрованный текст для DM |

**Валидация:**

- Подпись Ed25519 конверта должна быть действительна
- Подпись привязки боксового ключа проверяется, если известна
- Проверка смещения часов: `|now - created_at| <= drift_threshold` (по умолчанию 600s)
- Дедубликация: отклонить, если UUID уже виден
- DM-специфичная валидация: pubkey отправителя должен быть известен; привязка boxkey проверяется только когда и boxkey, и boxsig доступны; глобальные сообщения полностью пропускают эту проверку

**Ответы:**

| Ответ | Условие |
|-------|---------|
| `message_stored` | Новое сообщение принято и сохранено |
| `message_known` | UUID уже в карте просмотренных; молча принято (идемпотентно) |
| `error` с кодом `message-timestamp-out-of-range` | Смещение часов превышено; сообщение отклонено |
| `error` с кодом `layered-envelope-refused` | Многослойный `dm`, адресованный этому узлу, который узел окончательно отвергает ([layered-encryption.md](layered-encryption.md) §16); ничего не сохраняется, и автору `layer_rejected` не отправляется |

`message_stored` несёт необязательное поле `status`. Оно равно `"queued"`, пока ни один приёмник не подтвердил, что взял сообщение, — а это верно для КАЖДОГО локально созданного DM в момент, когда пишется ответ, потому что приёмники ещё работают; и остаётся верным сколь угодно долго, если получатель недостижим или все writer-ы отказались от кадра (см. [message_delivery.md](message_delivery.md)). В `sent` статус переводит `ebus.TopicMessageEmitted`, когда приёмник подтвердит. Поле отсутствует, когда докладывать не о чем — нет записи доставки. Непустое значение видит только ЛОКАЛЬНЫЙ отправитель — удалённому пиру нечего сообщать о наших записях доставки, и он всегда получает пустое. Старый клиент, не знающий поля, читает ответ ровно как раньше.

`message_known` — идемпотентный ответ на повторную отправку id, который узел уже держит, — несёт тот же `status`.

**Побочные эффекты:**

- Сообщение сохраняется в хранилище
- Запись sender-owned ретрая регистрируется ДО того, как что-либо отправлено, чтобы подтверждению приёмника всегда было куда лечь
- Отправляется подписчикам, если его не удерживает гейт достижимости
- Распространяется среди пиров, если его не удерживает гейт достижимости

---

### import_message

Импортировать сообщение из исторической синхронизации (например, заполнение из пира). Идентично `send_message`, кроме:
- Проверка смещения часов **пропускается** (старые временные метки приняты)
- Проверка подписи все еще обязательна
- Дедубликация все еще обязательна

**Запрос:**
```json
{
  "type": "import_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "address": "a1b2c3",
  "recipient": "d4e5f6",
  "flag": "sender-delete",
  "created_at": "2024-01-15T10:30:00Z",
  "ttl_seconds": 0,
  "body": "<ciphertext>"
}
```

**Ответы:**

То же, что и `send_message` (без ошибки `message-timestamp-out-of-range`), плюс `layered-envelope-refused`: многослойный конверт, адресованный этому узлу, который узел окончательно отвергает ([layered-encryption.md](layered-encryption.md) §16). У импорта нет побочных эффектов доставки, поэтому отказ сообщается вызывающему, а автору `layer_rejected` не отправляется.

---

### fetch_messages

Получить все сообщения из темы.

**Запрос:**
```json
{
  "type": "fetch_messages",
  "topic": "dm"
}
```

**Ответ:**
```json
{
  "type": "messages",
  "topic": "dm",
  "count": 3,
  "messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "flag": "sender-delete",
      "created_at": "2026-03-19T12:00:05Z",
      "ttl_seconds": 3600,
      "sender": "a1b2c3",
      "recipient": "d4e5f6",
      "body": "<ciphertext>"
    }
  ]
}
```

---

### fetch_message

Получить одно сообщение по UUID.

**Запрос:**
```json
{
  "type": "fetch_message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001"
}
```

**Ответ:**
```json
{
  "type": "message",
  "topic": "dm",
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "item": {
    "id": "550e8400-e29b-41d4-a716-446655440001",
    "flag": "sender-delete",
    "created_at": "2026-03-19T12:00:05Z",
    "ttl_seconds": 3600,
    "sender": "a1b2c3",
    "recipient": "d4e5f6",
    "body": "<ciphertext>"
  }
}
```

---

### fetch_message_ids

Легкая синхронизация: получить только UUID сообщений из темы, без полезной нагрузки.

**Запрос:**
```json
{
  "type": "fetch_message_ids",
  "topic": "dm"
}
```

**Ответ:**
```json
{
  "type": "message_ids",
  "topic": "dm",
  "count": 3,
  "ids": [
    "550e8400-e29b-41d4-a716-446655440001",
    "550e8400-e29b-41d4-a716-446655440002",
    "550e8400-e29b-41d4-a716-446655440003"
  ]
}
```

---

### fetch_inbox

Получить сообщения, отфильтрованные по получателю (только читаемые для этого получателя).

**Запрос:**
```json
{
  "type": "fetch_inbox",
  "topic": "dm",
  "recipient": "d4e5f6"
}
```

**Ответ:**
```json
{
  "type": "inbox",
  "topic": "dm",
  "recipient": "d4e5f6",
  "count": 2,
  "messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "flag": "sender-delete",
      "created_at": "2026-03-19T12:00:05Z",
      "ttl_seconds": 3600,
      "sender": "a1b2c3",
      "recipient": "d4e5f6",
      "body": "<ciphertext>"
    }
  ]
}
```

---

### fetch_pending_messages

Получить сообщения, поставленные в очередь на доставку (еще не отправленные или доставка не удалась).

**Запрос:**
```json
{
  "type": "fetch_pending_messages",
  "topic": "dm"
}
```

**Ответ:**
```json
{
  "type": "pending_messages",
  "topic": "dm",
  "count": 2,
  "pending_messages": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440001",
      "recipient": "d4e5f6",
      "status": "retrying",
      "queued_at": "2026-03-19T12:00:05Z",
      "last_attempt_at": "2026-03-19T12:05:05Z",
      "retries": 2,
      "error": "connection timeout"
    }
  ],
  "pending_ids": [
    "550e8400-e29b-41d4-a716-446655440001"
  ]
}
```

**Значения статуса:**

| Статус | Значение |
|--------|----------|
| `queued` | Ожидание первой попытки доставки |
| `retrying` | Доставка не удалась; планирование повтора |
| `failed` | Доставка брошена. Для СООБЩЕНИЯ более недостижим — лимита попыток нет; статус остался для повторов seen-квитанций и путей pending-ring |
| `expired` | TTL истек до доставки |

**Интерпретация UI:**

- Ожидающее сообщение в ответе → показать статус доставки
- Нет ожидающей записи + нет подтверждения доставки → "отправлено"
- Получено подтверждение → "доставлено" или "прочитано"

---

## Отказ от приёма DM (relay-only ноды)

Headless `corsa-node` принимает личные сообщения, адресованные его
собственной identity, только при запуске с `CORSA_ACCEPT_DM=1`
(`"1"`/`"true"`/`"yes"`/`"on"`); по умолчанию приём выключен — за
консольной нодой нет пользователя, читающего сообщения, поэтому их приём
лишь копил бы непрочитанный спам в памяти и отправлял вводящие в
заблуждение receipts `delivered`. Desktop-клиент принимает всегда.
Отказ состоит из двух половин:

**Анонс (предотвращение, best-effort).** Нода держит свой box-ключ вне
contact-плоскости: `fetch_contacts` не отдаёт box-ключ для собственной
identity, а ранее сохранённый self box-ключ вычищается из trust store
при следующем старте после смены политики. Без box-ключа получателя
зашифровать DM нельзя, поэтому отправитель, чья нода ключ не добыла,
падает на стороне клиента с «recipient box key is unknown». Это лишь
best-effort: `hello`/`welcome` по-прежнему несут `boxkey`/`boxsig` —
ответчик выдаёт session-auth challenge только при всех четырёх
identity-полях, и опускание ключа сломало бы исходящие
authenticated-сессии — поэтому прямые соседи ключ кэшируют и могли
раздать его до смены политики. Такие DM обрабатывает гейт ниже. Нода
также опускает `"messages"` в списке `services`.

**Принуждение (входной гейт).** Любое сообщение DM-класса (`dm` или
`dm-control`), чей конечный получатель — сама нода, а отправитель —
кто-то другой, отбрасывается до проверки подписи и любого захвата
блокировок. Дроп намеренно повторяет семантику дубликата, поэтому
hop-уровневые ретраи останавливаются, а не зацикливаются: на relay-пути
предыдущий hop получает успешный hop-ack для обоих классов; на push-пути
дропнутый data DM (`dm`) отвечается `ack_delete`, а `dm-control` там
`ack_delete` не получает — control DM по дизайну не занимают node-level
backlog ни на одной ноде (их ретрай живёт на уровне приложения, см.
`docs/dm-commands.md`), так что освобождать per-hop push-ресурс нечего.
Delivery receipt не отправляется — end-to-end ретрай отправителя
истекает по `ttl_seconds`, и это честный исход: сообщение никто никогда
не прочитает.

Relay и транзит не затронуты: нода продолжает релеить DM между другими
сторонами, а broadcast/глобальные темы сохраняются и госсипятся как
обычно.

**Взаимодействие с вложенными ключами отправителя (ProtocolVersion
27).** DM-транспортные фреймы несут самоцертифицируемую публичную
ключевую тройку исходного отправителя (см. relay.md,
«Самоцертифицируемые ключи отправителя»). Opt-out-нода вкладывает в свои
исходящие DM только Ed25519-ключ подписи — box-пары в её
contact-плоскости нет по построению — поэтому получатели могут проверять
её конверты, но по-прежнему не могут составить DM в ответ. Контракт
opt-out не меняется.

---

## Флаги сообщений

Политики удаления применяются на стороне сервера:

| Флаг | Поведение |
|------|-----------|
| `immutable` | Никто не может удалить; постоянное хранилище |
| `sender-delete` | Только отправитель может удалить это сообщение |
| `any-delete` | Любой участник (отправитель или получатель) может удалить |
| `auto-delete-ttl` | Автоматически удаляется после истечения `ttl_seconds` |

---

## Истечение DM

**Истечение на основе TTL:**

Сообщения с `ttl_seconds > 0` автоматически удаляются, когда:
```
created_at + ttl_seconds < now
```

**Без TTL:**

Сообщения с `ttl_seconds = 0` никогда не истекают из-за возраста. Они сохраняются до:
- Ручного удаления (если флаг позволяет)
- Очистки системы (если применимо)

**TTL также как время жизни доставки:**

Значение `ttl_seconds` также определяет, как долго система будет повторять попытки доставки. После истечения сообщение помечается как `expired` в очереди ожидания.

---

## Диаграмма потока

```mermaid
sequenceDiagram
    participant Client
    participant Handler
    participant Service
    participant Store
    participant Gossip
    participant Push

    Client->>Handler: send_message (JSON)
    activate Handler
    Handler->>Service: validate signature & clock
    activate Service
    alt validation fails
        Service-->>Handler: error
        Handler-->>Client: error response
    else validation passes
        Service->>Store: check dedup (seen map)
        activate Store
        alt UUID exists
            Store-->>Service: message_known
            Service-->>Handler: message_known
            Handler-->>Client: message_known
        else UUID new
            Store->>Store: persist message
            Store-->>Service: stored
            deactivate Store
            Service->>Gossip: announce (broadcast to peers)
            Service->>Push: notify subscribers
            Service-->>Handler: message_stored
            Handler-->>Client: message_stored response
        end
    end
    deactivate Service
    deactivate Handler
```

