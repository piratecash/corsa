# Message Commands

## English

### POST /rpc/v1/message/list

Fetch messages for a topic.

Request: `{"topic": "global"}`

#### CLI

```bash
# Positional (topic defaults to "global")
corsa-cli fetchMessages
corsa-cli fetchMessages dm

# Named
corsa-cli fetchMessages topic=dm

# JSON
corsa-cli '{"type": "fetch_messages", "topic": "dm"}'
```

#### Console

```
fetchMessages
fetchMessages dm
```

### POST /rpc/v1/message/ids

Fetch message IDs for a topic.

Request: `{"topic": "global"}`

#### CLI

```bash
corsa-cli fetchMessageIds
corsa-cli fetchMessageIds dm
```

#### Console

```
fetchMessageIds
fetchMessageIds dm
```

### POST /rpc/v1/message/get

Fetch a single message by topic and ID.

Request: `{"topic": "dm", "id": "message-uuid"}`

#### CLI

```bash
# Positional (topic id)
corsa-cli fetchMessage dm 550e8400-e29b-41d4-a716-446655440001

# Named
corsa-cli fetchMessage topic=dm id=550e8400-e29b-41d4-a716-446655440001
```

#### Console

```
fetchMessage dm 550e8400-e29b-41d4-a716-446655440001
```

### POST /rpc/v1/message/inbox

Fetch inbox messages for a recipient.

Request: `{"topic": "dm", "recipient": "address (optional, defaults to self)"}`

#### CLI

```bash
# Positional (topic defaults to "dm", recipient optional)
corsa-cli fetchInbox
corsa-cli fetchInbox dm a1b2c3d4...

# Named
corsa-cli fetchInbox topic=dm recipient=a1b2c3d4...
```

#### Console

```
fetchInbox
fetchInbox dm a1b2c3d4...
```

### POST /rpc/v1/message/pending

Fetch pending (undelivered) messages.

Request: `{"topic": "dm"}`

#### CLI

```bash
corsa-cli fetchPendingMessages
corsa-cli fetchPendingMessages dm
```

#### Console

```
fetchPendingMessages
fetchPendingMessages dm
```

### POST /rpc/v1/message/receipts

Fetch delivery receipts.

Request: `{"recipient": "address (optional, defaults to self)"}`

#### CLI

```bash
corsa-cli fetchDeliveryReceipts
corsa-cli fetchDeliveryReceipts a1b2c3d4...
```

#### Console

```
fetchDeliveryReceipts
fetchDeliveryReceipts a1b2c3d4...
```

### POST /rpc/v1/message/dm_headers

Fetch direct message headers. No arguments.

#### CLI

```bash
corsa-cli fetchDmHeaders
```

#### Console

```
fetchDmHeaders
```

### POST /rpc/v1/message/send_dm

Queue a direct message for delivery (desktop mode only, returns 503 on standalone node).

Request: `{"to": "address", "body": "message text", "reply_to": "<uuid-v4>"}` (`reply_to` is optional — omit for regular messages, provide a message ID to create a reply).

Validation (synchronous, returns 400 on failure):

- `to` and `body` are required (non-empty strings).
- `reply_to` must be a valid UUID v4 string when present.
- When chatlog is available (desktop mode), `reply_to` is checked against the conversation history — referencing a non-existent message is rejected before queueing.

Response: `{"status": "pending", "message": "<text>", "to": "address", "id": "<uuid-v4>", "protection": "queued" | "awaiting_key"}`. The command answers once the message is stored, never after waiting for the recipient's post-quantum layer key ([layered-encryption.md](../protocol/layered-encryption.md) §19, §20):

- `protection: "queued"` — the message was sealed and handed on for delivery; check delivery receipts for confirmation.
- `protection: "awaiting_key"` — the recipient's layer key is not known yet (or earlier messages to it still wait for it): the message is stored as an `awaiting_key` row, and the node sends it by itself, in order, once the key is known.

`id` is the message's id — the one its receipts, its deletion and the history use. `status` is always `"pending"`, as before these fields existed; `message` is text for a human, not for a client to parse. `rpc.Client.SendDM` decodes the answer into `rpc.SendDMAnswer` and refuses an answer without `id` or `protection`.

Errors: 400 for a request the send cannot carry (`reply_to` missing from the conversation, recipient keys unknown, a message too large); 503 while a wipe of the conversation is in flight or the node is shutting down; 500 for a fault of the node.

#### CLI

```bash
# Positional (to body...) — reply_to is not available in positional mode
corsa-cli sendDm a1b2c3d4... hello world

# Named
corsa-cli sendDm to=a1b2c3d4... body="hello world"

# Named with reply
corsa-cli sendDm to=a1b2c3d4... body="I agree" reply_to=e4a7c391-5f02-4b8a-9d1e-0f3a6b7c8d2e

# JSON (command name first, single JSON argument with fields)
corsa-cli sendDm '{"to": "a1b2c3d4...", "body": "hello world"}'

# JSON with reply
corsa-cli sendDm '{"to": "a1b2c3d4...", "body": "I agree", "reply_to": "e4a7c391-5f02-4b8a-9d1e-0f3a6b7c8d2e"}'
```

Note: JSON wire format uses `recipient`, the RPC handler expects `to`. The `normalizeFrameArgs` layer maps `recipient` → `to` automatically when pasting wire frames into the console. The `reply_to` field is only available via named args or JSON — positional mode joins all tokens after `<to>` into `body`. The `reply_to` value is encrypted inside the PlainMessage envelope — the relay server never sees it.

#### Console

```
sendDm a1b2c3d4... hello world
```

### markContactClassicUntilKeys / clearContactClassicUntilKeys

`markContactClassicUntilKeys identity=<40 lowercase hex>` sets the user's mark "classic until it has keys" on one contact ([layered-encryption.md](../protocol/layered-encryption.md) §18). While nothing is known about the contact's post-quantum layer, `sendDm` to it then seals the message with the classic layer alone instead of holding it, and the messages already held for it go the same way, in their order, unless the contact's layer was required when they were written — **such a message is not protected against a quantum adversary**. It is meant for a contact that cannot answer the layer lookup: a build before the layer, or any contact of a node without the datagram plane. The first verified record of the contact that lists its layer key ends the mark by itself; from then on the layer is required. `clearContactClassicUntilKeys identity=<same>` takes the mark back. The mark is stored in the state database and survives a restart.

Both commands are `TransportLoopbackOnly`: a real loopback socket and configured RPC authentication are required, since the mark lowers the protection of every later message to the contact. A node without the desktop client (standalone `corsa-node`) registers them as unavailable (503).

Response: `{"identity": "<address>", "classic_until_keys": true}` (`false` after `clear`). Errors: 400 for a missing or malformed identity, this node's own identity, or a contact whose layer is already required (`domain.ErrContactLayerRequired` — the mark would not act there); 503 when the client has no protection gate.

#### CLI / console

```bash
corsa-cli markContactClassicUntilKeys identity=a1b2c3d4...
corsa-cli clearContactClassicUntilKeys identity=a1b2c3d4...
```

### previewContactLayerRelease / confirmContactLayerRelease

The release of one contact's post-quantum requirement ([layered-encryption.md](../protocol/layered-encryption.md) §18, §21), in two steps. `previewContactLayerRelease identity=<40 lowercase hex>` changes nothing and returns the state the release would act on, named by a token:

```json
{"identity": "<address>", "required_since": 7, "key_verified": true, "key_conflicts": 1, "confirm_token": "<64 lowercase hex>"}
```

`confirmContactLayerRelease identity=<same> confirm=<confirm_token>` releases the requirement only if the contact's stored state still yields that token — a newer record or another key conflict since the preview makes it refuse. After the release, if the contact answers without a post-quantum key, later messages to it go with the classic layer alone without asking — **such a message is not protected against a quantum adversary**. Messages already waiting keep the decision they were written under, the pinned key and the conflict counter stay, and the requirement comes back by itself with a newer record of the contact that lists its key. Response: `{"identity": "<address>", "released": true}`.

The token is a SHA-256 digest of the contact's public state, not a secret. Both commands are `TransportLoopbackOnly` and need configured RPC authentication: a request without credentials on an authenticated listener is 401, and one from a non-loopback socket is 403. The desktop window calls the same handlers as `previewContactLayerReleaseUI` / `confirmContactLayerReleaseUI`, which are `TransportInProcessOnly` — every HTTP request for them is refused with 403. A node without the desktop client registers all four as unavailable (503).

Errors: 400 for a missing or malformed identity or token, a contact whose layer is not required (`domain.ErrContactLayerNotRequired`), or a state that changed since the preview (`domain.ErrLayerReleasePreviewStale` — preview again); 503 when the client has no protection gate.

#### CLI / console

```bash
corsa-cli previewContactLayerRelease identity=a1b2c3d4...
corsa-cli confirmContactLayerRelease identity=a1b2c3d4... confirm=<confirm_token>
```

### sendMessage / importMessage

`sendMessage` stores a raw `send_message` frame through the local node, with delivery; `importMessage` imports a raw `import_message` frame without delivery side effects ([protocol/messaging.md](../protocol/messaging.md)). The reply is the node's frame: `message_stored`, `message_known`, or `{"type": "error", "code": "..."}`.

Both hand a ready envelope to the node and so bypass the gate that seals every other message of this node. On a node with the desktop client they keep to the contact's layer requirement anyway: a `dm` frame whose `address` is this node's identity, to a contact whose post-quantum layer is required ([layered-encryption.md](../protocol/layered-encryption.md) §19), is stored only when its envelope verifies as this node's and carries the outer layer. A classic envelope — or one that does not verify, a dm-v2 envelope included — is refused with 400 (`service.ErrClassicRefusedForRequiredLayer`) and never reaches the node. Frames of other senders, of other topics, and to contacts whose layer is not required pass as before. A standalone node keeps no contact requirements, and there is nothing to refuse.

A layered envelope addressed to this node that the node refuses for good because of what its author signed ([layered-encryption.md](../protocol/layered-encryption.md) §15–§16) is answered with the code `layered-envelope-refused`. The refusal is counted like a network one, but its author is not sent `layer_rejected`: an import has no delivery side effects. Clients decide by the code, never by the message text.

#### CLI

```bash
corsa-cli importMessage '{"type": "import_message", "topic": "dm", "id": "...", "address": "...", "recipient": "...", "flag": "sender-delete", "created_at": "2024-01-15T10:30:00Z", "body": "<ciphertext>"}'
```

---

## Русский

### POST /rpc/v1/message/list

Получение сообщений по топику.

Запрос: `{"topic": "global"}`

#### CLI

```bash
# Позиционные (topic по умолчанию "global")
corsa-cli fetchMessages
corsa-cli fetchMessages dm

# Именованные
corsa-cli fetchMessages topic=dm
```

#### Консоль

```
fetchMessages
fetchMessages dm
```

### POST /rpc/v1/message/ids

Получение ID сообщений по топику.

Запрос: `{"topic": "global"}`

#### CLI

```bash
corsa-cli fetchMessageIds
corsa-cli fetchMessageIds dm
```

#### Консоль

```
fetchMessageIds
fetchMessageIds dm
```

### POST /rpc/v1/message/get

Получение одного сообщения по топику и ID.

Запрос: `{"topic": "dm", "id": "message-uuid"}`

#### CLI

```bash
# Позиционные (topic id)
corsa-cli fetchMessage dm 550e8400-e29b-41d4-a716-446655440001

# Именованные
corsa-cli fetchMessage topic=dm id=550e8400-e29b-41d4-a716-446655440001
```

#### Консоль

```
fetchMessage dm 550e8400-e29b-41d4-a716-446655440001
```

### POST /rpc/v1/message/inbox

Получение входящих сообщений для получателя.

Запрос: `{"topic": "dm", "recipient": "address (опционально, по умолчанию — свой)"}`

#### CLI

```bash
# Позиционные (topic по умолчанию "dm", recipient опционально)
corsa-cli fetchInbox
corsa-cli fetchInbox dm a1b2c3d4...

# Именованные
corsa-cli fetchInbox topic=dm recipient=a1b2c3d4...
```

#### Консоль

```
fetchInbox
fetchInbox dm a1b2c3d4...
```

### POST /rpc/v1/message/pending

Получение ожидающих доставки сообщений.

Запрос: `{"topic": "dm"}`

#### CLI

```bash
corsa-cli fetchPendingMessages
corsa-cli fetchPendingMessages dm
```

#### Консоль

```
fetchPendingMessages
fetchPendingMessages dm
```

### POST /rpc/v1/message/receipts

Получение квитанций доставки.

Запрос: `{"recipient": "address (опционально, по умолчанию — свой)"}`

#### CLI

```bash
corsa-cli fetchDeliveryReceipts
corsa-cli fetchDeliveryReceipts a1b2c3d4...
```

#### Консоль

```
fetchDeliveryReceipts
fetchDeliveryReceipts a1b2c3d4...
```

### POST /rpc/v1/message/dm_headers

Получение заголовков прямых сообщений. Без аргументов.

#### CLI

```bash
corsa-cli fetchDmHeaders
```

#### Консоль

```
fetchDmHeaders
```

### POST /rpc/v1/message/send_dm

Постановка прямого сообщения в очередь доставки (только desktop-режим, возвращает 503 на standalone-ноде).

Запрос: `{"to": "address", "body": "текст сообщения", "reply_to": "<uuid-v4>"}` (`reply_to` — необязательное поле; пропустите для обычных сообщений, укажите ID сообщения для создания ответа).

Валидация (синхронная, возвращает 400 при ошибке):

- `to` и `body` обязательны (непустые строки).
- `reply_to` должен быть валидным UUID v4, если указан.
- При наличии chatlog (desktop-режим) `reply_to` проверяется по истории переписки — ссылка на несуществующее сообщение отклоняется до постановки в очередь.

Ответ: `{"status": "pending", "message": "<текст>", "to": "address", "id": "<uuid-v4>", "protection": "queued" | "awaiting_key"}`. Команда отвечает, как только сообщение сохранено, и никогда не ждёт постквантового ключа слоя получателя ([layered-encryption.md](../protocol/layered-encryption.md) §19, §20):

- `protection: "queued"` — сообщение запечатано и передано в доставку; подтверждение — по delivery receipts.
- `protection: "awaiting_key"` — ключ слоя получателя ещё не известен (или более ранние сообщения ему ещё его ждут): сообщение сохранено строкой `awaiting_key`, и узел сам отправит его, по порядку, когда ключ станет известен.

`id` — идентификатор сообщения: тот, по которому идут его квитанции, удаление и история. `status` всегда `"pending"`, как и до появления этих полей; `message` — текст для человека, клиенту его разбирать не нужно. `rpc.Client.SendDM` декодирует ответ в `rpc.SendDMAnswer` и отвергает ответ без `id` или `protection`.

Ошибки: 400 — запрос, который отправка не может выполнить (`reply_to` нет в переписке, ключи получателя неизвестны, сообщение слишком велико); 503 — пока идёт стирание переписки или узел останавливается; 500 — сбой узла.

#### CLI

```bash
# Позиционные (to body...) — reply_to недоступен в позиционном режиме
corsa-cli sendDm a1b2c3d4... hello world

# Именованные
corsa-cli sendDm to=a1b2c3d4... body="hello world"

# Именованные с ответом
corsa-cli sendDm to=a1b2c3d4... body="Согласен" reply_to=e4a7c391-5f02-4b8a-9d1e-0f3a6b7c8d2e

# JSON (имя команды первым, затем один JSON-аргумент с полями)
corsa-cli sendDm '{"to": "a1b2c3d4...", "body": "hello world"}'

# JSON с ответом
corsa-cli sendDm '{"to": "a1b2c3d4...", "body": "Согласен", "reply_to": "e4a7c391-5f02-4b8a-9d1e-0f3a6b7c8d2e"}'
```

Примечание: JSON wire-формат использует `recipient`, RPC-обработчик ожидает `to`. Слой `normalizeFrameArgs` автоматически маппит `recipient` → `to` при вставке wire-фреймов в консоль. Поле `reply_to` доступно только через именованные аргументы или JSON — в позиционном режиме все токены после `<to>` объединяются в `body`. Значение `reply_to` шифруется внутри PlainMessage-конверта — relay-сервер его не видит.

#### Консоль

```
sendDm a1b2c3d4... hello world
```

### markContactClassicUntilKeys / clearContactClassicUntilKeys

`markContactClassicUntilKeys identity=<40 строчных hex>` ставит одному контакту пометку пользователя «классика, пока нет ключей» ([layered-encryption.md](../protocol/layered-encryption.md) §18). Пока о постквантовом слое контакта ничего не известно, `sendDm` ему запечатывает сообщение одним классическим слоем, а не удерживает его, и так же, по порядку, уходят уже удержанные для него сообщения, если только слой контакта не был обязателен, когда они писались, — **такое сообщение не защищено от квантового противника**. Пометка нужна для контакта, который не может ответить на поиск слоя: сборки до слоя или любого контакта узла без плоскости датаграмм. Первая проверенная запись контакта, называющая его ключ слоя, сама заканчивает пометку; с этого момента слой обязателен. `clearContactClassicUntilKeys identity=<та же>` снимает пометку. Пометка хранится в базе состояния и переживает перезапуск.

Обе команды имеют `TransportLoopbackOnly`: нужны настоящий loopback socket и настроенная аутентификация RPC, потому что пометка понижает защиту каждого следующего сообщения контакту. Узел без desktop-клиента (standalone `corsa-node`) регистрирует их как недоступные (503).

Ответ: `{"identity": "<address>", "classic_until_keys": true}` (`false` после `clear`). Ошибки: 400 — отсутствующая или неверная identity, собственная identity узла или контакт, у которого слой уже обязателен (`domain.ErrContactLayerRequired`: там пометка не действовала бы); 503 — у клиента нет шлюза защиты.

#### CLI / консоль

```bash
corsa-cli markContactClassicUntilKeys identity=a1b2c3d4...
corsa-cli clearContactClassicUntilKeys identity=a1b2c3d4...
```

### previewContactLayerRelease / confirmContactLayerRelease

Снятие постквантового требования к одному контакту ([layered-encryption.md](../protocol/layered-encryption.md) §18, §21), в два шага. `previewContactLayerRelease identity=<40 строчных hex>` ничего не меняет и возвращает состояние, на которое подействует снятие, названное токеном:

```json
{"identity": "<address>", "required_since": 7, "key_verified": true, "key_conflicts": 1, "confirm_token": "<64 строчных hex>"}
```

`confirmContactLayerRelease identity=<та же> confirm=<confirm_token>` снимает требование, только если сохранённое состояние контакта всё ещё даёт этот токен: более новая запись или ещё один конфликт ключа после просмотра приводят к отказу. После снятия, если контакт ответит без постквантового ключа, следующие сообщения ему уйдут одним классическим слоем без вопроса — **такое сообщение не защищено от квантового противника**. Уже ждущие сообщения сохраняют решение, под которым написаны, запиненный ключ и счётчик конфликтов остаются, а требование вернётся само с более новой записью контакта, называющей его ключ. Ответ: `{"identity": "<address>", "released": true}`.

Токен — дайджест SHA-256 публичного состояния контакта, а не секрет. Обе команды имеют `TransportLoopbackOnly` и требуют настроенной аутентификации RPC: запрос без учётных данных на аутентифицированном слушателе — 401, запрос с не-loopback сокета — 403. Desktop-окно вызывает те же обработчики как `previewContactLayerReleaseUI` / `confirmContactLayerReleaseUI` с `TransportInProcessOnly` — любой HTTP-запрос к ним отвергается с 403. Узел без desktop-клиента регистрирует все четыре как недоступные (503).

Ошибки: 400 — отсутствующая или неверная identity или токен, контакт, у которого слой не обязателен (`domain.ErrContactLayerNotRequired`), или состояние, изменившееся после просмотра (`domain.ErrLayerReleasePreviewStale` — посмотрите ещё раз); 503 — у клиента нет шлюза защиты.

#### CLI / консоль

```bash
corsa-cli previewContactLayerRelease identity=a1b2c3d4...
corsa-cli confirmContactLayerRelease identity=a1b2c3d4... confirm=<confirm_token>
```

### sendMessage / importMessage

`sendMessage` сохраняет сырой кадр `send_message` через локальный узел, с доставкой; `importMessage` импортирует сырой кадр `import_message` без побочных эффектов доставки ([protocol/messaging.md](../protocol/messaging.md)). Ответ — кадр узла: `message_stored`, `message_known` или `{"type": "error", "code": "..."}`.

Обе команды передают узлу готовый конверт и тем самым обходят шлюз, через который запечатывается любое другое сообщение этого узла. На узле с desktop-клиентом они всё равно держатся требования слоя контакта: кадр `dm`, чей `address` — identity этого узла, контакту, у которого постквантовый слой обязателен ([layered-encryption.md](../protocol/layered-encryption.md) §19), сохраняется, только если его конверт проверяется как конверт этого узла и несёт внешний слой. Классический конверт — или не проходящий проверку, включая конверт dm-v2 — отвергается с 400 (`service.ErrClassicRefusedForRequiredLayer`) и до узла не доходит. Кадры других отправителей, других топиков и контактам без обязательного слоя проходят как раньше. Standalone-узел требований контактов не хранит, и отвергать ему нечего.

На многослойный конверт, адресованный этому узлу, который узел окончательно отвергает из-за того, что подписал автор ([layered-encryption.md](../protocol/layered-encryption.md) §15–§16), отвечают кодом `layered-envelope-refused`. Отказ считается так же, как сетевой, но автору `layer_rejected` не отправляется: у импорта нет побочных эффектов доставки. Клиент решает по коду, а не по тексту сообщения.

#### CLI

```bash
corsa-cli importMessage '{"type": "import_message", "topic": "dm", "id": "...", "address": "...", "recipient": "...", "flag": "sender-delete", "created_at": "2024-01-15T10:30:00Z", "body": "<ciphertext>"}'
```
