# FIND_NODE v2

```mermaid
sequenceDiagram
    participant A as A (light, 33)
    participant R1 as R1 (xor, 33)
    participant R2 as R2 (xor, 33)
    participant T as T (light, 33)
    A->>R1: Connect
    T->>R2: Connect
    A->>R1: FIND_NODE v2 · C
    R1->>R2: v2 · C
    R2->>T: v2 · C
    T-->>R2: v2 · Sign(T, corsa-mainnet, C)
    R2-->>R1: v2
    R1-->>A: v2
    A->>T: D4 via R1 and R2 · TLS
    T-->>A: Signed capabilities
    alt Presence
        A->>T: Sealed claim and fresh label
        T-->>A: Signed proof for mutual contacts only
    else Contact command or reaction
        A->>T: Encrypted dm-control or signed dm_control datagram
        T-->>A: Acceptance
    end
```

```mermaid
flowchart TD
    A["Local DM · xor or light"] --> B["Outbox"]
    B --> C{"DHT session and lookup budget?"}
    C -->|No| W["Wait for retry"]
    C -->|Yes| D["FIND_NODE · verify target and open D4"]
    D -->|Path unavailable| W
    D -->|Ready| E["Send encrypted DM"]
    E -->|Receipt missing| W
    E -->|Verified receipt| F["Delivered"]
    W -->|Same message ID| B
```

## English

DHT is required. Desktop Full and full `corsa-node` use `xor` and relay other nodes'
requests and encrypted data. Desktop Client and headless clients use `light`.
Android always runs as a light client. A light endpoint uses established sessions, initiates
lookups and signs answers only for its own ID. It advertises `overlay_find_node_v1` and
`overlay_dm_v1`, with no responder, relay or sampling capability. It never dials extra
DHT neighbors. Reaching it requires a path to a peer with a live session to it.
Before upgrading, remove `CORSA_D1_ROLE=off` or `responder`. Either override stops startup.
Check the role and local counters with [`getDHTStats`](../rpc/routing.md#getdhtstats).
Both roles support the headless `findNode` RPC. An XOR relay can forward a request
over an authenticated session to a closer relay or directly to the target. An intermediate relay sees
the target ID. A successful response proves possession of the target key at the time of signing.

### XOR neighbor discovery

D2 sampling uses separate control frames. FIND_NODE itself carries no peer list. Full nodes in
`xor` mode negotiate `overlay_xor_sample_v1` on public or wildcard listeners without a proxy or
private peering. The loopback configuration instead uses `local_d2_sample_v1` and loopback addresses
only. A peer with just `overlay_xor_relay_v1` can still relay a lookup. `CORSA_CONNECT_ONLY` permits
answering samples but prevents new outbound connections outside the pin.

* One interval after the first eligible outbound session, scan first-differing-bit ranges 0–7 once.
  Skip full ranges (two distinct relays). Disconnect repairs can address any of 160 ranges and
  take precedence. One queue allows one outgoing request and one incoming request answered per
  node per five seconds. A failed request can try one other source. FIND_NODE keeps its own budget.
* `overlay_xor_sample` carries a random 16-byte `id` in hex, `count` equal to the range index plus
  one relative to the authenticated requester, and `limit` up to two. The source learns the range.
  `overlay_xor_sample_reply` echoes `id` and carries an `xor_contacts` array of up to two objects
  with `address`, `id` and `record`. Consume the nonce once on the same connection within five seconds.
* Only share opted-in active outbound relays confirmed at the exact announceable endpoint.
  Use canonical public IP literals on ports 1024–65535 and distinct IPv4 /24 or IPv6 /64 groups.
  The network-bound signature covers identity and keys. The address is a hint from the source.
  Verify the record and range before normal connection-manager admission. Routing requires a fresh
  authenticated session. Hints never import trust or evict a live session. A full outbound budget
  can leave ranges unfilled.

### Messages and keys

After startup an idle discovery queue revisits one range every two minutes, rotating through 0–7.
Repairs and refreshes share the sampling allowance. An initiator with another eligible first hop
may retry a failed lookup once with a fresh challenge. Both attempts share the original deadline
and count against three starts per 30 seconds. At most two starts may be forwarded requests.

An XOR relay charges successful forwards to the authenticated incoming neighbor, across all
its connections. A neighbor gets one start per rolling 30 seconds and at most two per rolling
minute. A second start within 30 seconds is possible for the same target and operation class
if the downstream connection closed, or for another D4 lookup after the relay forwarded TLS
traffic in both directions on the verified path. This allows key retrieval followed by delivery.
The relay cannot tell which operation the encrypted session carried. A pair can occupy both
forwarding slots for one window, but uses that neighbor's entire minute. Local starts still
have one reserved slot. Reconnecting the upstream does not reset its quota.

Local DMs and retries prefer DHT. After one second without a FIND_NODE answer,
the origin checks for a usable mesh route every 250 ms until the lookup ends.
An origin in either `light` or `xor` mode can ask neighbors for a missing route via the rate-limited
`route_query_v1`. When a route is available, the sender stops the lookup
before opening a session and dispatches the same encrypted envelope over mesh.
The same timing applies to encrypted controls including signed receipts, trusted
file commands and key discovery. Key discovery requires routes for both
`get_identity` and `key_material`. An unanswered identity request can be retried
up to twice with fresh labels within the same deadline. Relay deadlines are unchanged.

When the local FIND_NODE budget is exhausted before a session opens, an available mesh
route can carry the DM, encrypted control or key request immediately. This uses no additional
lookup starts. A busy circuit, missing path, failed session setup or missing receipt leaves the DM in the outbox
under the retry policy. Only one local DM lookup runs at a time. Direct-only v2
frames still require a direct connection. Every participant
must have negotiated `overlay_dm_v1`. Each intermediate hop must also have signed
`overlay_responder_v1` and `overlay_xor_relay_v1`. Relays that require those declarations
from endpoints cannot carry light-client D4 traffic. Desktop accepts DMs by default. A receiving headless node
requires `CORSA_ACCEPT_DM=1`. Desktop uses the same retry queue, contact protection policy and
receipt verification. Android remains a light client. Relays see the target ID, D4 prefix, common
challenge, traffic sizes and timing. Repeated searches can reveal continued interest
even in an unreachable target.

Losing one XOR neighbor leaves the others available for the next lookup. When the
sender lacks a D4 first hop or local lookup capacity, the two-second retry pass
checks the oldest such DM. With an eligible neighbor and a free circuit, the queue can retry
early using the same message ID if it has lookup budget or a mesh route. Reconnecting neither resets the
FIND_NODE limits nor proves the recipient online. Queue order and receipt deadlines still apply.

In `xor` and `light`, each contact operation uses a fresh D4 ticket and the same lookup limits.
T signs `overlay_contact_v1` in the inner TLS introduction for presence probes and encrypted
`dm-control` commands. With the datagram layer enabled, T also advertises `contact_reactions_v1`
for signed `dm_control` datagrams. Only T can consume them. The receiver checks the authenticated
sender and local destination and applies the usual datagram admission and signature checks.
A positive acknowledgement is internal to the operation. It creates no chat row or DM delivery
receipt. A presence probe can use the existing sealed `get_identity` datagram
when the lookup cannot start or expires before a D4 write.
An encrypted `seen` command may request `reply_seen`. A supporting target returns
a signed `seen_ack` on the same D4 stream. Earlier protocol 33 peers may send it separately.
See [presence](presence.md) for proof verification and scheduling.

For a first message by ID, a sender in `xor` or `light` mode requests the signed record and public layer key
together over DHT. Existing verified local material remains usable under the contact
policy. After a FIND_NODE timeout or local budget exhaustion, a datagram-enabled sender can use the protocol 33
requests `get_identity` and `key_material` within the original time limit. If the current verified
record allows DMs and matches a stored pin for the published generation, the sender can fetch
just that public key. It checks the pin and record again before use. This fetch provides no
fresh identity proof. On the D4 path, one fresh
session carries `message.type=get_dm_keys_v1` inside the same authenticated request as a DM.
The target answers only for itself. Its JSON line contains `record` (the signed identity record)
and `key_material` (standard base64 of the binary KeyMaterialResponse). The sender verifies the
network, target identity, signature, DM availability, generation, ML-KEM-768 encoding, key hash
and any existing pin before accepting the record under the usual sequence rules. Only a positive
answer is accepted. A failed request never authorizes a downgrade.

The message uses a second session with a new secret and challenge. Both lookups and all retries
share the FIND_NODE limits above. Empty outbox notifications do not trigger lookups.
Before looking up a delivery path, the sender checks that the escaped message frame fits a
128 KiB JSON line including newline, reserving 1024 bytes for the ticket and space for the
largest encoded secret and wrapper. Oversized new messages are rejected before enqueue.
On restart, an oversized pending message from an earlier version is marked failed
without deleting its history entry. The final serialized packet is checked before writing.

* Delivery lookups use hop IDs with high 16 bits `0xd401` and random low 48 bits. Other local
  lookups avoid this prefix. The challenge is SHA-256 of `corsa-find-node-challenge-v1`, a zero
  byte, the big-endian uint16 network name length, the network name and a fresh 32-byte secret.
  Relays keep the original two connections after verifying the target answer. The destination
  remembers up to 16 challenges for one minute, at most four per authenticated last-hop identity.
  Replay checks span all neighbors. A synchronous local admission refusal releases an unused
  reservation. Closing an admitted session does not refund the ticket.
* A path expires after 20 seconds. At most eight paths per role, two per upstream connection.
  `overlay_dm_data` uses the hex challenge as `id` and standard base64 TLS bytes as `ciphertext`.
  Per direction allow up to 48 chunks, 24 KiB each, 192 KiB total. Frames from another connection
  cannot use that path. The path never enters the mesh routing table.
* The endpoints run session v2 with the network field scoped to
  `<network>/overlay_dm_v1/<hex challenge>`. The initiator pins the requested identity. Inside TLS
  a single JSON line carries the secret, signed answer and a key request, file stream request, contact operation or data DM. The recipient checks
  the ticket and the authenticated author before ordinary message admission. The signed delivered
  receipt returns inside TLS and passes the usual verification, including the envelope digest
  for layered messages. When a message store is registered, even a legacy envelope needs a
  successful insert or a confirmed duplicate before a D4 receipt. An in-memory mesh copy alone
  is insufficient. A failed or deferred write leaves the sender responsible for retrying.
  A broken path leaves retries to the existing outbox with the same message ID.
  The debug event `dht_dm_primary` reports the last stage reached without message or peer IDs.

### File downloads

In `xor` and `light` modes, starting or resuming an accepted download prefers DHT.
Local file commands use the authenticated stream first. Both endpoints need the
new file operation and each other's trusted contact keys. Intermediaries
need only the existing D4 capabilities. They see the lookup target, traffic
sizes and timing. A search starts outside the file manager lock, at most
one file worker at a time and at least 15 seconds between starts. Its
attempts consume the shared FIND_NODE budget.

The initiator sends `message.type=file_stream_v1` with the ordinary D4
ticket. It waits for the exact line `file_ready_v1` terminated by LF over
inner TLS. An older endpoint cannot acknowledge this operation. If FIND_NODE times
out or the local lookup budget is exhausted before a stream opens,
a trusted contact with a usable file route can exchange signed encrypted commands
over mesh for up to a minute. A new D4 stream takes precedence. Other failures
leave the transfer waiting for another attempt. The short-lived stream
accepts up to 16 newline-delimited signed `file_command` frames per direction,
at most 64 KiB per line, within the original 20 s, 48 chunk and 192 KiB
limits. The authenticated peer must be the source and the receiver must be
the destination. Transit is forbidden. Normal signature, trust, nonce,
decryption and file hash checks still apply. Loss of the path parks an
unfinished download. The periodic sweep can open
a fresh session and resume from the validated partial file.

### Protocol 33

Peer sessions require protocol 33 or later. A local lookup sends FIND_NODE v2 over
`corsa-mainnet`. Each relay preserves the request version, target and challenge.
It restores the hop ID on the way back. At each hop `answer.v` must equal
`request.v`. Verification uses one domain and proves possession of T's key.
Mainnet rejects v1 requests. D4 checks the ticket against the reserved request.
The ticket secret and nested TLS proof both use `corsa-mainnet`.
A failed proof ends the attempt.
The DM envelope has its [own end-to-end choice](layered-encryption.md).

### Frame encoding

Frames are UTF-8 JSON objects, at most 1024 bytes. Every listed field is required and non-null;
unknown fields, duplicate keys (including escaped aliases), wrong types, trailing data and unsupported
versions are refused. Field names are case sensitive. Marshaling emits exactly this order:

| Type | Fields |
| --- | --- |
| `find_node` | `type`, `v`, `id`, `target`, `challenge` |
| `find_node_answer` | `type`, `v`, `id`, `target`, `pubkey`, `sig` |

On mainnet `v` is 2. `id` is an unsigned 64-bit integer local to a session and direction, including 0; it must
be present. `target` is a nonzero 20-byte identity encoded as 40 lowercase hexadecimal characters.
`challenge` is exactly 32 public bytes in canonical unpadded URL base64 (43 characters). `pubkey`
is exactly 32 bytes in canonical standard padded base64 (44 characters). `sig` is exactly 64 bytes
in canonical unpadded URL base64 (86 characters). There is no `issued_at`, address, record or box key.
The target key must pass `identity.ParsePublicKey` and its fingerprint must equal `target`.

The codec is stateless. Challenge generation, session rights, rate limits, deduplication, fairness
and deadlines belong to the calling path. The closed path in both peer readers uses the named
frame classifier, original command limits and original proven TLSv2 session with negotiated
rights. Request admission uses a complete eligible membership capture before retaining work.
A forwarded request keeps a bounded pending entry tied to its original source and target sessions.
A matching answer restores the original request ID and consumes that return path once.

### Answer transcript and verification

The signed transcript is:

```text
"corsa-find-node-answer-v1" || 0x00 || uint16be(len(network)) || network
  || target[20] || challenge[32]
```

The network is explicit, nonempty UTF-8 without a byte order mark and at most 65535 bytes. The codec
accepts no private key and exposes no signing operation. Verification uses the retained request's
challenge and target, checks its request ID, validates the target key and calls its checked
`PublicKey.Verify`. The caller must additionally correlate the original session; this pure function
does not know the connection. Rejected forwarded target keys are not evidence against the neighbour.

The closed target path supplies immutable network/target/challenge inputs after consuming
local budgets. The local signer uses `identity.SignPayload`, whose RawURL Base64 result is
decoded to exactly 64 signature bytes. The coordinator retains the original signer's completion.
The initiator verifies the returned body against its retained request and session. The cached signed body is identical
across up to three recipients, while each reply uses its own session's request ID. A local reservation,
consumed permit or composed diagnostic sample is not AdmittedAtT or a network answer acknowledgement.

The v2 test vector (signing seed `00` through `1f` in hex) uses network `corsa-mainnet`, ID 1, target
`56475aa75463474c0285df5dbf2bcab73da65135` and challenge bytes `30` through `4f` (hex). The transcript
is 93 bytes; its SHA-256 is `076c943f3a4931bc6e89401b82b1c849d7e3dd6e3cb000935a89bb81c69836af`.
Exact request/answer bytes and the published target signature are pinned by
`internal/core/protocol/find_node_test.go`. Negative cases include changed network, ID, target and
challenge, small-order keys, null/overflow fields, unknown fields and noncanonical base64.

## Русский

DHT обязательна. Desktop Full и полный `corsa-node` работают в роли `xor`.
Узел также пересылает чужие запросы и зашифрованные данные. В режиме Client на Desktop и в `corsa-node`
действует роль `light`. На Android она действует всегда. Лёгкий клиент
запускает поиск по открытым соединениям и подписывает ответы только для собственного ID.
Он объявляет `overlay_find_node_v1` и `overlay_dm_v1`, не объявляет роли посредника,
не обменивается списками XOR-соседей и не открывает дополнительных соединений для DHT.
Чтобы найти такой клиент, нужно дойти до узла, с которым у него есть живая сессия.
Перед обновлением уберите `CORSA_D1_ROLE=off` или `responder`. С этими настройками узел не запустится.
Роль и счётчики доступны в [`getDHTStats`](../rpc/routing.md#getdhtstats-1).
В роли `xor` узел пересылает запрос по аутентифицированной сессии
более близкому узлу или самой цели. В `corsa-node` роли `light` и `xor` позволяют начать поиск через локальный RPC `findNode`.
Посредник видит идентификатор цели. Подпись ответа доказывает владение ключом цели в момент подписи.

### Подбор XOR-соседей

Обмен контактами D2 идёт отдельно от FIND_NODE. Публичный режим `overlay_xor_sample_v1`
доступен полным узлам `xor` с публичным адресом прослушивания или привязкой ко всем интерфейсам,
без прокси и без режима частной сети. Локальный режим `local_d2_sample_v1` работает только
на loopback. Посредники с одним `overlay_xor_relay_v1` по-прежнему пересылают запросы поиска.
С `CORSA_CONNECT_ONLY` узел может отвечать, но не открывает соединений вне заданного адреса.

* Через один интервал после первой подходящей исходящей сессии узел однократно проверяет
  диапазоны 0–7 по первому различающемуся биту. Диапазон с двумя разными ретрансляторами
  заполнен. Разрывы в любом из 160 диапазонов имеют приоритет. На весь узел действуют одна
  очередь, один исходящий запрос и один ответ за пять секунд. При неудаче возможен один
  повтор через другой источник. Лимит FIND_NODE остаётся отдельным.
* Кадр `overlay_xor_sample` содержит случайный 16-байтный `id` в hex, `count` (индекс диапазона
  относительно инициатора плюс единица) и `limit` до двух. Источник видит диапазон. Ответ
  `overlay_xor_sample_reply` возвращает `id` и массив `xor_contacts` до двух объектов с полями
  `address`, `id`, `record`. Ответ принимается однократно на той же сессии в течение пяти секунд.
* Узел передаёт только активных исходящих участников обмена с подтверждённым адресом, разрешённым
  к публикации. Подходят публичные IP с портами 1024–65535 из разных подсетей IPv4 /24 или IPv6 /64.
  Сетевая подпись подтверждает идентичность и ключи. Адрес сообщает посредник. Узел проверяет
  подпись и диапазон перед обычным отбором кандидатов. Для маршрутизации требуется новая
  аутентифицированная сессия. Подсказка не добавляет доверия и не вытесняет действующие соединения.
  При занятом лимите исходящих соединений часть диапазонов может остаться пустой.

### Сообщения и ключи

После старта при свободной очереди узел раз в две минуты проверяет один диапазон по кругу от 0 до 7.
Обновление и восстановление используют общий лимит обмена контактами. При сбое поиска инициатор
может один раз попробовать другого первого соседа с новым вызовом. Обе попытки укладываются в
исходный срок и расходуют общий лимит трёх запусков за 30 секунд. Пересылка занимает до двух мест.

Посредник в роли `xor` учитывает успешные отправки по подтверждённому ID входящего соседа сразу
для всех его соединений. За любые 30 секунд сосед может запустить один поиск, за минуту — до двух.
Второй запуск в те же 30 секунд разрешён для той же цели и того же вида запроса при разрыве
соединения со следующим узлом. Для D4 он также разрешён, если по проверенному пути уже прошли
данные TLS в обе стороны. Так после получения ключей можно сразу отправить сообщение.
Посредник не видит, какая операция прошла внутри TLS. Пара запросов может занять оба места
пересылки в одном окне и расходует весь минутный лимит соседа. Одно место остаётся для
собственного поиска узла. Переподключение входящего соседа не сбрасывает его квоту.

Собственные сообщения и повторы сначала используют DHT. Через секунду без ответа
FIND_NODE отправитель начинает проверять маршрут mesh каждые 250 мс до конца поиска.
Если маршрут отсутствует, отправитель в режиме `light` или `xor` может запросить его у соседей через
`route_query_v1` с обычным ограничением частоты. Когда маршрут доступен, отправитель
завершает поиск до открытия сессии и передаёт тот же зашифрованный конверт через mesh.
Так же работают зашифрованные команды, включая подписанные квитанции, файловые команды
для доверенных контактов и поиск ключей. Для ключей нужны маршруты для `get_identity`
и `key_material`. Если ответа на запрос записи нет, узел может повторить запрос
до двух раз с новыми метками в пределах исходного срока. Сроки ожидания на ретрансляторах
сохраняются.

Если локальный лимит FIND_NODE исчерпан до открытия сессии, отправитель может сразу передать
сообщение, зашифрованную команду или запрос ключа по доступному маршруту mesh. Дополнительный
запуск FIND_NODE не требуется. Если нет пути, канал занят, сессия не открылась или квитанция не пришла,
сообщение остаётся в очереди по правилам повторной отправки. Одновременно выполняется
один локальный поиск для сообщений. Для кадров прямой доставки v2 по-прежнему
нужно прямое соединение. Все участники должны согласовать `overlay_dm_v1`.
У каждого посредника также проверяются подписанные `overlay_responder_v1` и `overlay_xor_relay_v1`.
Посредники, которые требуют эти признаки от конечного узла, не смогут передать данные D4 для `light`. Desktop принимает личные сообщения по умолчанию, на принимающем `corsa-node` требуется
`CORSA_ACCEPT_DM=1`. Desktop использует обычную очередь повторов, правила защиты контакта и проверку
квитанций. Android остаётся лёгким клиентом.
Посредники видят цель, префикс D4, общий вызов, размеры и время передачи данных.
По повторным поискам можно заметить сохраняющийся интерес к недоступному адресату.

При потере одного XOR-соседа следующий поиск использует оставшихся. Если для D4
не хватает соседа или свободного места для поиска, очередь раз в две секунды
проверяет самое старое из таких сообщений. При наличии подходящего соседа и свободного канала
очередь может повторить отправку раньше с прежним ID, если доступен лимит поиска или маршрут mesh.
Переподключение не сбрасывает лимиты FIND_NODE и не подтверждает статус контакта.
Порядок доставки и срок ожидания квитанции сохраняются.

В режимах `xor` и `light` для каждой служебной операции нужен новый билет D4.
Все операции расходуют общий лимит поиска. Во вложенной TLS-сессии T подписывает
`overlay_contact_v1` для проверки присутствия и зашифрованных команд `dm-control`.
Если включён обработчик датаграмм, T также объявляет `contact_reactions_v1` для подписанных
датаграмм `dm_control`. Получатель сверяет отправителя с участником сессии, проверяет адресата,
лимиты и подпись датаграммы. Внутреннее подтверждение приёма не создаёт запись чата или
квитанцию доставки личного сообщения. Если поиск не начался или истёк до передачи запроса
через D4, для проверки присутствия доступна датаграмма `get_identity` с запечатанной заявкой.
Для зашифрованной команды `seen` можно запросить `reply_seen`. Получатель с поддержкой
этого поля возвращает подписанный `seen_ack` в том же потоке D4. Более ранние узлы
протокола 33 могут ответить отдельно. Проверка подписи и расписание описаны
в [протоколе присутствия](presence.md).

При первой отправке по ID узел в роли `xor` или `light` запрашивает подписанную запись и открытый ключ
вместе через DHT. Проверенные локальные данные доступны по правилам защиты контакта.
При тайм-ауте FIND_NODE или исчерпании локального лимита узел с включёнными датаграммами
может за оставшееся время запросить ключи через `get_identity` и `key_material` протокола 33.
Если текущая проверенная запись разрешает личные сообщения и подтверждает закреплённый ID
ключа публикуемого поколения, можно запросить только этот открытый ключ. Перед использованием
узел повторно сверяет привязку и запись. Такой ответ не подтверждает личность заново.
В защищённой сессии D4 узел передаёт `message.type=get_dm_keys_v1`. Получатель отвечает
только за себя. В строке JSON он возвращает подписанную запись `record` и бинарный ответ
KeyMaterialResponse в стандартном base64 в поле `key_material`. Отправитель проверяет сеть,
ID, подпись, разрешение на приём сообщений, поколение, формат ML-KEM-768, хеш и прежнюю
привязку ключа. Затем применяются штатные правила проверки номера записи. Принимается только
положительный ответ. Сбой запроса не разрешает понизить защиту.

Для сообщения нужна вторая сессия с новым секретом и вызовом. Оба поиска и их повторы
расходуют общий лимит FIND_NODE. Уведомления для пустой очереди поиск не запускают.
До поиска пути доставки отправитель проверяет, поместится ли кадр сообщения после экранирования
в строку JSON размером 128 КиБ вместе с переводом строки. Он резервирует 1024 байта для билета
и место для обёртки и секрета максимальной длины в JSON. Слишком большие сообщения
отклоняются до постановки в очередь. При запуске узел отмечает такую отправку из прежней
очереди как неудачную и сохраняет запись в истории. Перед отправкой узел проверяет размер пакета.

* Старшие 16 бит идентификатора на каждом переходе равны `0xd401`, младшие 48 случайны. Обычный
  поиск пропускает этот префикс. Вызов равен SHA-256 от строки `corsa-find-node-challenge-v1`,
  нулевого байта, длины имени сети (uint16 в прямом порядке), самого имени и 32 случайных байт.
  После проверки подписи цели посредник сохраняет пару исходных соединений. Цель запоминает до
  16 вызовов на минуту, до четырёх на подтверждённый ID последнего соседа. Повторы проверяются
  по всем соседям. При синхронном отказе в приёме запроса цель освобождает неиспользованный
  резерв. Закрытие принятой сессии билет не возвращает.
* Путь действует 20 секунд. На каждую роль допускается до восьми путей, на входное соединение
  до двух. В `overlay_dm_data` поле `id` содержит вызов в hex, `ciphertext` содержит байты TLS в base64.
  В каждом направлении разрешено до 48 частей по 24 КиБ и до 192 КиБ суммарно. Другие соединения
  не могут использовать этот путь. В таблицу mesh он не попадает.
* Конечные узлы запускают сессию v2 с областью `<сеть>/overlay_dm_v1/<вызов в hex>` и проверкой
  ожидаемой идентичности цели. Внутри TLS одна строка JSON содержит секрет, подписанный ответ и
  запрос ключей, запрос файловой сессии, служебную операцию либо личное сообщение. Получатель проверяет ответ и автора сессии, затем применяет обычные правила приёма.
  Подписанная квитанция возвращается внутри TLS. Отправитель проверяет её штатным способом, включая
  отпечаток многослойного конверта. Если подключено хранилище, даже для старого конверта
  квитанция D4 требует успешной записи или подтверждения дубликата хранилищем. Копии mesh
  в памяти недостаточно. При ошибке или отложенной записи отправитель продолжает повторы.
  При обрыве повтором управляет прежняя очередь с исходным ID.
  Отладочное событие `dht_dm_primary` показывает последний этап без ID сообщения и участников.

### Скачивание файлов

При начале и возобновлении принятой загрузки узел в роли `xor` или `light` сначала ищет отправителя
через DHT. Локальные команды идут в первую очередь по защищённому потоку. Конечным
узлам нужны поддержка файловой операции и ключи друг друга в доверенных
контактах. Посредникам достаточно прежней поддержки D4. Они видят цель
поиска, размеры и время передачи данных. Поиск идёт вне блокировки
файлового менеджера. Одновременно работает один инициатор для файлов,
между запусками проходит минимум 15 секунд. Попытки входят в общий
лимит FIND_NODE.

Внутри TLS инициатор передаёт `message.type=file_stream_v1` с обычным
билетом D4 и ждёт строку `file_ready_v1` с завершающим LF. Старый клиент
её не отправит. Если до открытия потока истёк срок ожидания FIND_NODE или исчерпан
локальный лимит поиска, узел может до минуты обмениваться с доверенным контактом
подписанными зашифрованными командами по доступному маршруту через mesh.
Новый поток D4 сразу получает приоритет. При других ошибках загрузка ждёт повтора.
Сессия принимает до 16 строк с подписанными кадрами `file_command` в
каждую сторону, до 64 КиБ на строку. Сохраняются лимиты D4 в 20 секунд,
48 частей и 192 КиБ. Отправитель кадра должен совпасть с проверенным
участником сессии, получатель — с локальным узлом. Транзит запрещён.
Сохраняются проверки подписи, доверия, повторов и хеша файла, а также
обычное шифрование. При обрыве менеджер ставит
загрузку на паузу. При следующей успешной попытке она продолжается
с проверенного смещения в частичном файле.

### Протокол 33

Для соединения нужен протокол 33 или выше. Локальный поиск отправляет FIND_NODE v2
через `corsa-mainnet`. Посредник сохраняет версию, цель и challenge запроса.
На обратном пути он восстанавливает локальный ID. На каждом участке `answer.v`
должно совпадать с `request.v`. Подпись проверяется в одной области и подтверждает
владение ключом T. Основная сеть отклоняет запросы v1.
В D4 цель проверяет билет по сохранённому запросу. Хеш секрета билета и
вложенная TLS-сессия используют `corsa-mainnet`. Ошибка проверки подписи завершает попытку.
[Формат личного сообщения](layered-encryption.md) выбирают сами участники переписки.

### Кодирование кадров

Кадр — JSON-объект UTF-8 не больше 1024 байт. Все перечисленные поля обязательны и не могут быть
`null`. Неизвестные поля, дубли ключей (включая escaped-алиасы), неверные типы, данные после объекта
и неподдерживаемые версии отвергаются. Регистр имён значим. Marshal выдаёт ровно такой порядок:

| Тип | Поля |
| --- | --- |
| `find_node` | `type`, `v`, `id`, `target`, `challenge` |
| `find_node_answer` | `type`, `v`, `id`, `target`, `pubkey`, `sig` |

В основной сети `v` равен 2. `id` — обязательное беззнаковое 64-битное число, локальное сессии и направлению;
значение 0 допустимо. `target` — ненулевая identity из 20 байт, 40 строчных hex-символов. `challenge`
содержит ровно 32 публичных байта в каноническом URL base64 без padding (43 символа). `pubkey` —
32 байта в каноническом стандартном base64 с padding (44 символа). `sig` — 64 байта в каноническом
URL base64 без padding (86 символов). Полей `issued_at`, адреса, записи и box-ключа нет. Ключ цели
проходит `identity.ParsePublicKey`, его fingerprint совпадает с `target`.

Кодек не хранит состояния. Свежесть вызова, права сессии, лимиты, дедуп, справедливость по группам и
сроки относятся к вызывающему пути. Закрытый путь в обоих peer readers использует классификатор
именованных кадров, штатные лимиты команд и исходную доказанную TLSv2-сессию с согласованными
правами. До приёма работы нужен полный снимок подходящих сессий. Для пересланного запроса
ограниченная pending-запись сохраняет исходные сессии источника и цели. Совпавший ответ
восстанавливает исходный ID запроса и использует обратный путь один раз.

### Транскрипт ответа и проверка

Подписываются байты:

```text
"corsa-find-node-answer-v1" || 0x00 || uint16be(len(network)) || network
  || target[20] || challenge[32]
```

Сеть передаётся явно: непустой UTF-8 без BOM, не больше 65535 байт. Кодек не принимает приватный ключ
и не предоставляет операцию подписи. Проверка берёт challenge и target из сохранённого запроса,
сопоставляет ID, проверяет ключ цели и вызывает проверенный `PublicKey.Verify`. Вызывающий отдельно
сопоставляет исходную сессию: чистая функция соединения не знает. Неверный пересланный ключ цели
не является доказательством нарушения соседа.

Закрытый путь цели передаёт неизменяемые network/target/challenge после списания
локальных бюджетов. Локальная подпись использует `identity.SignPayload`: RawURL Base64
декодируется в ровно 64 байта. Coordinator сохраняет завершение исходной подписи.
Инициатор проверяет тело по сохранённому запросу и исходной сессии. Подписанное cached body одинаково у максимум
трёх получателей, envelope ID каждого ответа соответствует его сессии. Локальный reservation,
consumed permit или diagnostic snapshot не являются AdmittedAtT либо сетевым подтверждением ответа.

Вектор v2 (байты seed от `00` до `1f` в hex) использует сеть `corsa-mainnet`, ID 1, цель `56475aa75463474c0285df5dbf2bcab73da65135`, challenge —
байты от `30` до `4f` включительно (hex). Транскрипт имеет 93 байта; SHA-256 равен
`076c943f3a4931bc6e89401b82b1c849d7e3dd6e3cb000935a89bb81c69836af`. Точные JSON и опубликованная
подпись цели закреплены в `internal/core/protocol/find_node_test.go`. Негативные случаи проверяют
смену сети, ID, цели и вызова, ключи малого порядка, null/overflow, неизвестные поля и неканонический
base64.
