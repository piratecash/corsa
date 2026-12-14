# FIND_NODE v1

## English

The headless node defaults to `CORSA_D1_ROLE=off`. A full node in `responder` mode can answer
FIND_NODE. In `xor` mode the local `findNode` RPC starts a lookup, and a relay can forward a request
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

### Frame encoding

Frames are UTF-8 JSON objects, at most 1024 bytes. Every listed field is required and non-null;
unknown fields, duplicate keys (including escaped aliases), wrong types, trailing data and unsupported
versions are refused. Field names are case sensitive. Marshaling emits exactly this order:

| Type | Fields |
| --- | --- |
| `find_node` | `type`, `v`, `id`, `target`, `challenge` |
| `find_node_answer` | `type`, `v`, `id`, `target`, `pubkey`, `sig` |

`v` is 1. `id` is an unsigned 64-bit integer local to a session and direction, including 0; it must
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

The test vector uses network `gazeta-devnet`, ID 1, target
`ba8112fa4ba3d6f934b2ad2aa06966023d56e1ee` and challenge bytes `30` through `4f` (hex). The transcript
is 93 bytes; its SHA-256 is `5cb7e64704431c96f0eb7883b6b6909a26bf115f2b02f48878c6e8852c6c0dfe`.
Exact request/answer bytes and the published target signature are pinned by
`internal/core/protocol/find_node_test.go`. Negative cases include changed network, ID, target and
challenge, small-order keys, null/overflow fields, unknown fields and noncanonical base64.

## Русский

По умолчанию в `corsa-node` действует `CORSA_D1_ROLE=off`. Полный узел в роли `responder`
может ответить на FIND_NODE. Роль `xor` также позволяет начать поиск через локальный RPC
`findNode` и переслать запрос по аутентифицированной сессии более близкому узлу или самой цели.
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

### Кодирование кадров

Кадр — JSON-объект UTF-8 не больше 1024 байт. Все перечисленные поля обязательны и не могут быть
`null`. Неизвестные поля, дубли ключей (включая escaped-алиасы), неверные типы, данные после объекта
и неподдерживаемые версии отвергаются. Регистр имён значим. Marshal выдаёт ровно такой порядок:

| Тип | Поля |
| --- | --- |
| `find_node` | `type`, `v`, `id`, `target`, `challenge` |
| `find_node_answer` | `type`, `v`, `id`, `target`, `pubkey`, `sig` |

`v` равен 1. `id` — обязательное беззнаковое 64-битное число, локальное сессии и направлению;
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

Вектор: сеть `gazeta-devnet`, ID 1, цель `ba8112fa4ba3d6f934b2ad2aa06966023d56e1ee`, challenge —
байты от `30` до `4f` включительно (hex). Транскрипт имеет 93 байта; SHA-256 равен
`5cb7e64704431c96f0eb7883b6b6909a26bf115f2b02f48878c6e8852c6c0dfe`. Точные JSON и опубликованная
подпись цели закреплены в `internal/core/protocol/find_node_test.go`. Негативные случаи проверяют
смену сети, ID, цели и вызова, ключи малого порядка, null/overflow, неизвестные поля и неканонический
base64.
