# CORSA Protocol

## English

### Status

- version: `v3` (minimum: `v2`)
- stability: experimental
- transport: plain TCP
- framing: line-based UTF-8 terminated by `\n`
- frame format: JSON object per line
- identity: `ed25519`
- message encryption: `X25519 + AES-GCM`
- direct-message signatures: `ed25519`

Related documentation:

- [encryption.md](../encryption.md) — cryptographic primitives
- [mesh.md](../mesh.md) — mesh network topology, peer scoring, gossip
- [presence.md](presence.md) — per-contact presence: the four states, what each rests on, the liveness probe, the first-hop guard set, and the `fetch_presence` / `fetch_first_hop_guards` commands
- [session_v2.md](session_v2.md) — the secure session v2: TLS 1.3 plus an Ed25519 identity proof over the connection's exporter, which stops a relayed `auth_session` proof. Used between nodes from protocol version 31; an old node is served over v1
- [layered-encryption.md](layered-encryption.md) — layered encryption: layer kinds, profiles, the post-quantum layer key derived from the identity seed, the ciphertext context `H` and the `lp1.` blob, how a node admits a profile-1 direct message, the `layer_rejected` notice, sending under the protection gate, the queue of pending messages, terminal statuses and the interface (§19–§21)
- [overlay_role.md](overlay_role.md) — the overlay role classification `Q(NodeID)`: hash, canonical input, extracted bit and test vectors. ⚠️ Contract only — the mechanism using it is **not accepted**, and computing `Q` is classification, never authentication
- [debug.md](../debug.md) — log levels and protocol tracing

### Command index

Every frame carries a `type` field that determines the command. Commands are grouped by function below. Each link leads to a page with request/response format, field descriptions, validation rules, and sequence diagrams.

| Group | Commands | Description |
|---|---|---|
| [Handshake](handshake.md) | `hello`, `welcome`, `auth_session`, `auth_ok`, `ping`, `pong` | Connection lifecycle, authentication, heartbeat |
| [Messaging](messaging.md) | `send_message`, `import_message`, `fetch_messages`, `fetch_message`, `fetch_message_ids`, `fetch_inbox`, `fetch_pending_messages` | Store, retrieve, and track direct messages |
| [Realtime delivery](realtime.md) | `push_message`, `push_delivery_receipt`, `ack_delete` | Live push at auth-time subscription, backlog replay, acknowledgement |
| [Delivery receipts](delivery.md) | `send_delivery_receipt`, `fetch_delivery_receipts` | Delivery and seen tracking |
| [Message delivery](message_delivery.md) | — | Sender-owned delivery: the reachability hold, the per-recipient queue, the retry budget |
| [Contacts](contacts.md) | `fetch_contacts`, `fetch_trusted_contacts`, `import_contacts`, `fetch_identities`, `search_identities`, `fetch_dm_headers` | Identity management and contact exchange |
| [Peers](peers.md) | `get_peers`, `announce_peer`, `add_peer`, `fetch_peer_health`, `fetch_network_stats`, `fetch_traffic_history` | Peer discovery, health monitoring, network stats, traffic history |
| [Relay](relay.md) | `relay_message`, `relay_hop_ack`, `fetch_relay_status` | Hop-by-hop message forwarding (Iteration 1, capability-gated by `mesh_relay_v1`) |
| [Gazeta](gazeta.md) | `publish_notice`, `fetch_notices` | Anonymous encrypted notice board |
| [Errors](errors.md) | `error` | All error codes and their meaning |

### Handler scope

Not every command is available on every connection type. Commands are split across two dispatchers: `dispatchNetworkFrame` handles the TCP data port (handshake + P2P wire protocol), `handleLocalFrameDispatch` handles local/RPC commands. Data-only commands are never accepted on the TCP data port — a remote peer sending them receives `unknown_command` (see [command-isolation.md](../command-isolation.md)).

**Handshake commands** (no auth required):

| Command | Local (RPC/UI) | Remote (inbound peer) | Outbound peer session |
|---|---|---|---|
| `hello` / `welcome` | yes | yes | — |
| `auth_session` / `auth_ok` | — | yes | — |
| `ping` / `pong` | yes | yes | yes |

**P2P wire commands** (auth required — unauthenticated peer receives `auth_required`):

| Command | Local (RPC/UI) | Remote (inbound peer) | Outbound peer session |
|---|---|---|---|
| `get_peers` | yes | yes | yes (syncPeerSession) |
| `fetch_contacts` | yes | yes | yes (syncContactsViaSession) |
| `push_message` | — | yes | yes |
| `push_delivery_receipt` | — | yes | yes |
| `ack_delete` | — | yes | — |
| `announce_peer` | — | yes | yes |
| `relay_message` | — | yes (capability-gated) | yes (capability-gated) |
| `relay_hop_ack` | — | yes (capability-gated) | yes (capability-gated) |
| `announce_routes` | — | yes (capability-gated) | yes (capability-gated) |
| `file_command` | — | yes (capability-gated) | — |

**Data-only commands** (local/RPC only — remote peer receives `unknown_command`):

| Command | Local (RPC/UI) | Remote (inbound peer) | Outbound peer session |
|---|---|---|---|
| `send_message` | yes | — | — |
| `import_message` | yes | — | — |
| `fetch_messages` | yes | — | — |
| `fetch_message` | yes | — | — |
| `fetch_message_ids` | yes | — | — |
| `fetch_inbox` | yes | — | — |
| `fetch_pending_messages` | yes | — | — |
| `send_delivery_receipt` | yes | — | — |
| `fetch_delivery_receipts` | yes | — | — |
| `fetch_trusted_contacts` | yes | — | — |
| `import_contacts` | yes | — | — |
| `fetch_identities` | yes | — | — |
| `search_identities` | yes (in-process only) | — | — |
| `fetch_dm_headers` | yes | — | — |
| `add_peer` | yes | — | — |
| `fetch_peer_health` | yes | — | — |
| `fetch_network_stats` | yes | — | — |
| `fetch_traffic_history` | yes | — | — |
| `fetch_relay_status` | yes | — | — |
| `publish_notice` | yes | — | — |
| `fetch_notices` | yes | — | — |
| `fetch_reachable_ids` | yes | — | — |
| `fetch_presence` | yes | — | — |
| `fetch_first_hop_guards` | yes | — | — |
| `delete_trusted_contact` | yes | — | — |

### Network config

Environment variables:

- `CORSA_LISTEN_ADDRESS` — TCP listen address
- `CORSA_LISTENER` — `1` force listener on, `0` force off
- `CORSA_ADVERTISE_PORT` — self-reported listening port for `hello.advertise_port` / `welcome.advertise_port` (1..65535, falls back to `64646`). Set this whenever the externally dialable port is NOT `64646` — the runtime never derives `advertise_port` from `CORSA_LISTEN_ADDRESS`, so a node bound to a non-default port (with or without NAT) silently announces `64646` until this variable is set. The local node's external host is no longer wire-published; neighbours announce this node using the observed TCP source host plus this port
- `CORSA_BOOTSTRAP_PEER` — single bootstrap address
- `CORSA_BOOTSTRAP_PEERS` — comma-separated bootstrap list (overrides `CORSA_BOOTSTRAP_PEER`)
- `CORSA_IDENTITY_PATH` — path to identity key file
- `CORSA_TRUST_STORE_PATH` — path to trust store
- `CORSA_SECURE_SESSION_STORE_PATH` — downgrade protection of the secure session v2 (identities that proved v2, endpoints reached over it); default `secure-sessions-<port>.json` next to the peers file ([session_v2.md](session_v2.md))
- `CORSA_PEERS_PATH` — path to persisted peer list
- `CORSA_PROXY` — SOCKS5 proxy for Tor/overlay networks
- `CORSA_NODE_TYPE` — `full` (relay) or `client` (no relay)
- `CORSA_MAX_OUTGOING_PEERS` — outbound session cap (default: `8`)
- `CORSA_MAX_INCOMING_PEERS` — inbound cap (`0` = unlimited)
- `CORSA_MAX_CLOCK_DRIFT_SECONDS` — message timestamp tolerance (default: `600`)
- `CORSA_LOG_LEVEL` — log verbosity: `trace`, `debug`, `info`, `warn`, `error` (see [debug.md](../debug.md))

Defaults:

- seed peer: `65.108.204.190:64646`
- default port: `64646`
- `full` nodes listen for inbound peers; `client` nodes do not
- `listener` controls inbound reachability only, not the relay role
- pending outbound frames and relay-retry state are in-memory only (bounded per-peer ring) and do NOT survive restarts; recovery is sender-side end-to-end retry (queue-state disk persistence was removed — see [relay.md](relay.md) INV-8)

### Message lifecycle (high-level)

```mermaid
sequenceDiagram
    participant S as Sender
    participant R1 as Relay A
    participant R2 as Relay B
    participant D as Recipient

    S->>R1: send_message(dm)
    R1->>R1: store in topics["dm"]
    par Push (instant)
        R1-->>D: push_message (if subscribed)
    and Gossip (mesh)
        R1->>R2: gossip_message
    end
    D->>R1: ack_delete(dm)
    D->>R1: send_delivery_receipt(delivered)
    R1-->>S: push_delivery_receipt(delivered)
    S->>R1: ack_delete(receipt)
    Note over S,D: Recipient opens chat
    D->>R1: send_delivery_receipt(seen)
    R1-->>S: push_delivery_receipt(seen)
    S->>R1: ack_delete(receipt)
```

*Message lifecycle — from send to seen*

Push and gossip are independent mechanisms that run in parallel. Push optimises latency for locally connected recipients. Gossip ensures every relay stores a copy so the recipient can retrieve the message from any node it reconnects to.

### Current desktop flow

1. load/create identity
2. load/create trust store
3. start embedded local node
4. sync peers and contacts
5. fetch contacts
6. fetch topic traffic
7. fetch and decrypt readable direct messages
8. fetch Gazeta notices
9. for `client` nodes, keep an upstream authenticated session for realtime DM routing (the inbox route is auto-registered at auth)

---

## Русский

### Статус

- версия: `v3` (минимум: `v2`)
- стабильность: experimental
- транспорт: plain TCP
- фрейминг: UTF-8 строки, разделённые `\n`
- формат кадра: JSON-объект на строку
- identity: `ed25519`
- шифрование сообщений: `X25519 + AES-GCM`
- подписи direct messages: `ed25519`

Связанная документация:

- [encryption.md](../encryption.md) — криптографические примитивы
- [mesh.md](../mesh.md) — топология mesh-сети, scoring пиров, gossip
- [presence.md](presence.md) — присутствие контакта: четыре состояния, на чём каждое стоит, liveness-проба, набор guard-ов первого хопа и команды `fetch_presence` / `fetch_first_hop_guards`
- [session_v2.md](session_v2.md) — защищённая сессия v2: TLS 1.3 и доказательство identity Ed25519 над экспортёром соединения, которое не даёт переслать доказательство `auth_session`. Узлы используют её с версии протокола 31; со старым узлом — v1
- [layered-encryption.md](layered-encryption.md) — послойное шифрование: kind слоёв, профили, постквантовый ключ слоя из зерна идентичности, контекст шифротекста `H`, блоб `lp1.`, приём узлом личного сообщения профиля 1, уведомление `layer_rejected`, отправка через шлюз защиты, очередь ожидающих сообщений, конечные статусы и интерфейс (§19–§21)
- [overlay_role.md](overlay_role.md) — классификация ролей оверлея `Q(NodeID)`: хеш, каноническая форма входа, извлекаемый бит и тестовые векторы. ⚠️ Только контракт — механизм, который её использует, **не принят**, а вычисление `Q` есть классификация, а не аутентификация
- [debug.md](../debug.md) — уровни логирования и трассировка протокола

### Индекс команд

Каждый кадр содержит поле `type`, определяющее команду. Команды сгруппированы по назначению. Каждая ссылка ведёт на страницу с форматом запроса/ответа, описанием полей, правилами валидации и sequence-диаграммами.

| Группа | Команды | Описание |
|---|---|---|
| [Handshake](handshake.md) | `hello`, `welcome`, `auth_session`, `auth_ok`, `ping`, `pong` | Жизненный цикл соединения, аутентификация, heartbeat |
| [Сообщения](messaging.md) | `send_message`, `import_message`, `fetch_messages`, `fetch_message`, `fetch_message_ids`, `fetch_inbox`, `fetch_pending_messages` | Хранение, получение и отслеживание DM |
| [Realtime-доставка](realtime.md) | `push_message`, `push_delivery_receipt`, `ack_delete` | Live push по auth-time подписке, replay бэклога, подтверждения |
| [Delivery receipts](delivery.md) | `send_delivery_receipt`, `fetch_delivery_receipts` | Отслеживание доставки и просмотра |
| [Message delivery](message_delivery.md) | — | Доставка на стороне отправителя: удержание по достижимости, очередь на получателя, бюджет повторов |
| [Контакты](contacts.md) | `fetch_contacts`, `fetch_trusted_contacts`, `import_contacts`, `fetch_identities`, `search_identities`, `fetch_dm_headers` | Управление identity и обмен контактами |
| [Пиры](peers.md) | `get_peers`, `announce_peer`, `add_peer`, `fetch_peer_health`, `fetch_network_stats`, `fetch_traffic_history` | Обнаружение пиров, мониторинг, статистика, история трафика |
| [Ретрансляция](relay.md) | `relay_message`, `relay_hop_ack`, `fetch_relay_status` | Пошаговая пересылка сообщений (Итерация 1, ограничение по capability `mesh_relay_v1`) |
| [Gazeta](gazeta.md) | `publish_notice`, `fetch_notices` | Анонимная зашифрованная доска объявлений |
| [Ошибки](errors.md) | `error` | Все коды ошибок и их значение |

### Область видимости обработчиков

Не каждая команда доступна на каждом типе соединения. Команды разделены между двумя диспетчерами: `dispatchNetworkFrame` обрабатывает TCP data port (handshake + P2P wire протокол), `handleLocalFrameDispatch` обрабатывает локальные/RPC команды. Data-only команды никогда не принимаются на TCP data port — удалённый пир получает `unknown_command` (см. [command-isolation.md](../command-isolation.md)).

**Handshake команды** (авторизация не требуется):

| Команда | Локальный (RPC/UI) | Удалённый (входящий пир) | Исходящая peer session |
|---|---|---|---|
| `hello` / `welcome` | да | да | — |
| `auth_session` / `auth_ok` | — | да | — |
| `ping` / `pong` | да | да | да |

**P2P wire команды** (требуется авторизация — неаутентифицированный пир получает `auth_required`):

| Команда | Локальный (RPC/UI) | Удалённый (входящий пир) | Исходящая peer session |
|---|---|---|---|
| `get_peers` | да | да | да (syncPeerSession) |
| `fetch_contacts` | да | да | да (syncContactsViaSession) |
| `push_message` | — | да | да |
| `push_delivery_receipt` | — | да | да |
| `ack_delete` | — | да | — |
| `announce_peer` | — | да | да |
| `relay_message` | — | да (capability-gated) | да (capability-gated) |
| `relay_hop_ack` | — | да (capability-gated) | да (capability-gated) |
| `announce_routes` | — | да (capability-gated) | да (capability-gated) |
| `file_command` | — | да (capability-gated) | — |

**Data-only команды** (только локально/RPC — удалённый пир получает `unknown_command`):

| Команда | Локальный (RPC/UI) | Удалённый (входящий пир) | Исходящая peer session |
|---|---|---|---|
| `send_message` | да | — | — |
| `import_message` | да | — | — |
| `fetch_messages` | да | — | — |
| `fetch_message` | да | — | — |
| `fetch_message_ids` | да | — | — |
| `fetch_inbox` | да | — | — |
| `fetch_pending_messages` | да | — | — |
| `send_delivery_receipt` | да | — | — |
| `fetch_delivery_receipts` | да | — | — |
| `fetch_trusted_contacts` | да | — | — |
| `import_contacts` | да | — | — |
| `fetch_identities` | да | — | — |
| `search_identities` | да (только внутри процесса) | — | — |
| `fetch_dm_headers` | да | — | — |
| `add_peer` | да | — | — |
| `fetch_peer_health` | да | — | — |
| `fetch_network_stats` | да | — | — |
| `fetch_traffic_history` | да | — | — |
| `fetch_relay_status` | да | — | — |
| `publish_notice` | да | — | — |
| `fetch_notices` | да | — | — |
| `fetch_reachable_ids` | да | — | — |
| `fetch_presence` | да | — | — |
| `fetch_first_hop_guards` | да | — | — |
| `delete_trusted_contact` | да | — | — |

### Сетевой конфиг

Переменные окружения:

- `CORSA_LISTEN_ADDRESS` — адрес TCP-листенера
- `CORSA_LISTENER` — `1` включить листенер, `0` выключить
- `CORSA_ADVERTISE_PORT` — self-reported listening-порт для `hello.advertise_port` / `welcome.advertise_port` (1..65535, fallback `64646`). Задавайте всегда, когда внешне-дайлабельный порт не равен `64646` — runtime никогда не выводит `advertise_port` из `CORSA_LISTEN_ADDRESS`, поэтому нода с bind-ом на не-дефолтный порт (с NAT или без) молча анонсирует `64646`, пока эта переменная не выставлена. Host локальной ноды больше не публикуется на проводе — соседи анонсируют эту ноду парой observed TCP source host + этот порт
- `CORSA_BOOTSTRAP_PEER` — один bootstrap-адрес
- `CORSA_BOOTSTRAP_PEERS` — список через запятую (имеет приоритет над `CORSA_BOOTSTRAP_PEER`)
- `CORSA_IDENTITY_PATH` — путь к файлу identity key
- `CORSA_TRUST_STORE_PATH` — путь к trust store
- `CORSA_SECURE_SESSION_STORE_PATH` — защита от понижения защищённой сессии v2 (identity, доказавшие v2, и адреса, достигнутые по ней); по умолчанию `secure-sessions-<port>.json` рядом с файлом пиров ([session_v2.md](session_v2.md))
- `CORSA_PEERS_PATH` — путь к персистированному списку пиров
- `CORSA_PROXY` — SOCKS5-прокси для Tor/overlay сетей
- `CORSA_NODE_TYPE` — `full` (relay) или `client` (без relay)
- `CORSA_MAX_OUTGOING_PEERS` — лимит исходящих сессий (по умолчанию: `8`)
- `CORSA_MAX_INCOMING_PEERS` — лимит входящих (`0` = без ограничений)
- `CORSA_MAX_CLOCK_DRIFT_SECONDS` — допустимое расхождение timestamp (по умолчанию: `600`)
- `CORSA_LOG_LEVEL` — уровень логирования: `trace`, `debug`, `info`, `warn`, `error` (см. [debug.md](../debug.md))

Значения по умолчанию:

- seed peer: `65.108.204.190:64646`
- порт по умолчанию: `64646`
- `full`-ноды слушают входящие; `client`-ноды — нет
- `listener` управляет только входящей доступностью, не relay-ролью
- pending-фреймы и relay-retry состояние только в памяти (ограниченное пер-пировое кольцо) и НЕ переживают рестарт; восстановление — end-to-end retry на стороне отправителя (дисковый персист queue-state убран — см. [relay.md](relay.md) INV-8)

### Жизненный цикл сообщения (верхнеуровневый)

```mermaid
sequenceDiagram
    participant S as Отправитель
    participant R1 as Relay A
    participant R2 as Relay B
    participant D as Получатель

    S->>R1: send_message(dm)
    R1->>R1: сохранение в topics["dm"]
    par Push (мгновенный)
        R1-->>D: push_message (если подписан)
    and Gossip (mesh)
        R1->>R2: gossip_message
    end
    D->>R1: ack_delete(dm)
    D->>R1: send_delivery_receipt(delivered)
    R1-->>S: push_delivery_receipt(delivered)
    S->>R1: ack_delete(receipt)
    Note over S,D: Получатель открывает чат
    D->>R1: send_delivery_receipt(seen)
    R1-->>S: push_delivery_receipt(seen)
    S->>R1: ack_delete(receipt)
```

*Жизненный цикл сообщения — от отправки до прочтения*

Push и gossip — независимые механизмы, работающие параллельно. Push оптимизирует латентность для локально подключённых получателей. Gossip гарантирует, что каждый relay хранит копию, и получатель может забрать сообщение с любой ноды, к которой переподключится.

### Текущий desktop flow

1. загрузка/создание identity
2. загрузка/создание trust store
3. запуск встроенной локальной ноды
4. синк peers и contacts
5. получение списка contacts
6. получение topic traffic
7. получение и локальная расшифровка direct messages
8. получение notices из Gazeta
9. для `client`-узлов удержание upstream аутентифицированной сессии для realtime-маршрутизации `dm` (inbox-маршрут авто-регистрируется на auth)
