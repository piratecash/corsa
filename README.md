# CORSA

## English

**CORSA** is a decentralized messenger and a communication layer for decentralized exchanges (DEXs). Full nodes use [DHT](docs/protocol/overlay_find_node.md) by default to find contact keys and deliver encrypted direct messages. If lookup or session setup fails, they can fall back to mesh. Clients use mesh.

Corsa requires protocol 33. Sessions, key records and messages use `corsa-mainnet`. Saved contact links can still be imported offline.

**Before upgrading**, stop Corsa and back up the entire profile directory. On startup Corsa converts readable direct messages into encrypted, owner-only [local history](docs/protocol/layered-encryption.md#protocol-33-on-mainnet). Older builds cannot read the upgraded database. Unconfirmed generation-one messages stop retrying. Check their status before sending a new message.

Current repository status:

- current Corsa version: see `internal/core/config.CorsaVersion`
- Go-based desktop and node foundation
- public Go SDK in `corsa/sdk` for embedded nodes and bots
- desktop chat-style UI with identity list and direct messaging
- mesh-style peer sync between local nodes
- node role model: `full` or `client`
- identity based on public-key fingerprint addresses
- signed and encrypted direct addressed messages over the mesh
- signed box-key discovery with local TOFU trust pinning
- every message carries a UUID, deletion flag, timestamp, and optional TTL
- messages outside the allowed clock drift are rejected and not forwarded
- encrypted notices for a specific recipient with a limited lifetime
- primary wire protocol is JSON frames over TCP

Main docs:

- **roadmap: [docs/roadmap.md](docs/roadmap.md)** — protocol evolution plan: mesh relay, gossip, routing, reputation, onion DM, BLE transport, Meshtastic bridge, and more
- architecture: [docs/architecture.md](docs/architecture.md)
- protocol: [docs/protocol.md](docs/protocol.md)
- encryption: [docs/encryption.md](docs/encryption.md)
- **privacy: [docs/privacy.md](docs/privacy.md)** — keeping your keys and history off an unencrypted disk: `CORSA_DATA_DIR` and encrypted containers, swap, hibernation
- donate: [docs/donate.md](docs/donate.md)
- [release process](docs/release.md) · [release notes](docs/release-notes/) · [archive for 0.x and 1.x](docs/release-notes/archive/)

Desktop localization:

- built-in UI languages: English, Arabic, Spanish, Chinese, Russian, French
- startup default can be set with `CORSA_LANGUAGE=en|ar|es|zh|ru|fr`
- language can also be switched directly in the desktop UI
- desktop remembers the last selected language per identity

Repository layout:

- `cmd/corsa-desktop` — desktop application with embedded local node
- `cmd/corsa-node` — standalone node process
- `sdk` — public Go SDK for embedded nodes, command execution, and bots
- `examples/sic-parvis-magna-bot` — minimal bot replying with `Sic Parvis Magna`
- `internal/core` — protocol, identity, node, services
- `docs` — architecture and protocol notes

SDK and bots:

- you can import this repository as a Go module and build your own bot on the live CORSA network
- the SDK starts a node from Go code, without requiring environment-variable configuration
- commands can be executed in-process through the same `CommandTable` used by the desktop console
- add the dependency with `go get github.com/piratecash/corsa@latest`, then import `github.com/piratecash/corsa/sdk`
- SDK docs: [docs/sdk.md](docs/sdk.md)
- mini-bot example: [examples/sic-parvis-magna-bot/main.go](examples/sic-parvis-magna-bot/main.go)

SDK example:

```go
cfg := sdk.DefaultConfig()
cfg.Node.ListenAddress = ":64648"
// AdvertisePort must be set explicitly when binding to a non-default port —
// the SDK never auto-derives the advertised port from ListenAddress.
advertisePort := uint16(64648)
cfg.Node.AdvertisePort = &advertisePort

runtime, err := sdk.New(cfg)
if err != nil {
	log.Fatal(err)
}

if err := runtime.Start(context.Background()); err != nil {
	log.Fatal(err)
}
```

Git hooks:

- hook installer: `scripts/install-hooks.sh`
- current pre-commit hook runs `make lint`
- install with: `make install-hooks`
- verify with: `make hooks-status`
- expected value: `./scripts/hooks/`

Build with **Go 1.27.5**, as declared in `go.mod`, to include the `crypto/x509` fix for [GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809). CI reads the version from `go.mod`. Historical Go 1.27.2 validation records keep their original toolchain attribution.

Run examples:

```bash
# Bind explicitly on 127.0.0.1 — the loopback-peer gate accepts dials
# from 127.0.0.1 only when ListenAddress is itself a loopback host, so
# a wildcard bind (":64646") would silently reject the second instance
# below as a non-routable peer.
CORSA_LISTEN_ADDRESS=127.0.0.1:64646 CORSA_BOOTSTRAP_PEER=127.0.0.1:64647 GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache go run ./cmd/corsa-desktop
```

```bash
# Bind port is non-default (64647), so CORSA_ADVERTISE_PORT must be set
# explicitly — the runtime never derives advertise_port from the bind
# port. Without this the node would announce 64646 to its neighbours
# and they would dial the wrong port.
CORSA_LISTEN_ADDRESS=127.0.0.1:64647 CORSA_ADVERTISE_PORT=64647 CORSA_BOOTSTRAP_PEER=127.0.0.1:64646 GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache go run ./cmd/corsa-desktop
```

Default identity files are created under `.corsa/` and are separated by listen port.

Default bootstrap seed:

- `65.108.204.190:64646`

For public or VPS nodes, the practical network settings are:

- `CORSA_LISTEN_ADDRESS` — local bind address
- `CORSA_LISTENER` — explicit inbound listener override: `1` enables listen, `0` disables it
- `CORSA_ADVERTISE_PORT` — self-reported listening port placed into `hello.advertise_port` / `welcome.advertise_port` and used on the receive side as the authoritative listening-port source when building an announce candidate from the observed TCP IP. Accepts an integer in the inclusive `1..65535` range; empty, non-numeric, or out-of-range values fall back to `64646`. Set this explicitly **whenever the externally dialable port is not `64646`** — the runtime never derives `advertise_port` from `CORSA_LISTEN_ADDRESS`, so a node bound to `:64647` (with no NAT in the loop) still advertises `64646` and is undialable until `CORSA_ADVERTISE_PORT=64647` is set. The same rule covers the NAT / port-forward / reverse-proxy case where the public dial port differs from the local bind port. The inbound TCP source port is NEVER reused as a listening port. There is no `CORSA_ADVERTISE_ADDRESS` env knob in this build: the host component of the local node's external endpoint is no longer wire-published. Each peer announces other peers using the **observed TCP source host** plus that peer's `advertise_port`, so the local node never has to declare its own external IP — neighbours learn it from the packets that actually arrive (see `docs/protocol/handshake.md` → "Advertise Convergence")
- `CORSA_BOOTSTRAP_PEERS` — comma-separated seed list
- `CORSA_DATA_DIR` — directory for all node-local files (identity keys, history, contacts, downloads, crash logs). Must already exist: the node refuses to start rather than create it, so a directory inside an unmounted encrypted container is never recreated on the plain disk. See [docs/privacy.md](docs/privacy.md)
- `CORSA_TRUST_STORE_PATH` — local pinned-contact trust database
- `CORSA_SECURE_SESSION_STORE_PATH` — downgrade protection of the secure session v2; default `secure-sessions-<port>.json` next to the peers file
- `CORSA_NODE_TYPE` — `full` or `client`
  - Full nodes keep the full mesh table. Clients cache up to 256 transit destinations when every session supports mesh route queries and the peer signs its XOR relay and DHT messaging capabilities. Direct links, address book contacts and withdrawal records are separate.
  - A client can request missing routes from its neighbors. It resumes full synchronization when a peer lacks this support. Recovery follows the mesh sync limits. This does not enable D1 on the client.
- `CORSA_D1_ROLE` — full `corsa-node` and Desktop Full nodes default to `xor`, including on upgrade. They initiate DHT lookups and relay overlay traffic. Set `responder` to answer FIND_NODE without initiating XOR lookups, or `off` to disable DHT. Restart after changing the role. Client nodes default to `light`. Android always uses `light`. These clients use existing connections to look up peers, exchange keys and deliver their own messages and files. They never relay DHT traffic or exchange lists of XOR neighbors.
  In `xor` mode the node selects the next hop by XOR distance among established authenticated sessions. The headless `corsa-node` exposes the loopback RPC `findNode` with argument `target` (40 lowercase hex digits). It returns the request and the verified signed answer. Intermediate nodes on a multihop path advertise `overlay_xor_relay_v1`; the target can use `responder`.
  In `xor` mode, a full node with a public or wildcard listener can also negotiate `overlay_xor_sample_v1`. It can share its confirmed public neighbors’ endpoints and signed identity records with compatible relays. An unpinned node fills XOR ranges at startup and after disconnects within its existing connection budget. Proxy and private peering configurations disable public sampling. Local development uses a separate loopback-only protocol. See [D2 discovery](docs/protocol/overlay_find_node.md#xor-neighbor-discovery).
  Full `xor` nodes try [DHT first for messages and contact keys](docs/protocol/overlay_find_node.md#messages-and-keys) and use mesh when lookup or session setup fails. Every DHT hop needs `overlay_dm_v1`. Desktop accepts DMs by default. Receiving headless nodes need `CORSA_ACCEPT_DM=1`. Relays see the target ID.
  For [downloads](docs/protocol/overlay_find_node.md#file-downloads), two upgraded full `xor` nodes with each other's trusted keys try DHT first. Direct connections and mesh remain available if the stream cannot be established. Relays see the file sender's ID.
  Use [`getDHTStats`](docs/rpc/routing.md#getdhtstats) in the Desktop console or `corsa-cli getDHTStats` to check the actual role, signed XOR neighbors, lookups, confirmed deliveries, traffic and mesh table size.
- `CORSA_MAX_OUTGOING_PEERS` — max outbound peer sessions, default `8`
- `CORSA_RESERVED_PIN_PEERS` — exact 40-character lowercase peer identities, separated by commas or whitespace, that the operator approves to use reserved permanent pin capacity. Each peer still needs a verified TLS identity proof.
  Для оператора нужны точные identity из 40 строчных шестнадцатеричных символов, разделённые запятыми или пробелами. Использование резерва требует успешного TLS proof.
- `CORSA_CONNECT_ONLY` — pin all outbound dialing to a single peer. Accepts an IP, an overlay address (`.onion` / `.b32.i2p`), or a DNS hostname, with or without a port (a bare host gets the default peer port); a DNS hostname is resolved once to an IP at pin time. The node drops every other outbound connection and (re)dials only this address; **incoming connections are unaffected**. Empty (default) means no restriction. This is a startup seed only — the runtime `connectOnly` RPC command can change the target or clear it. A self-pin is rejected, and the handshake self-identity guard still prevents connecting to our own identity.
- `CORSA_MAX_INCOMING_PEERS` — optional inbound peer cap; `0` means no app-level cap
- `CORSA_PENDING_RING_SIZE` — per-peer in-memory pending ring capacity (frames queued for a momentarily-offline peer), default `200`. Hard memory bound: at capacity the oldest frame for that peer is evicted (ring), never spilled to disk — the pending queue is in-memory only and does not survive a restart. Raising it lets a reconnecting peer receive more missed frames, at the cost of RAM.
- `CORSA_MAX_CLOCK_DRIFT_SECONDS` — allowed past/future clock drift for relayed messages, default `600`
- `GOMEMLIMIT` — standard Go runtime soft memory limit (honored natively, no app code). On a busy mesh the message/relay paths produce heavy short-lived garbage; between GC cycles `HeapAlloc` can briefly balloon well past the live heap (which stays ~100–150 MB). This is GC churn, not a leak — `heap_released` shows the memory is returned. Setting e.g. `GOMEMLIMIT=640MiB` makes the GC run sooner and caps those peaks (RSS/cgroup usage stays bounded) at the cost of slightly more frequent GCs. Pick a value comfortably above the live heap and the container limit; pair with a container memory limit so the soft limit and the OOM ceiling agree.
- `CORSA_PPROF_ADDR` — diagnostics only, **off by default**. When set to a loopback address (e.g. `127.0.0.1:6060`) the node starts Go's `net/http/pprof` server for memory/CPU profiling. A non-loopback host is refused at startup — the surface exposes process internals and must never face the network. Use during an active investigation, then unset:
  ```
  CORSA_PPROF_ADDR=127.0.0.1:6060 ./corsa-node
  go tool pprof http://127.0.0.1:6060/debug/pprof/heap          # what is using memory now
  go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30   # CPU
  ```

Message metadata and relay rules:

- each `SEND_MESSAGE` frame carries `message-id`, `flag`, `timestamp`, and `ttl-seconds`
- `FETCH_MESSAGE_IDS <topic>` returns only UUIDs for lightweight sync
- `FETCH_MESSAGE <topic> <uuid>` loads one message by UUID
- the preferred protocol form is one JSON object per line
- supported flags:
  - `immutable`
  - `sender-delete`
  - `any-delete`
  - `auto-delete-ttl`
- `auto-delete-ttl` messages are removed automatically after `ttl-seconds`
- nodes reject and do not forward messages that are too far in the past or future
- for direct messages, `ttl-seconds` is optional and acts as delivery lifetime counted from `created_at`
- pending direct-message delivery and delivery-receipt retry state are held in memory only (a bounded per-peer ring) and do **not** survive a node restart; recovery relies on sender-side end-to-end retry, not on-disk queue state
- desktop delivery lifecycle for outgoing direct messages is: `queued -> retrying -> failed/expired -> delivered/seen`

Node roles:

- `full` — forwards mesh traffic, including direct messages and encrypted notices
- `client` — syncs peers and contacts, stores local traffic, but does not forward mesh traffic
- `client` defaults to `CORSA_LISTENER=0`, so it keeps outbound sessions and identity sync without advertising a dialable peer endpoint
- `full` defaults to `CORSA_LISTENER=1`
- `listener` only controls whether a node accepts inbound connections; it does not change relay behavior
- even if `client` is started with `CORSA_LISTENER=1`, it must not be used as a relay for foreign traffic
- a `client` still sends its own direct messages and delivery receipts upstream; the restriction only applies to third-party traffic
- default for `corsa-node`: `full`
- default for `corsa-desktop`: `full`
- recommended future default for mobile/light client: `client`

Example:

```bash
CORSA_LISTEN_ADDRESS=:64646 \
CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
GOCACHE=$(pwd)/.gocache \
GOMODCACHE=$(pwd)/.gomodcache \
go run ./cmd/corsa-node
```

Docker example:

```bash
docker compose up -d --build
```

The container runs as non-root user `corsa` (`uid=10001`).

The included [docker-compose.yaml](docker-compose.yaml) already uses:

- `restart: unless-stopped`
- named volume `corsa-data`
- non-root runtime user

Manual `docker run` example:

```bash
docker volume create corsa-data
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_LISTEN_ADDRESS=:64646 \
  -e CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
  -v corsa-data:/home/corsa/.corsacore \
  corsa-node
```

For host bind mount usage, prepare the directory for `uid=10001` first:

```bash
mkdir -p .corsacore
sudo chown -R 10001:10001 .corsacore
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_LISTEN_ADDRESS=:64646 \
  -e CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
  -v $(pwd)/.corsacore:/home/corsa/.corsacore \
  corsa-node
```

**Permissions of the data directory.** The node refuses to start when its v2 pin store (`secure-sessions-<port>.json`), the store's marker next to the identity, or any directory above either can be changed by someone other than the node's user or root: a symlink in place of the file, a file that is not the user's `0600`, a directory that is group- or world-writable without the sticky bit, an owner that is another user. The error names the path, the violation, the process's uid and gid and the fix; the node changes no permissions itself and deletes nothing ([docs/protocol/session_v2.md](docs/protocol/session_v2.md), "Refusal to start"). Do not mount a `0777` volume. Either `chown` the volume to `uid=10001` as above, or, for a volume other users must write too, make it sticky and give the node its own subdirectory:

```bash
sudo chmod 1777 /srv/shared
sudo install -d -o 10001 -g 10001 -m 0700 /srv/shared/corsa
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_DATA_DIR=/home/corsa/data/corsa \
  -v /srv/shared:/home/corsa/data \
  corsa-node
```

Donate:

- PirateCash: `PB2vfGqfagNb12DyYTZBYWGnreyt7E4Pug`
- Cosanta: `Cbbp3meofT1ESU5p4d9ucXpXw9pxKCMEyi`
- PIRATE / COSANTA (BEP-20): `0x52be29951B0D10d5eFa48D58363a25fE5Cc097e9`
- Bitcoin: `bc1q2ph64sryt6skegze6726fp98u44kjsc5exktap`
- DASH: `Xv7U37XKp5d4fjvbeuganwhqXN7Sm4JJkt`
- Zcash (Unified Address): `u1j9x0cayrnft4lxgwjzkdew4accsq9u6r3lt2ae258ayfhqr6pef2ch25hgtujlpf45hkyd766080rdduvyzjxpaqt8x4hyemartldwcfkkny42f86tqnvgvkvw9en2nu0qu8uw6llfs0ljyz4u9un42cnlzhzkk4fn4n4g2t3fylq5j4k4s54yjksmmz8kvu2lxy4l59kqgc783qjr5`
- Monero: `4AzdEoZxeGMFkdtAxaNLAZakqEVsWpVb2at4u6966WGDiXkS7ZPyi7haeThTGUAWXVKDTmQ9DYTWRHMjGVSBW82xRQqPxkg`

Source: [pirate.cash/en/donate](https://pirate.cash/en/donate/)

---

## Русский

**CORSA** — децентрализованный мессенджер и средство связи для децентрализованных бирж (DEX). Полные узлы по умолчанию используют [DHT](docs/protocol/overlay_find_node.md) для поиска ключей и доставки зашифрованных личных сообщений. Если найти маршрут или открыть сессию не удалось, доступен резервный путь через mesh. Клиенты используют mesh.

Corsa требует протокол 33. Сессии, записи ключей и сообщения используют `corsa-mainnet`. Сохранённые ссылки контактов можно импортировать офлайн.

**Перед обновлением** остановите Corsa и сохраните резервную копию всего каталога профиля. При запуске Corsa переносит читаемые личные сообщения в зашифрованную [локальную историю](docs/protocol/layered-encryption.md#протокол-33-в-основной-сети) владельца. Старые сборки не смогут прочитать обновлённую базу. Повторы неподтверждённых сообщений первого поколения прекратятся. Проверьте их статус перед повторной отправкой вручную.

Текущее состояние репозитория:

- текущая версия Corsa: см. `internal/core/config.CorsaVersion`
- Go-основа для desktop-приложения и ноды
- публичный Go SDK в `corsa/sdk` для встраиваемых нод и ботов
- desktop UI в формате чата: список identity слева и direct messaging справа
- mesh-синхронизация между локальными узлами
- модель ролей узла: `full` или `client`
- identity через адрес как fingerprint публичного ключа
- подписанные и зашифрованные адресные direct-сообщения поверх mesh
- подписанное распространение box key и локальный TOFU trust pinning
- каждое сообщение несет UUID, флаг удаления, timestamp и опциональный TTL
- сообщения вне допустимого дрейфа времени отклоняются и не форвардятся
- зашифрованные уведомления для конкретного получателя с ограниченным сроком хранения

Основные документы:

- **дорожная карта: [docs/roadmap.ru.md](docs/roadmap.ru.md)** — план развития протокола: mesh relay, gossip, маршрутизация, репутация, onion DM, BLE транспорт, Meshtastic bridge и другое
- архитектура: [docs/architecture.md](docs/architecture.md)
- протокол: [docs/protocol.md](docs/protocol.md)
- шифрование: [docs/encryption.md](docs/encryption.md)
- **приватность: [docs/privacy.md](docs/privacy.md)** — как не держать ключи и историю на незашифрованном диске: `CORSA_DATA_DIR` и зашифрованные контейнеры, подкачка, гибернация
- донаты: [docs/donate.md](docs/donate.md)
- [порядок выпуска](docs/release.md) · [история изменений](docs/release-notes/) · [архив версий 0.x и 1.x](docs/release-notes/archive/)

Локализация desktop-клиента:

- встроенные языки UI: английский, арабский, испанский, китайский, русский и французский
- стартовый язык можно задать через `CORSA_LANGUAGE=en|ar|es|zh|ru|fr`
- язык также можно переключать прямо в desktop UI
- desktop-клиент запоминает последний выбранный язык отдельно для каждой identity

Структура репозитория:

- `cmd/corsa-desktop` — desktop-приложение со встроенной локальной нодой
- `cmd/corsa-node` — отдельный процесс ноды
- `sdk` — публичный Go SDK для встраиваемых нод, выполнения команд и ботов
- `examples/sic-parvis-magna-bot` — минимальный бот с ответом `Sic Parvis Magna`
- `internal/core` — протокол, identity, нода, сервисы
- `docs` — описание архитектуры и протокола

SDK и боты:

- этот репозиторий можно подключать как Go-модуль и строить поверх него собственного бота в сети CORSA
- SDK поднимает ноду из Go-кода без обязательной конфигурации через `env`
- команды можно выполнять in-process через тот же `CommandTable`, который использует desktop-консоль
- зависимость добавляется через `go get github.com/piratecash/corsa@latest`, затем импортируется `github.com/piratecash/corsa/sdk`
- документация по SDK: [docs/sdk.md](docs/sdk.md)
- пример минибота: [examples/sic-parvis-magna-bot/main.go](examples/sic-parvis-magna-bot/main.go)

Пример SDK:

```go
cfg := sdk.DefaultConfig()
cfg.Node.ListenAddress = ":64648"
// AdvertisePort обязательно указывать явно при не-дефолтном bind-порту —
// SDK не выводит advertise-порт из ListenAddress автоматически.
advertisePort := uint16(64648)
cfg.Node.AdvertisePort = &advertisePort

runtime, err := sdk.New(cfg)
if err != nil {
	log.Fatal(err)
}

if err := runtime.Start(context.Background()); err != nil {
	log.Fatal(err)
}
```

Git хуки:

- установщик хука: `scripts/install-hooks.sh`
- текущий `pre-commit` запускает `make lint`
- установить: `make install-hooks`
- проверить: `make hooks-status`
- ожидаемое значение: `./scripts/hooks/`

Для сборки используйте **Go 1.27.5**, указанный в `go.mod`: он включает исправление `crypto/x509` для [GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809). CI читает версию из `go.mod`. Прежние результаты проверок Go 1.27.2 сохраняют исходную привязку к toolchain.

Примеры запуска:

```bash
# Bind-имся явно на 127.0.0.1 — loopback-peer гейт принимает дайлы
# с 127.0.0.1 только если ListenAddress сам на loopback-хосте. При
# wildcard-bind (":64646") вторая инстанция ниже будет молча
# отклоняться как non-routable пир.
CORSA_LISTEN_ADDRESS=127.0.0.1:64646 CORSA_BOOTSTRAP_PEER=127.0.0.1:64647 GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache go run ./cmd/corsa-desktop
```

```bash
# Bind-порт не дефолтный (64647), поэтому CORSA_ADVERTISE_PORT нужно
# задавать явно — runtime никогда не выводит advertise_port из bind-
# порта. Без этой переменной нода будет анонсировать соседям 64646,
# и они будут дозваниваться не туда.
CORSA_LISTEN_ADDRESS=127.0.0.1:64647 CORSA_ADVERTISE_PORT=64647 CORSA_BOOTSTRAP_PEER=127.0.0.1:64646 GOCACHE=$(pwd)/.gocache GOMODCACHE=$(pwd)/.gomodcache go run ./cmd/corsa-desktop
```

По умолчанию identity-файлы создаются в `.corsa/` и разделяются по порту прослушивания.

Для публичных или VPS-нод практические сетевые настройки такие:

- `CORSA_LISTEN_ADDRESS` — локальный bind-адрес
- `CORSA_LISTENER` — явное переопределение входящего listener: `1` включает прослушивание, `0` выключает
- `CORSA_ADVERTISE_PORT` — self-reported слушающий порт, помещаемый в `hello.advertise_port` / `welcome.advertise_port` и используемый приёмной стороной как авторитетный источник listening-порта при построении announce-кандидата из observed TCP IP. Принимает целое число в диапазоне `1..65535` включительно; пустые, нечисловые или вне диапазона значения фолбэчат к `64646`. Задавайте явно **всегда, когда внешне-дайлабельный порт не равен `64646`** — runtime никогда не выводит `advertise_port` из `CORSA_LISTEN_ADDRESS`, поэтому нода с bind-ом на `:64647` (без NAT в цепочке) всё равно анонсирует `64646` и остаётся недостижимой, пока не выставлено `CORSA_ADVERTISE_PORT=64647`. То же правило покрывает NAT / port-forward / reverse-proxy случаи, когда публичный dial-порт отличается от локального bind-порта. Входящий TCP source port НИКОГДА не переиспользуется как listening-порт. В этом билде нет `CORSA_ADVERTISE_ADDRESS`: host-часть внешнего endpoint'а локальной ноды больше не публикуется на проводе. Каждый пир анонсирует других пиров парой **наблюдаемый TCP source host** + `advertise_port` этого пира, так что локальной ноде вообще не приходится сообщать свой внешний IP — соседи учат его из пакетов, которые реально приходят (см. `docs/protocol/handshake.md` → «Advertise Convergence»)
- `CORSA_BOOTSTRAP_PEERS` — список seed-нод через запятую
- `CORSA_DATA_DIR` — папка для всех локальных файлов узла (ключи identity, история, контакты, загрузки, crash-логи). Должна уже существовать: узел скорее откажется запускаться, чем создаст её, — так папка внутри несмонтированного зашифрованного контейнера никогда не пересоздаётся на открытом диске. См. [docs/privacy.md](docs/privacy.md)
- `CORSA_TRUST_STORE_PATH` — локальная база pinned-контактов
- `CORSA_SECURE_SESSION_STORE_PATH` — защита от понижения защищённой сессии v2; по умолчанию `secure-sessions-<port>.json` рядом с файлом пиров
- `CORSA_NODE_TYPE` — `full` или `client`
  - Узлы `full` хранят полную таблицу mesh. Клиент хранит до 256 транзитных направлений, если во всех сессиях доступен запрос маршрута mesh и каждый сосед подписью подтвердил поддержку XOR и сообщений через DHT. Прямые связи, контакты адресной книги и записи об отзыве маршрутов учитываются отдельно.
  - Клиент запрашивает недостающие маршруты у соседей. При появлении соседа без этой поддержки он возобновляет полную синхронизацию с учётом лимитов mesh. Роль D1 на клиенте не включается.
- `CORSA_D1_ROLE` — полные узлы `corsa-node` и Desktop Full по умолчанию работают в режиме `xor`, включая обновление существующей установки. Они запускают поиск DHT и пересылают чужой трафик. Роль `responder` позволяет отвечать на FIND_NODE без собственного XOR-поиска. Чтобы отключить DHT, укажите `off` и перезапустите узел. В режиме `client` по умолчанию действует `light`. Android всегда использует `light`. Для поиска, обмена ключами и доставки собственных сообщений и файлов клиент использует уже открытые соединения. Он не пересылает чужой трафик DHT и не обменивается списками XOR-соседей.
  Значение `xor` включает выбор следующего узла по XOR-расстоянию среди установленных аутентифицированных сессий. В консольном `corsa-node` доступен локальный RPC `findNode`. Он принимает `target` (40 шестнадцатеричных цифр в нижнем регистре) и возвращает запрос и проверенный подписанный ответ. Посредники объявляют `overlay_xor_relay_v1`, а для цели достаточно роли `responder`.
  В роли `xor` полный узел, слушающий на публичном IP или на всех интерфейсах, может согласовать `overlay_xor_sample_v1`. Он передаёт совместимым соседям подтверждённые публичные адреса других участников и их подписанные записи. Без `CORSA_CONNECT_ONLY` узел пополняет XOR-диапазоны при старте и после разрывов в пределах текущего лимита соединений. Прокси и режим частной сети отключают публичный обмен. Для loopback действует отдельный протокол. [Подробнее о D2](docs/protocol/overlay_find_node.md#подбор-xor-соседей).
  В роли `xor` полный узел сначала ищет путь для [личных сообщений и ключей контакта через DHT](docs/protocol/overlay_find_node.md#сообщения-и-ключи). При неудаче поиска или установки сессии он использует mesh. На каждом участке пути DHT требуется `overlay_dm_v1`. Desktop принимает сообщения по умолчанию. На принимающем `corsa-node` требуется `CORSA_ACCEPT_DM=1`. Посредники видят ID цели.
  При [скачивании файлов](docs/protocol/overlay_find_node.md#скачивание-файлов) два обновлённых полных узла `xor` с доверенными ключами друг друга сначала пробуют DHT. Если открыть поток не удалось, доступны прямая связь и mesh. Посредники видят ID отправителя файла.
  Команда [`getDHTStats`](docs/rpc/routing.md#getdhtstats-1) в консоли Desktop или `corsa-cli getDHTStats` показывает фактическую роль, число XOR-соседей, результаты поиска, подтверждённые доставки, трафик и размер таблицы mesh.
- `CORSA_MAX_OUTGOING_PEERS` — максимум исходящих peer-session, по умолчанию `8`
- `CORSA_MAX_INCOMING_PEERS` — опциональный лимит на входящие peer-соединения; `0` означает без app-level лимита
- `CORSA_PENDING_RING_SIZE` — ёмкость in-memory пер-пирового кольца pending (фреймы в очереди для временно-офлайн пира), по умолчанию `200`. Жёсткий лимит памяти: при переполнении вытесняется самый старый фрейм этого пира (кольцо), на диск ничего не сбрасывается — pending-очередь живёт только в памяти и не переживает рестарт. Увеличение позволяет переподключившемуся пиру получить больше пропущенных фреймов ценой RAM.
- `CORSA_MAX_CLOCK_DRIFT_SECONDS` — допустимый дрейф времени для ретранслируемых сообщений, по умолчанию `600`
- `GOMEMLIMIT` — стандартный soft memory limit Go-рантайма (честно учитывается без кода приложения). На нагруженной сети message/relay пути создают много короткоживущего мусора; между GC-циклами `HeapAlloc` может ненадолго раздуваться сильно выше живого heap (который держится ~100–150 МБ). Это GC churn, не утечка — `heap_released` показывает, что память возвращена. Установка, например, `GOMEMLIMIT=640MiB` заставляет GC срабатывать раньше и ограничивает пики (RSS/cgroup usage остаётся в рамках) ценой чуть более частых GC. Берите значение с запасом над живым heap и над лимитом контейнера; задавайте вместе с memory-лимитом контейнера, чтобы soft-лимит и OOM-потолок согласовывались.

Метаданные сообщений и правила relay:

- каждый `SEND_MESSAGE` кадр несет `message-id`, `flag`, `timestamp` и `ttl-seconds`
- `FETCH_MESSAGE_IDS <topic>` возвращает только UUID для легкой синхронизации
- `FETCH_MESSAGE <topic> <uuid>` загружает одно сообщение по UUID
- поддерживаемые флаги:
  - `immutable`
  - `sender-delete`
  - `any-delete`
  - `auto-delete-ttl`
- сообщения с `auto-delete-ttl` автоматически удаляются после `ttl-seconds`
- ноды отклоняют и не форвардят сообщения, которые слишком далеко в прошлом или будущем
- для direct message поле `ttl-seconds` опционально и задает срок доставки, считающийся от `created_at`
- состояние очереди доставки direct message и retry delivery receipt хранится только в памяти (ограниченное пер-пировое кольцо) и **не** переживает рестарт ноды; восстановление — через end-to-end retry на стороне отправителя, а не через on-disk queue state
- desktop показывает жизненный цикл исходящего direct message как: `queued -> retrying -> failed/expired -> delivered/seen`
- основной wire-format теперь: один JSON-объект на строку

Роли узла:

- `full` — пересылает трафик mesh-сети, включая личные сообщения и зашифрованные уведомления
- `client` — синкает peers и contacts, хранит локальный трафик, но не делает mesh-forwarding
- `client` по умолчанию работает с `CORSA_LISTENER=0`, то есть держит исходящие сессии и синхронизацию identity без объявления dialable peer endpoint
- `full` по умолчанию работает с `CORSA_LISTENER=1`
- `listener` управляет только входящими соединениями и не меняет relay-роль узла
- даже если `client` запущен с `CORSA_LISTENER=1`, его нельзя использовать как relay для чужого трафика
- при этом `client` все равно отправляет свои собственные direct messages и delivery receipts вверх по upstream; ограничение касается только чужого трафика
- значение по умолчанию для `corsa-node`: `full`
- значение по умолчанию для `corsa-desktop`: `full`
- рекомендуемое будущее значение для mobile/light client: `client`

Bootstrap seed по умолчанию:

- `65.108.204.190:64646`

Пример:

```bash
CORSA_LISTEN_ADDRESS=:64646 \
CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
GOCACHE=$(pwd)/.gocache \
GOMODCACHE=$(pwd)/.gomodcache \
go run ./cmd/corsa-node
```

Пример через Docker:

```bash
docker compose up -d --build
```

Контейнер запускается не от `root`, а от пользователя `corsa` (`uid=10001`).

[docker-compose.yaml](docker-compose.yaml) уже использует:

- `restart: unless-stopped`
- named volume `corsa-data`
- запуск не от `root`

Ручной пример через `docker run`:

```bash
docker volume create corsa-data
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_LISTEN_ADDRESS=:64646 \
  -e CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
  -v corsa-data:/home/corsa/.corsacore \
  corsa-node
```

Для использования bind mount с хоста сначала подготовь каталог под `uid=10001`:

```bash
mkdir -p .corsacore
sudo chown -R 10001:10001 .corsacore
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_LISTEN_ADDRESS=:64646 \
  -e CORSA_BOOTSTRAP_PEERS=65.108.204.190:64646 \
  -v $(pwd)/.corsacore:/home/corsa/.corsacore \
  corsa-node
```

**Права каталога данных.** Узел отказывается стартовать, если его хранилище pin v2 (`secure-sessions-<port>.json`), маркер хранилища рядом с identity или любой каталог над ними может изменить кто-то кроме пользователя узла и root: symlink вместо файла, файл не `0600` пользователя узла, каталог с записью для группы или всех без sticky-бита, владелец — другой пользователь. Ошибка называет путь, нарушение, uid и gid процесса и способ исправления; сам узел права не меняет и ничего не удаляет ([docs/protocol/session_v2.md](docs/protocol/session_v2.md), «Отказ старта»). Не монтируй том `0777`. Либо сделай `chown` тома на `uid=10001`, как выше, либо, если в том должны писать и другие пользователи, сделай его sticky и выдели узлу собственный подкаталог:

```bash
sudo chmod 1777 /srv/shared
sudo install -d -o 10001 -g 10001 -m 0700 /srv/shared/corsa
docker run -d -p 64646:64646 \
  --name corsa-node \
  --restart unless-stopped \
  -e CORSA_DATA_DIR=/home/corsa/data/corsa \
  -v /srv/shared:/home/corsa/data \
  corsa-node
```

Donate:

- PirateCash: `PB2vfGqfagNb12DyYTZBYWGnreyt7E4Pug`
- Cosanta: `Cbbp3meofT1ESU5p4d9ucXpXw9pxKCMEyi`
- PIRATE / COSANTA (BEP-20): `0x52be29951B0D10d5eFa48D58363a25fE5Cc097e9`
- Bitcoin: `bc1q2ph64sryt6skegze6726fp98u44kjsc5exktap`
- DASH: `Xv7U37XKp5d4fjvbeuganwhqXN7Sm4JJkt`
- Zcash (Unified Address): `u1j9x0cayrnft4lxgwjzkdew4accsq9u6r3lt2ae258ayfhqr6pef2ch25hgtujlpf45hkyd766080rdduvyzjxpaqt8x4hyemartldwcfkkny42f86tqnvgvkvw9en2nu0qu8uw6llfs0ljyz4u9un42cnlzhzkk4fn4n4g2t3fylq5j4k4s54yjksmmz8kvu2lxy4l59kqgc783qjr5`
- Monero: `4AzdEoZxeGMFkdtAxaNLAZakqEVsWpVb2at4u6966WGDiXkS7ZPyi7haeThTGUAWXVKDTmQ9DYTWRHMjGVSBW82xRQqPxkg`

Источник: [pirate.cash/en/donate](https://pirate.cash/en/donate/)
