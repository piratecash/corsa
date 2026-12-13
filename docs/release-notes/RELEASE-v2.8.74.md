# Corsa v2.8.74

## English

### Post-quantum encryption for direct messages

Corsa 2.8.74 adds post-quantum encryption to direct messages in Desktop and the SDK. With a compatible key from a contact's verified identity record, Corsa adds a second layer of encryption designed to keep recorded messages confidential even if a future quantum computer can break X25519.

The outer layer uses HPKE with ML-KEM-768, HKDF-SHA256 and AES-256-GCM. Identity and key verification still rely on Ed25519. File contents and control messages use classic encryption. For prebuilt direct-message envelopes submitted over RPC, Corsa checks the contact's protection requirement and uses the encryption supplied by the caller. [Layered encryption](https://github.com/piratecash/corsa/blob/v2.8.74/docs/protocol/layered-encryption.md)

- **Waiting for a key.** If the key is required or the contact's capabilities are unknown, Corsa stores the message encrypted on disk and shows **Awaiting key**. The queue sends messages to each contact in order and preserves the time you pressed Send.
- **Older versions.** Under the default policy, Corsa uses classic encryption when the contact's own node confirms it has no post-quantum key and the contact has no requirement for one. A v2.6.72 relay can forward layered messages and their receipts between upgraded nodes. A v2.6.72 recipient reads only the classic format. The intermediate build `9c5fe0d` can read layered messages, but its receipts lack the signature bound to the exact envelope that v2.8.74 requires. The sender may see **Sent** for the duration of retries. Classic messages use their existing receipt rules.
- **If a contact rolls back.** After confirming the rollback, Corsa stops retrying unconfirmed layered messages to that contact and holds new messages. The message menu shows which encryption was used, why delivery failed and, where available, lets you send or resend without PQ. A queued message that requires PQ blocks that option for itself and later messages until it leaves the queue. You can review and remove a contact's PQ requirement from the contact menu.

### Unread count on the app icon

Corsa shows the total unread message count on the macOS Dock icon, the Windows taskbar icon and compatible Linux launchers. Android publishes the count through a notification when permitted. Its launcher determines how the badge appears.

### DHT preparation and opt-in peer lookup

The headless full node supports an opt-in lookup by identity over authenticated protocol 31 sessions. Set `CORSA_D1_ROLE` and restart `corsa-node`.

- **`off` (default)** disables overlay lookup. Ordinary messaging uses the mesh in all three modes.
- **`responder` (D1)** answers `FIND_NODE` for the node's own identity or relays a request to a directly connected target. The target signs a fresh challenge and the initiator verifies it against the requested identity. The node caps requests per session and across the node. It rejects requests targeting the requester's own identity even when that peer has a second connection.
- **`xor` (D2)** also selects a next hop by XOR distance among existing authenticated sessions. Call the authenticated loopback RPC `findNode` with `target` set to the other node's 40-character lowercase hexadecimal identity. The call returns the original request and the verified signed reply. In **Peers**, the `dht` badge identifies a connected peer advertising XOR relay support.

Both active roles require durable identity pins. Once all 16,000 ordinary slots are occupied, the node refuses new unapproved identities without a reservation. XOR lookups have two limits per node, three starts in a rolling 30-second window and three requests in flight. Forwarded requests can use two places in each, leaving room for a local lookup.

The lookup was tested locally across two relays. Discovery and replacement of XOR neighbors were exercised on the test stand. Relays can see the target identity, and a single operator can hold several identities. Response time depends on available sessions and request limits.

Initial mesh synchronization now sends the route table while the outbound session drains its queue, so large tables can make progress as space becomes available. Builds use Go 1.27.5.

### SDK and RPC

Check `sendDm.protection` or the SDK result's `DirectMessage.Protection` for `queued` or `awaiting_key`. Start the runtime to drain the queue. Resolving new keys requires datagrams, enabled by default in Desktop and the daemon. Enable them explicitly in the SDK. With an embedded Desktop client, wait for `DesktopClient.Close(timeout)` to return true before closing the state database. [SDK](https://github.com/piratecash/corsa/blob/v2.8.74/docs/sdk.md) · [Message RPC](https://github.com/piratecash/corsa/blob/v2.8.74/docs/rpc/message.md)

### Before upgrading from v2.6.72

**Stop Corsa and back up the entire data directory before the first launch.** Migration `0010` adds delivery states and per-contact protection settings to the state database. Older builds refuse to open it (`ErrSchemaTooNew`). To roll back, restore the pre-upgrade backup. This discards messages and other changes made since the backup. An identity-only backup omits per-contact protection settings.

### Secure sessions and Docker

Keep the identity, its pin-store marker and its matching secure-session store together. On a port or path change, move all three and configure the new paths. Unsafe ownership, write permissions or links cause startup to fail before the node listens. In Docker, mount a private directory owned by the daemon user (UID/GID `10001:10001` in the standard image), with mode `0700` for the directory and `0600` for the store and marker.

Protocol 31 initiates TLS even with the legacy probe-first switch configured. Identity proofs are bound to their authenticated session. For rollback, use a build that supports secure sessions and the backup made before migration `0010`.

## Русский

### Постквантовое шифрование личных сообщений

В Corsa 2.8.74 появилось постквантовое шифрование личных сообщений в приложении и SDK. Когда у контакта есть совместимый ключ в проверенной записи, Corsa добавляет второй слой шифрования. Он рассчитан на то, чтобы перехваченные сегодня сообщения оставались закрытыми, даже если в будущем квантовые компьютеры смогут взломать X25519.

Внешний слой использует HPKE с ML-KEM-768, HKDF-SHA256 и AES-256-GCM. Подлинность идентичностей и ключей по-прежнему проверяется с помощью Ed25519. Содержимое файлов и служебные сообщения используют классическое шифрование. Для готового конверта личного сообщения, переданного по RPC, Corsa проверяет требование контакта и использует шифрование, выбранное вызывающей стороной. [Многослойное шифрование](https://github.com/piratecash/corsa/blob/v2.8.74/docs/protocol/layered-encryption.md#русский)

- **Ожидание ключа.** Если ключ обязателен или возможности контакта пока неизвестны, Corsa сохраняет сообщение на диске в зашифрованном виде и показывает статус «ожидает ключ». Очередь сохраняет порядок отправки каждому контакту и время нажатия кнопки отправки.
- **Совместимость со старыми версиями.** По умолчанию Corsa отправляет сообщение с классическим шифрованием, если узел контакта сам подтвердил отсутствие постквантового ключа и для контакта этот ключ не обязателен. Посредник v2.6.72 может передавать многослойные сообщения и их квитанции между обновлёнными узлами. Получатель на v2.6.72 читает только классический формат. Промежуточная сборка `9c5fe0d` читает многослойные сообщения, но в её квитанциях нет подписи, привязанной к конкретному конверту, которую требует v2.8.74. У отправителя статус «Отправлено» может сохраняться до конца повторных попыток. Для классических сообщений действуют прежние правила подтверждения.
- **Если контакт откатил версию.** После подтверждения отката Corsa прекращает повторную отправку неподтверждённых многослойных сообщений этому контакту и ставит новые в очередь. В меню сообщения видны способ защиты и причина сбоя доставки. Там же можно отправить или повторно отправить сообщение без PQ, если это разрешено. Пока в очереди находится сообщение с обязательной PQ-защитой, этот вариант недоступен для него и сообщений за ним. В меню контакта можно проверить и снять требование постквантовой защиты.

### Счётчик непрочитанных на значке приложения

Corsa показывает общее число непрочитанных сообщений на значке в Dock macOS, на панели задач Windows и в совместимых лаунчерах Linux. На Android счётчик передаётся через уведомление при наличии разрешения, а вид значка зависит от лаунчера.

### Подготовка к DHT и поиск узлов

На полном консольном узле можно включить поиск по идентичности через аутентифицированные сессии протокола 31. Задайте `CORSA_D1_ROLE` и перезапустите `corsa-node`.

- **`off` (по умолчанию)** отключает поиск через оверлей. Обычная доставка сообщений во всех трёх режимах идёт через mesh-сеть.
- **`responder` (D1)** отвечает на `FIND_NODE` для своей идентичности или передаёт запрос напрямую подключённой цели. Цель подписывает одноразовый запрос, а инициатор проверяет подпись по искомой идентичности. Узел ограничивает запросы на сессию и на весь узел. Запрос к собственной идентичности пира отклоняется, даже если у пира есть второе соединение.
- **`xor` (D2)** также выбирает следующий узел по XOR-расстоянию среди уже установленных аутентифицированных сессий. Локальный RPC `findNode` с аутентификацией принимает в `target` идентификатор другого узла из 40 шестнадцатеричных символов в нижнем регистре. В ответе приходят исходный запрос и проверенный подписанный ответ цели. Во вкладке «Пиры» метка `dht` обозначает подключённого пира, объявившего поддержку пересылки по XOR.

Для обеих активных ролей нужно сохранять привязки идентичностей на диске. Когда заняты все 16 000 обычных мест, узел отклоняет новые неодобренные идентичности без резерва. Для XOR-поиска действуют два лимита на узел — три запуска за любые 30 секунд и три одновременных запроса. Пересылка может занять два места в каждом лимите, оставляя место для локального поиска.

Поиск через двух посредников проверен локально. Обнаружение и замену XOR-соседей проверили на стенде. Посредники видят идентификатор цели, а один оператор может владеть несколькими идентичностями. Время ответа зависит от доступных сессий и лимитов запросов.

При начальной синхронизации mesh узел отправляет таблицу маршрутов параллельно с обработкой исходящей очереди. Большие таблицы передаются по мере освобождения места. Сборки используют Go 1.27.5.

### SDK и RPC

Поле `protection` в ответе `sendDm` и поле `DirectMessage.Protection` в SDK различают `queued` и `awaiting_key`. Для обработки очереди запустите runtime. Поиск новых ключей требует датаграмм. В Desktop и консольном узле они включены по умолчанию, в SDK их нужно включить явно. При встраивании Desktop закрывайте базу состояния после того, как `DesktopClient.Close(timeout)` вернёт `true`. [SDK](https://github.com/piratecash/corsa/blob/v2.8.74/docs/sdk.md) · [RPC сообщений](https://github.com/piratecash/corsa/blob/v2.8.74/docs/rpc/message.md)

### Перед обновлением с v2.6.72

**Остановите Corsa и сделайте резервную копию всего каталога данных до первого запуска.** Миграция `0010` добавляет в базу состояния статусы доставки и настройки защиты контактов. Старые сборки откажутся открывать базу с ошибкой `ErrSchemaTooNew`. Для отката восстановите копию до обновления. При этом пропадут сообщения и другие изменения, сделанные после создания копии. Копия одной идентичности не содержит настроек защиты контактов.

### Защищённые сессии и Docker

Файл идентичности, его маркер и соответствующее хранилище закреплённых идентификаторов пиров (pin store) переносятся вместе. При смене порта или каталога перенесите все три файла и укажите новые пути. Небезопасный владелец, права на запись или ссылки приводят к отказу запуска до открытия сетевого порта. В Docker подключите отдельный каталог, принадлежащий пользователю демона (UID/GID `10001:10001` в стандартном образе). Для каталога задайте права `0700`, для хранилища и маркера — `0600`.

В протоколе 31 узел начинает соединение с TLS даже при включённой старой настройке предварительного опроса. Доказательство идентичности привязано к конкретной аутентифицированной сессии. Для отката используйте сборку с поддержкой защищённых сессий и резервную копию до миграции `0010`.
