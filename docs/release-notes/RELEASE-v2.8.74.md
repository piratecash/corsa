# Corsa v2.8.74

## English

### Before upgrading from v2.6.72

**Stop Corsa and back up the entire data directory before the first launch.** Migration `0010` updates the state database. Older builds refuse to open it (`ErrSchemaTooNew`). Rolling back requires restoring the pre-upgrade backup. Messages and other changes made since the backup will be lost on restore.

### Direct messages

- When a contact's verified identity record advertises a post-quantum key, Corsa adds an outer HPKE layer (ML-KEM-768, HKDF-SHA256, AES-256-GCM) to the existing encrypted message. Open the message menu to see the protection used and the reason for a delivery failure. File contents, control messages and prebuilt envelopes submitted over RPC keep their existing encryption.
- If the key is required or the contact's capabilities are unknown, Corsa saves the message encrypted on disk and shows **Awaiting key**. Messages to that contact leave the queue in order. The timestamp reflects when you pressed Send, even if a key lookup took time.
- A v2.6.72 relay can forward a layered message. A recipient on v2.6.72 can read only the classic format. For a new contact whose own node confirms it has no layer key, Corsa sends in the classic format. A layered message requires a receipt signed for that envelope. Neither v2.6.72 nor the intermediate build `9c5fe0d` can confirm a layered message. The latter can read it, but the sender may still see **Sent** throughout retries. Classic receipts are unchanged.
- If a contact rolls back after advertising a key, Corsa stops retrying outstanding layered messages once it confirms the downgrade. New messages wait. You can explicitly send or resend eligible messages without PQ from the message menu. If a queued retry requires PQ, the option to send without PQ is unavailable for that retry and later messages in the same queue until the retry leaves the queue. The contact menu lets you review and remove a protection requirement. Restoring an identity alone does not restore per-contact protection settings.
- Desktop shows the unread count on supported app icons. In **Peers**, a `dht` badge beside the version identifies a connected peer advertising `overlay_xor_relay_v1`.

### SDK and RPC

Check `sendDm.protection` or the SDK result's `DirectMessage.Protection` for `queued` or `awaiting_key`. Start the runtime to drain the queue. Resolving new keys requires datagrams, enabled by default in Desktop and the daemon and disabled by default in the SDK. With an embedded Desktop client, wait for `DesktopClient.Close(timeout)` to return true before closing the state database. [SDK](https://github.com/piratecash/corsa/blob/v2.8.74/docs/sdk.md) · [Message RPC](https://github.com/piratecash/corsa/blob/v2.8.74/docs/rpc/message.md)

### Looking up a peer by identity

A headless full node can answer `FIND_NODE` for its own identity or relay a request to a directly connected target. The target signs the initiator's fresh challenge. The initiator checks that signature against the requested identity. The relay sees the target identity. Timing depends on available sessions and request limits. D1 offers no six-second response guarantee.

The responder enforces both per-session and node-wide request limits. A peer cannot ask the relay to return the request to its own identity through a second connection.

The default for `CORSA_D1_ROLE` is `off`. To participate as a D1 responder, set `CORSA_D1_ROLE=responder` and restart `corsa-node`. To disable it, set `off` and restart. Peers negotiate `overlay_find_node_v1` and `overlay_responder_v1` on authenticated sessions. The minimum peer protocol is 31. Ordinary messaging and delivery continue to use the existing mesh.

### D2 XOR lookup on the headless node

Set `CORSA_D1_ROLE=xor` and restart `corsa-node` to select the next hop by XOR distance among already connected peers. Nodes negotiate `overlay_xor_relay_v1` on their sessions. On the initiating node, call the loopback RPC `findNode` with `target` set to the other node's 40-character lowercase hexadecimal identity. A successful call returns the challenge and the target's signed answer after verification. The local four-process scenario follows A → R1 → R2 → T. Network checks and resource measurements are scheduled after nodes upgrade.

In `xor` mode, the node starts at most three lookups per rolling 30 seconds and runs at most three concurrently. Forwarded lookups may use at most two of each, leaving room for a local lookup. A single neighbor can use both forwarding slots. Completion frees a concurrent slot only.

Both `responder` and `xor` require durable identity pins. At 16,000 occupied ordinary slots, new unapproved identities without a reservation are refused. Existing pins remain valid. A full store can limit connectivity.

### Initial route synchronization

The node now starts sending its initial route table while the outbound session is already draining its queue. Large tables can make progress as space becomes available.

### Privacy scope

The overlay design guarantee applies to one verified identity. One operator can hold several identities. Separating Q roles provides no Sybil resistance. D1 provides no anonymous-routing guarantee.

### Secure sessions and Docker

Keep the identity, its pin-store marker and its matching secure-session store together. On a port or path change, move all three and configure the new paths. Unsafe ownership, write permissions or links cause startup to fail before the node listens. In Docker, mount a private directory owned by the daemon user (UID/GID `10001:10001` in the standard image), with mode `0700` for the directory and `0600` for the store and marker.

Protocol 31 initiates TLS even with the legacy probe-first switch configured. Identity proof protects the authenticated session. It does not establish protection against relayed proofs across the entire network. Roll back only to a build that supports secure sessions, using the backup made before migration 0010.

## Русский

### Перед обновлением с v2.6.72

**Остановите Corsa и сделайте резервную копию всего каталога данных до первого запуска.** Миграция `0010` обновит базу состояния. Старая версия откажется открывать её с ошибкой `ErrSchemaTooNew`. Для отката понадобится копия до обновления. При восстановлении пропадут сообщения и другие изменения, сделанные после создания копии.

### Личные сообщения

- Если в проверенной записи контакта есть постквантовый ключ, Corsa добавляет к зашифрованному сообщению внешний слой HPKE (ML-KEM-768, HKDF-SHA256, AES-256-GCM). В меню сообщения видны способ защиты и причина ошибки доставки. Для содержимого файлов, служебных сообщений и готовых конвертов, переданных по RPC, сохраняется прежнее шифрование.
- Если ключ обязателен или возможности контакта пока неизвестны, Corsa сохраняет сообщение на диске в зашифрованном виде и показывает ожидание ключа. Сообщения одному получателю уходят в порядке отправки. Время сообщения соответствует моменту нажатия кнопки отправки, даже если поиск ключа занял время.
- Посредник v2.6.72 может передать сообщение с двумя слоями защиты. Получатель на v2.6.72 читает только классический формат. Если узел нового контакта сам подтвердил отсутствие ключа, Corsa использует классический формат. Для многослойного сообщения нужна квитанция с подписью, привязанной к конверту. Ни v2.6.72, ни промежуточная сборка `9c5fe0d` не могут подтвердить доставку такого сообщения. Сборка `9c5fe0d` может его прочитать, но у отправителя статус «Отправлено» может сохраняться до конца повторных попыток. Для классических сообщений правила прежние.
- Если контакт опубликовал ключ, а затем вернулся на старую версию, после подтверждения отката Corsa прекращает повторную доставку сообщений с постквантовым слоем. Новые сообщения ждут ключа. В меню сообщения можно подтвердить отправку или повторную отправку без PQ, когда это доступно. Если для повтора в очереди обязателен слой PQ, отправка без PQ недоступна для него и следующих сообщений этому контакту, пока повтор не покинет очередь. В меню контакта можно проверить и снять требование защиты. Копия одной только идентичности не содержит настроек защиты контактов.
- На поддерживаемых платформах значок приложения показывает число непрочитанных сообщений. Во вкладке «Пиры» метка `dht` рядом с версией означает, что подключённый пир объявил `overlay_xor_relay_v1`.

### SDK и RPC

Поле `protection` в ответе `sendDm` и поле `DirectMessage.Protection` в SDK различают `queued` и `awaiting_key`. Для обработки очереди запустите runtime. Поиск новых ключей требует датаграмм. В Desktop и консольном узле они включены по умолчанию, в SDK их нужно включить явно. При встраивании Desktop закрывайте базу состояния после того, как `DesktopClient.Close(timeout)` вернёт `true`. [SDK](https://github.com/piratecash/corsa/blob/v2.8.74/docs/sdk.md) · [RPC сообщений](https://github.com/piratecash/corsa/blob/v2.8.74/docs/rpc/message.md)

### Поиск узла по идентичности

Консольный полный узел может отвечать на `FIND_NODE` для своей идентичности или передавать запрос непосредственно подключённой цели. Цель подписывает свежий случайный вызов инициатора. Инициатор проверяет подпись по запрошенной идентичности. Посредник видит идентичность цели. Время ответа зависит от доступных сессий и лимитов запросов. D1 не гарантирует ответ за шесть секунд.

Узел ограничивает частоту запросов и для отдельной сессии, и суммарно по всем сессиям. Через вторую сессию пир также не может попросить посредника переслать запрос обратно на собственный идентификатор.

По умолчанию `CORSA_D1_ROLE` имеет значение `off`. Чтобы узел отвечал на запросы D1, задайте `CORSA_D1_ROLE=responder` и перезапустите `corsa-node`. Чтобы отключить роль, задайте `off` и перезапустите узел. Пиры согласуют возможности `overlay_find_node_v1` и `overlay_responder_v1` при установлении аутентифицированной сессии. Минимальная версия протокола — 31. Сообщения и их доставка продолжают использовать действующую mesh-сеть.

### Поиск D2 по XOR на консольном узле

Чтобы узел выбирал следующий переход по XOR-расстоянию до цели среди уже подключённых пиров, задайте `CORSA_D1_ROLE=xor` и перезапустите `corsa-node`. Узлы согласуют `overlay_xor_relay_v1` при установлении сессии. На узле-инициаторе вызовите локальный RPC `findNode` и передайте в `target` идентификатор другого узла из 40 шестнадцатеричных символов в нижнем регистре. При успехе вызов возвращает исходный запрос и подписанный ответ цели после проверки подписи. Локальный сценарий на четырёх процессах проходит по пути A → R1 → R2 → T. Сетевые проверки и замеры ресурсов запланированы после обновления узлов.

В режиме `xor` узел начинает не более трёх поисков за любые 30 секунд и ведёт не более трёх одновременно. Пересылка занимает максимум два места в каждом лимите. Один сосед может занять оба места пересылки. Одно место остаётся для своего поиска. Завершение освобождает только место среди одновременных запросов.

Для `responder` и `xor` обязательна долговечная привязка идентичности. При заполнении 16 000 обычных мест узел отклоняет новые идентичности без одобрения или резерва. Прежние привязки сохраняются. Заполнение хранилища может ограничить подключение новых соседей.

### Начальная синхронизация маршрутов

Узел начинает отправлять таблицу маршрутов, когда исходящая сессия уже обрабатывает свою очередь. Большая таблица передаётся по мере освобождения места в очереди.

### Границы приватности

Гарантия дизайна оверлея относится к одной проверенной идентичности. Один оператор может владеть несколькими идентичностями. Разделение ролей Q не обеспечивает устойчивости к атаке Сивиллы. D1 не гарантирует анонимность маршрута.

### Защищённые сессии и Docker

Файл идентичности, его маркер и соответствующее хранилище закреплённых идентификаторов пиров (pin store) переносятся вместе. При смене порта или каталога перенесите все три файла и укажите новые пути. Небезопасный владелец, права на запись или ссылки приводят к отказу запуска до открытия сетевого порта. В Docker подключите отдельный каталог, принадлежащий пользователю демона (UID/GID `10001:10001` в стандартном образе). Для каталога задайте права `0700`, для хранилища и маркера — `0600`.

В протоколе 31 узел начинает соединение с TLS даже при включённой старой настройке предварительного опроса. Подтверждение идентичности защищает конкретную сессию. Оно не гарантирует защиту всей сети от ретрансляции доказательств. Для отката используйте только сборку с поддержкой защищённых сессий и резервную копию, сделанную до миграции 0010.
