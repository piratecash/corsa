# Corsa v2.7.73

## English

### Looking up a peer by identity

A headless full node can answer `FIND_NODE` for its own identity or relay a request to a directly connected target. The target signs the initiator's fresh challenge. The initiator checks that signature against the requested identity. The relay sees the target identity. Timing depends on available sessions and request limits. D1 offers no six-second response guarantee.

The responder enforces both per-session and node-wide request limits. A peer cannot ask the relay to return the request to its own identity through a second connection.

The default for `CORSA_D1_ROLE` is `off`. To participate as a D1 responder, set `CORSA_D1_ROLE=responder` and restart `corsa-node`. To disable it, set `off` and restart. Peers negotiate `overlay_find_node_v1` and `overlay_responder_v1` on authenticated sessions. The minimum peer protocol is 31. Ordinary messaging and delivery continue to use the existing mesh.

### D2 XOR lookup on the headless node

Set `CORSA_D1_ROLE=xor` and restart `corsa-node` to select the next hop by XOR distance among already connected peers. Nodes negotiate `overlay_xor_relay_v1` on their sessions. On the initiating node, call the loopback RPC `findNode` with `target` set to the other node's 40-character lowercase hexadecimal identity. A successful call returns the challenge and the target's signed answer after verification. The local four-process scenario follows A → R1 → R2 → T. Network checks and resource measurements are scheduled after nodes upgrade.

### Initial route synchronization

The node now starts sending its initial route table while the outbound session is already draining its queue. Large tables can make progress as space becomes available.

### Privacy scope

The overlay design guarantee applies to one verified identity. One operator can hold several identities. Separating Q roles provides no Sybil resistance. D1 provides no anonymous-routing guarantee.

### Upgrades and rollback

Back up the complete data directory consistently before upgrading. Keep the identity, its pin-store marker and its matching secure-session store together. On a port or path change, move all three and configure the new paths. Unsafe ownership, write permissions or links cause startup to fail before the node listens. In Docker, mount a private directory owned by the daemon user (UID/GID `10001:10001` in the standard image), with mode `0700` for the directory and `0600` for the store and marker.

Protocol 31 initiates TLS even with the legacy probe-first switch configured. Rollback requires a secure-session build that reads the current pin store and database schema. Restore the corresponding pre-upgrade database backup if rolling back across an incompatible schema. [Secure-session migration guide](https://github.com/piratecash/corsa/blob/v2.6.72/docs/protocol/session_v2.md#downgrade-protection)

## Русский

### Поиск узла по идентичности

Консольный полный узел может отвечать на `FIND_NODE` для своей идентичности или передавать запрос непосредственно подключённой цели. Цель подписывает свежий случайный вызов инициатора. Инициатор проверяет подпись по запрошенной идентичности. Посредник видит идентичность цели. Время ответа зависит от доступных сессий и лимитов запросов. D1 не гарантирует ответ за шесть секунд.

Узел ограничивает частоту запросов и для отдельной сессии, и суммарно по всем сессиям. Через вторую сессию пир также не может попросить посредника переслать запрос обратно на собственный идентификатор.

По умолчанию `CORSA_D1_ROLE` имеет значение `off`. Чтобы узел отвечал на запросы D1, задайте `CORSA_D1_ROLE=responder` и перезапустите `corsa-node`. Чтобы отключить роль, задайте `off` и перезапустите узел. Пиры согласуют возможности `overlay_find_node_v1` и `overlay_responder_v1` при установлении аутентифицированной сессии. Минимальная версия протокола — 31. Сообщения и их доставка продолжают использовать действующую mesh-сеть.

### Поиск D2 по XOR на консольном узле

Чтобы узел выбирал следующий переход по XOR-расстоянию до цели среди уже подключённых пиров, задайте `CORSA_D1_ROLE=xor` и перезапустите `corsa-node`. Узлы согласуют `overlay_xor_relay_v1` при установлении сессии. На узле-инициаторе вызовите локальный RPC `findNode` и передайте в `target` идентификатор другого узла из 40 шестнадцатеричных символов в нижнем регистре. При успехе вызов возвращает исходный запрос и подписанный ответ цели после проверки подписи. Локальный сценарий на четырёх процессах проходит по пути A → R1 → R2 → T. Сетевые проверки и замеры ресурсов запланированы после обновления узлов.

### Начальная синхронизация маршрутов

Узел начинает отправлять таблицу маршрутов, когда исходящая сессия уже обрабатывает свою очередь. Большая таблица передаётся по мере освобождения места в очереди.

### Границы приватности

Гарантия дизайна оверлея относится к одной проверенной идентичности. Один оператор может владеть несколькими идентичностями. Разделение ролей Q не обеспечивает устойчивости к атаке Сивиллы. D1 не гарантирует анонимность маршрута.

### Обновление и откат

Перед обновлением сделайте согласованную резервную копию всего каталога данных. Файл идентичности, его маркер и соответствующее хранилище закреплённых идентификаторов пиров (pin store) переносятся вместе. При смене порта или каталога перенесите все три файла и укажите новые пути. Небезопасный владелец, права на запись или ссылки приводят к отказу запуска до открытия сетевого порта. В Docker подключите отдельный каталог, принадлежащий пользователю демона (UID/GID `10001:10001` в стандартном образе). Для каталога задайте права `0700`, для хранилища и маркера — `0600`.

В протоколе 31 узел начинает соединение с TLS даже при включённой старой настройке предварительного опроса. Для отката нужна версия с поддержкой защищённых сессий, способная прочитать текущее хранилище и схему базы данных. При откате на несовместимую схему восстановите соответствующую копию базы, сделанную до обновления. [Руководство по переносу защищённых сессий](https://github.com/piratecash/corsa/blob/v2.6.72/docs/protocol/session_v2.md#downgrade-protection)
