# Corsa v3.0.76

## English

### Full nodes now use DHT by default

Desktop Full and full `corsa-node` installations now start in `xor` mode, including after an upgrade. They try DHT first to fetch a contact’s keys and send encrypted direct messages. If the lookup or session setup fails, Corsa can use mesh. Once a send has started, the outbox handles retries so that Corsa does not send a second copy over mesh in parallel.

You can also start or resume an accepted file download over DHT when both peers support it and trust each other’s keys. If the DHT session drops, Corsa can use a direct connection or mesh, or wait for a route and resume from the verified partial file.

**What changes for operators**

- Full nodes can now relay encrypted traffic for other users. Relays see the target ID, timing and traffic sizes. Eligible public nodes can also share confirmed public peer addresses and signed identity records with compatible neighbors.
- Explicit `CORSA_D1_ROLE=off` and `responder` settings still take precedence. To disable DHT, set `CORSA_D1_ROLE=off` and restart. Desktop Client and Android continue to use mesh. A headless node still needs `CORSA_ACCEPT_DM=1` to receive personal messages.
- Enter `getDHTStats` in the Desktop console or run `corsa-cli getDHTStats` to see the active role, XOR neighbors, lookup results and average time, confirmed deliveries by path, mesh fallbacks, DHT traffic and mesh table size. Counters reset on restart.

### Protocol 32 and existing contacts

New peers use `corsa-mainnet` for secure sessions. Corsa still connects to protocol 31 peers and verifies signed search results on mixed routes. Existing contacts, links, messages and queued sends remain available. When sharing a QR code or link with a protocol 31 user, select **For protocol 31** on your contact card.

**Before upgrading**, back up your profile if you may need to roll back. Protocol 31 clients cannot read new `mp1.` layered messages or `pd2.` outbox entries written by this version.

### Other changes

- Clients can keep a smaller mesh table when all connected peers support route queries and DHT forwarding. Evicting a route no longer marks a reachable contact offline.
- The Docker node build now includes the packages needed for layered encryption and contact protection. The Zcash donation address has also been updated.

## Русский

### Полные узлы теперь используют DHT по умолчанию

Desktop Full и полный `corsa-node` запускаются в режиме `xor`, в том числе после обновления. Для получения ключей контакта и отправки зашифрованных личных сообщений они сначала пробуют DHT. Если найти маршрут или открыть сессию не удалось, Corsa может перейти на mesh. После начала отправки повторами управляет очередь. Параллельная копия через mesh не отправляется.

Через DHT теперь можно начать или возобновить загрузку уже принятого файла, если оба узла поддерживают эту функцию и доверяют ключам друг друга. При разрыве сессии Corsa может перейти на прямое соединение или mesh. Если пути нет, загрузка дождётся маршрута и продолжится с проверенной части файла.

**Что изменится для владельцев узлов**

- Полные узлы могут пересылать чужой зашифрованный трафик. Посредники видят ID цели, время и объём передачи. При разрешённом обмене адресами публичные узлы также могут передавать совместимым соседям подтверждённые публичные адреса пиров и их подписанные записи.
- Явно заданные роли `CORSA_D1_ROLE=off` и `responder` сохраняют приоритет. Чтобы отключить DHT, укажите `CORSA_D1_ROLE=off` и перезапустите узел. Desktop в режиме клиента и Android продолжают работать через mesh. Для приёма личных сообщений на консольном узле по-прежнему требуется `CORSA_ACCEPT_DM=1`.
- Введите `getDHTStats` в консоли Desktop или выполните `corsa-cli getDHTStats`. Команда показывает роль узла, число XOR-соседей, результаты и среднее время поиска, подтверждённые доставки по каждому пути, переходы на mesh, трафик DHT и размер таблицы mesh. Счётчики обнуляются при перезапуске.

### Протокол 32 и существующие контакты

Обновлённые узлы используют `corsa-mainnet` для защищённых сессий. Corsa по-прежнему подключается к узлам с протоколом 31 и проверяет подписанные ответы на смешанных маршрутах. Существующие контакты, ссылки, переписка и очередь отправки сохраняются. Чтобы поделиться QR-кодом или ссылкой с пользователем протокола 31, выберите **Для протокола 31** в своей карточке контакта.

**Перед обновлением** сделайте резервную копию профиля, если планируете откат. Клиенты с протоколом 31 не смогут прочитать новые многослойные сообщения `mp1.` и записи очереди `pd2.`, созданные этой версией.

### Другие изменения

- Клиенты могут хранить сокращённую таблицу mesh, если все подключённые пиры поддерживают запросы маршрутов и пересылку через DHT. При вытеснении маршрута доступный контакт больше не отображается как офлайн.
- В сборку узла для Docker добавлены пакеты многослойного шифрования и защиты контактов. Также обновлён адрес для пожертвований в Zcash.
