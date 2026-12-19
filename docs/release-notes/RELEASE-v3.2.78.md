# Corsa v3.2.78

## English

### Protocol 33 and peer compatibility

**If you connect to a node running protocol 31, upgrade that node first.** Corsa v3.2.78 uses protocol 33 and requires protocol 32 or later. Corsa v3.0.76 and v3.1.77 remain compatible.

When both peers use protocol 33, new sessions, key records and messages use `corsa-mainnet`. New contact links and QR codes also use `corsa-mainnet`. You can still import saved links. The contact card no longer offers the **For protocol 31** option.

### DHT on Android and desktop clients

Android now always uses the `light` role. Desktop Client and `corsa-node` in client mode use it by default. Light clients use existing connections to look up keys, send their own messages and transfer files. They do not relay other users’ DHT traffic. Full nodes still default to `xor`.

- In `light` and `xor` modes, Corsa can check whether contacts are online and send reactions over authenticated DHT sessions. If a compatible route is unavailable, Corsa can fall back to mesh.
- When a suitable XOR neighbor reconnects, Corsa can retry queued messages even if there is still no mesh route to the recipient.

### Log maintenance

Desktop and `corsa-node` now check `corsa.log` at startup and every 24 hours. If the file is at least 10 MiB, Corsa keeps approximately the last 200 KiB, starting at a line boundary. The file can grow beyond 10 MiB between checks. Corsa checks `stderr.log` only at startup.

## Русский

### Протокол 33 и совместимость с узлами

**Если вы подключаетесь к узлу с протоколом 31, сначала обновите узел, затем клиент.** Corsa v3.2.78 использует протокол 33 и подключается к узлам с протоколом 32 и выше. Версии Corsa v3.0.76 и v3.1.77 остаются совместимыми.

Если оба узла работают по протоколу 33, Corsa использует `corsa-mainnet` для новых сессий, записей ключей и сообщений. Этот же идентификатор сети теперь указан в новых ссылках и QR-кодах контактов. Сохранённые ссылки по-прежнему можно импортировать. Из карточки контакта убрали переключатель **Для протокола 31**.

### DHT на Android и в клиентском режиме

На Android теперь всегда действует роль `light`. В Desktop и `corsa-node` в клиентском режиме она включена по умолчанию. Лёгкие клиенты используют открытые соединения для поиска ключей, отправки своих сообщений и передачи файлов. Чужой трафик DHT они не пересылают. Полные узлы по умолчанию остаются в режиме `xor`.

- В режимах `light` и `xor` Corsa может проверять, в сети ли контакт, и передавать реакции через защищённые сессии DHT. Если подходящего маршрута нет, Corsa может перейти на mesh.
- Когда подходящий XOR-сосед снова подключается, Corsa может повторить отправку сообщений из очереди, даже если маршрута до получателя через mesh по-прежнему нет.

### Очистка журналов

Desktop и `corsa-node` теперь проверяют размер `corsa.log` при запуске и затем каждые 24 часа. Если файл занимает 10 МиБ или больше, Corsa оставляет в нём последние примерно 200 КиБ с выравниванием по границе строки. Между проверками файл может вырасти больше 10 МиБ. Размер `stderr.log` Corsa проверяет только при запуске.
