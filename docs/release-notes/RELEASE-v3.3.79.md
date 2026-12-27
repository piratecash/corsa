# Corsa v3.3.79

## English

### Before you upgrade

**Stop Corsa and back up the entire profile directory.** On first launch, Corsa migrates readable direct messages to encrypted local history. Older builds cannot read the upgraded database. To roll back, restore the full backup.

- Corsa stops retrying unconfirmed first-generation messages. Check their delivery status before sending them again.
- **Protocol 33 is now required.** Full nodes running v3.2.78 already support it. If your node still uses protocol 32 or earlier, upgrade it before updating the client.
- DHT is required. Desktop and `corsa-node` choose `xor` for Full nodes and `light` for clients. Remove any `off` or `responder` override from `CORSA_D1_ROLE` before starting Corsa. Android always uses `light`.

### Messages, keys and files

- When two clients connect through different Full nodes, Corsa can use an available mesh route for messages, contact keys and files if DHT lookup stalls. This shortens the wait after startup and lets queued messages resume once the recipient’s post-quantum (PQ) key arrives.
- File downloads recover sooner if the first chunk request is lost while routes are forming. Corsa also keeps a valid first chunk that arrives as the lookup times out.
- Corsa accepts datagrams for direct messages, delivery receipts, deletion requests, recovery notices and file transfers. By default, these new types are receive-only. Operators can enable sending per recipient and type with `setDatagramPeers`. Selections reset on restart.
- Corsa only stores and acknowledges incoming messages it can decrypt. A repeated request to clear a conversation now leaves newer messages intact, even after a restart.

### Chat and Android

- Incoming messages appear on the left and yours on the right. Reactions, file controls and delivery status adapt to the available space. Wide windows keep the contact list beside the chat.
- The contact list and chat header now share the same online status. The header shows the PQ key status beside the contact ID. On narrow screens, tap the shortened ID to see it in full.
- Fixed contact QR codes that phone cameras could not scan.
- On Android, the dark background extends behind both system bars. Switching between gesture and button navigation no longer takes focus away from the app.

## Русский

### Перед обновлением

**Закройте Corsa и сохраните резервную копию всей папки профиля.** При первом запуске Corsa перенесёт личные сообщения, которые удалось расшифровать, в зашифрованную локальную историю. Старые версии не смогут прочитать обновлённую базу. Для отката восстановите профиль целиком из резервной копии.

- Corsa прекратит повторную отправку неподтверждённых сообщений первого поколения. Прежде чем отправить их заново, проверьте статус доставки.
- **Теперь требуется протокол 33.** Полные узлы с версией v3.2.78 уже поддерживают его. Если ваш узел работает по протоколу 32 или ниже, обновите его раньше клиента.
- DHT теперь обязательна. Desktop и `corsa-node` автоматически выбирают роль `xor` для полных узлов и `light` для клиентов. Если в `CORSA_D1_ROLE` указано `off` или `responder`, уберите эту настройку перед запуском. Android всегда использует `light`.

### Сообщения, ключи и файлы

- Если клиенты подключены через разные полные узлы и поиск через DHT затягивается, Corsa может передать сообщения, ключи контактов и файлы по доступному маршруту mesh. Это сокращает ожидание после запуска. Когда приходит постквантовый ключ (PQ) получателя, отправка из очереди возобновляется.
- Если во время поиска маршрута потерялся запрос первой части файла, клиент быстрее повторяет его. Если первая часть пришла в момент истечения тайм-аута поиска, клиент сохраняет её и продолжает загрузку.
- Corsa принимает датаграммы с личными сообщениями, подтверждениями доставки, запросами на удаление, уведомлениями о восстановлении и командами передачи файлов. По умолчанию для этих новых типов включён только приём. Оператор может включить отправку отдельно для каждого адресата и типа командой `setDatagramPeers`. При перезапуске выбор сбрасывается.
- Corsa сохраняет и подтверждает доставку только тех входящих сообщений, которые удалось расшифровать. Повторный запрос на очистку чата больше не удаляет новые сообщения даже после перезапуска.

### Чат и Android

- Входящие сообщения теперь слева, ваши — справа. Реакции, кнопки управления файлами и статус доставки подстраиваются под ширину окна. На широком экране список контактов остаётся рядом с чатом.
- Список контактов и шапка чата показывают один и тот же статус присутствия. Рядом с ID виден статус PQ-ключа. На узком экране нажмите на сокращённый ID, чтобы увидеть его целиком.
- Исправили ошибку, из-за которой камеры телефонов не распознавали QR-коды контактов.
- На Android тёмный фон теперь продолжается под строкой состояния и панелью навигации. При переключении между жестами и кнопками приложение сохраняет фокус.
