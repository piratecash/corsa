# Corsa v2.9.75

## English

### Direct messages over DHT when mesh is unavailable

With DHT enabled, you can send a first message from Corsa Desktop using just the recipient’s ID. If mesh datagrams cannot retrieve the contact’s keys, Desktop requests the signed identity record and the public ML-KEM-768 key over an encrypted DHT session. It verifies both against the contact’s ID and any existing key pin. A failed lookup never relaxes the contact’s encryption requirements.

When mesh has no usable route, the sender can deliver a queued message through compatible DHT relays. The endpoints open a fresh authenticated session for the message and return a signed delivery receipt over the same path. If the recipient’s message store cannot save the message, the sender keeps retrying. Messages too large for the 128 KiB session frame wait for mesh. Files and control messages keep their existing delivery paths.

### Enabling DHT and checking peer support

- **Network name.** **Console → Info** shows `corsa-mainnet`. The network identifier used in signatures and contact links stays the same. Existing contacts and links need no changes.
- **DHT is off by default.** To use DHT delivery, set `CORSA_D1_ROLE=xor` on both full nodes and restart Desktop or `corsa-node`. Desktop accepts messages by default. A receiving headless node also needs `CORSA_ACCEPT_DM=1`. To disable DHT, set `CORSA_D1_ROLE=off` and restart. Android remains a light client.
- **All roles use protocol 31.** In **Console → Peers**, the `dht` badge means the connected peer advertises XOR lookup relay support (`overlay_xor_relay_v1`). Older XOR peers can forward lookups. Message delivery also requires `overlay_dm_v1` at both endpoints and every relay.
- **Privacy and limits.** Relays can see the target ID, repeated searches, traffic sizes and timing. Key retrieval and delivery use separate lookups. When both go through one relay, they use its full forwarding allowance for that incoming neighbor for one minute. Limits apply per peer identity, so multiple identities can still delay delivery.

### Automatic relay discovery

Full XOR nodes can discover relays at startup, replace lost connections and refresh one XOR range every two minutes while idle. Public contact exchange requires a public or wildcard listener, private peers disabled and no proxy. Existing connection limits and `CORSA_CONNECT_ONLY` still apply.

The peer answering a request sees the requested range and can share up to two eligible relays’ public addresses and signed identity records. The signature covers the identity and keys. Corsa authenticates the peer at the suggested address before using it for lookup. [DHT protocol and limits](https://github.com/piratecash/corsa/blob/v2.9.75/docs/protocol/overlay_find_node.md)

### Android background connection

During an active session, Corsa now runs a foreground service to keep the mesh connection available when you switch apps. **Console → Settings → Background connection** is on by default for new and existing profiles. The service uses a quiet notification separate from the unread count. Removing Corsa from recent apps stops the service. Android power management can still interrupt network access.

### Dependencies

Updated Go libraries include Fiber, Shiny, `golang.org/x/crypto` and both SQLite drivers.

## Русский

### Личные сообщения через DHT при недоступности mesh

При включённой DHT для первого сообщения из Corsa Desktop достаточно знать ID получателя. Если через датаграммы mesh получить ключи не удалось, Desktop запрашивает подписанную запись контакта и открытый ключ ML-KEM-768 через защищённую сессию DHT. Клиент проверяет их по ID контакта и учитывает сохранённую привязку ключа. При сбое поиска требования к шифрованию сохраняются.

Если в mesh нет доступного маршрута, отправитель может передать сообщение из очереди через совместимых посредников DHT. Узлы открывают для сообщения отдельную защищённую сессию и проверяют подлинность друг друга. Подписанная квитанция о доставке возвращается тем же путём. Если хранилище получателя не смогло записать сообщение, отправитель продолжает попытки. Сообщения, которые не помещаются в кадр размером 128 КиБ, ждут маршрута mesh. Файлы и служебные сообщения передаются прежними способами.

### Как включить DHT и проверить поддержку у пира

- **Название сети.** В разделе **Консоль → Инфо** основная сеть отображается как `corsa-mainnet`. Идентификатор сети в подписях и ссылках остался прежним. Обновлять контакты и ссылки не нужно.
- **По умолчанию DHT выключена.** Для доставки через DHT задайте `CORSA_D1_ROLE=xor` на обоих полных узлах и перезапустите Desktop или `corsa-node`. Desktop принимает сообщения по умолчанию. На принимающем консольном узле дополнительно требуется `CORSA_ACCEPT_DM=1`. Чтобы отключить DHT, задайте `CORSA_D1_ROLE=off` и перезапустите узел. Android остаётся лёгким клиентом.
- **Все роли используют протокол 31.** В разделе **Консоль → Пиры** метка `dht` означает, что подключённый пир объявил поддержку пересылки поисковых запросов по XOR (`overlay_xor_relay_v1`). Это умеют и более ранние XOR-узлы. Для доставки сообщений отправитель, получатель и каждый посредник должны также поддерживать `overlay_dm_v1`.
- **Приватность и лимиты.** Посредникам видны ID цели, повторные поиски, размеры и время передачи данных. Для получения ключей и доставки нужны два отдельных поиска. Если оба проходят через одного посредника, они расходуют всю его минутную квоту пересылки для этого входящего соседа. Квоты действуют по ID пира, поэтому несколько идентичностей всё ещё могут задержать доставку.

### Автоматический подбор посредников

Полные XOR-узлы ищут посредников при запуске, подбирают замену после разрыва связи и при свободной очереди обновляют один XOR-диапазон каждые две минуты. Для обмена публичными адресами узел должен принимать подключения на публичном адресе или на всех интерфейсах, работать без прокси и не разрешать частные адреса. Лимиты соединений и настройка `CORSA_CONNECT_ONLY` сохраняются.

Отвечающий сосед видит номер запрошенного диапазона и может передать публичные адреса и подписанные записи максимум двух подходящих посредников. Подпись подтверждает идентичность и ключи. Прежде чем использовать подключение для поиска, Corsa проверяет личность пира по предложенному адресу. [Протокол DHT и лимиты](https://github.com/piratecash/corsa/blob/v2.9.75/docs/protocol/overlay_find_node.md)

### Фоновое подключение на Android

Во время активного сеанса Corsa запускает службу, которая помогает сохранять соединение с mesh при переключении приложений. Настройка **Консоль → Настройки → Фоновое подключение** включена по умолчанию для новых и существующих профилей. У службы отдельное тихое уведомление без счётчика непрочитанных сообщений. Если убрать Corsa из списка недавних приложений, служба остановится. Режим энергосбережения Android по-прежнему может прерывать доступ к сети.

### Зависимости

Обновлены библиотеки Go, включая Fiber, Shiny, `golang.org/x/crypto` и оба драйвера SQLite.
