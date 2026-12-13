# DRAFT — post-quantum direct messages, version TBD

**Not approved for publication.** Final commit, version, artifact SHA-256s and
final-candidate evidence are pending. This draft covers the post-quantum
protection of direct messages on `dev` after v2.6.72; it does not describe an
already tagged clean commit and does not replace the notes of the release that
will carry it.

## English

### What changes

- **Direct messages under two layers.** A direct message is sealed as before
  (`dm-v1`: X25519, AES-256-GCM, Ed25519) and, for a contact whose verified
  identity record lists a post-quantum layer key, sealed again under an outer
  layer: HPKE with ML-KEM-768, HKDF-SHA256 and AES-256-GCM, written with the
  `lp1.` prefix. Someone who records the traffic now needs to break both
  layers to read it. The format is fixed in
  [layered-encryption.md](../protocol/layered-encryption.md).
- **Every node publishes its layer key.** A node that accepts direct messages
  announces its key of generation 1 in the `layer_keys` field of its identity
  record and answers the `key_material` datagram with it. The key is derived
  from the identity seed; the identity file and the backup format do not
  change. Fetching a contact's key needs the datagram plane, which Desktop and
  `corsa-node` run by default (`CORSA_ENABLE_DATAGRAM_V1`) and the SDK leaves
  off by default.
- **What the window shows.** The message menu says how a message was protected
  — "Encryption: P2P, post-quantum" or "Encryption: P2P, no PQ" — with the
  algorithm lines of each layer, and why a message went without the layer.
- **"Awaiting key".** A message to a contact whose layer is required, or about
  whom nothing is known yet, is stored at once, encrypted on disk (`pd1.`), and
  sent by itself, in order, once the key is known. Messages written later to
  the same contact wait behind it.
- **"Not delivered" / "not sent".** A message that can never be delivered ends
  with a reason shown in its menu: the recipient refused it, could not read it,
  never signed for it within a day (`no_signed_receipt`), its stored copy did
  not open, the recipient no longer accepts direct messages, or its file is
  gone. Its delivery stops.
- **Explicit choices to go without the layer.** "Send without PQ" on a waiting
  message, "Without PQ: this and all earlier" deeper in the queue, and "Resend
  without PQ" on a message settled `no_signed_receipt` or
  `unreadable_by_recipient`. Each asks first. Nothing is sent classic by itself
  to a contact whose layer is required.
- **Contact mark "No PQ until keys".** For a contact that cannot be resolved,
  messages go classic while nothing is known about its layer; the mark ends by
  itself with the first verified record of the contact that lists its key.
- **Removing the requirement.** "Remove PQ requirement…" in the contact menu
  previews the contact's state and asks for confirmation; a preview that went
  stale is refused. The pinned keys stay.
- **One-time notice** after the first start that migrated an existing
  database.

### Compatibility

- **v2.6.72 and older cannot read `lp1.`.** When such a contact's own node
  answers live with a record that lists no layer key, messages to it go
  classic, marked "without the layer" (`recipient_has_no_layer`). Otherwise
  they wait for the key, and go classic only by the user's explicit choice or
  the contact mark. Messages to a contact that cannot be reached at all wait
  rather than go classic: this is a change from earlier builds, which stored
  and delivered them later.
- **v2.6.72 as a relay** carries `key_material`, `lp1.` messages and their
  signed receipts between two updated nodes unchanged, and passes records with
  `layer_keys` on byte for byte.
- **v2.6.72 may sign "delivered" for a message it cannot read.** When the
  author is its direct inbound peer, it signs `delivered` for every direct
  message it stores, readable or not. The author then sees "delivered" on a
  message the contact cannot read. The protocol does not change for it. When
  the receipt arrives unsigned instead, the limit on unsigned receipts settles
  the message `no_signed_receipt` after a day.
- **A contact that goes back to an older release** issues a new record without
  the layer key and pushes it over its own session when it connects. That
  push, a live answer of its node to a lookup, or a `decrypt_failed` its
  released application sends concludes the downgrade: the contact is shown as
  "PQ: contact downgraded", the layered messages still sent to it are settled
  `unreadable_by_recipient` and their delivery stops, and new messages wait,
  with sending without PQ offered. Messages it already confirmed keep their
  status. A record of the contact relayed by anybody else concludes nothing;
  until one of the signals above arrives, messages to it still go under both
  layers.
- **The intermediate build** that publishes `layer_keys` but sends classic was
  never tagged. Where it runs, it and this build exchange messages in both
  directions: it reads `lp1.`, and its classic messages are read here.

### Before upgrading or rolling back

- **Database migration 0010 is irreversible for an installation.** After the
  first start of this build, every binary without 0010 refuses the state
  database with `ErrSchemaTooNew`. The only way back is a SQLite-consistent
  copy of the database taken before the upgrade; everything written after the
  copy, messages included, is lost with it.
- **Publishing `layer_keys` is visible to contacts.** After a rollback the
  node's record no longer lists the key, and contacts that required the layer
  conclude a downgrade (above).
- The contacts' layer requirements are not part of the identity backup: on a
  clean install from a backup they are rebuilt from the network.

### What is not covered

- **Files** are announced inside a direct message, but their contents are
  transferred under the classic encryption only; the post-quantum layer for
  files is a later stage.
- **Control DMs** and envelopes a client hands the node ready-made over RPC
  stay classic.
- **Arabic and Chinese texts** of the new screens are drafts awaiting review by
  native speakers.
- **Windows and Tor** follow the current release policy: Windows runtime/DACL
  and real Tor checks remain DEFERRED / UNVERIFIED.
- The `require_layered` policy (never classic) exists in the decision but is
  not yet configurable in Desktop, the SDK or RPC: every client runs
  `prefer_layered`.

### For SDK and RPC operators

- **RPC.** `sendDm` answers with `protection`: `queued` (sealed and handed on)
  or `awaiting_key` (stored, sent later). New commands, all with
  authentication: `markContactClassicUntilKeys`, `clearContactClassicUntilKeys`,
  `previewContactLayerRelease`, `confirmContactLayerRelease` —
  `TransportLoopbackOnly`; `previewContactLayerReleaseUI`,
  `confirmContactLayerReleaseUI` — `TransportInProcessOnly`, for the window
  only ([rpc/message.md](../rpc/message.md)).
- **SDK.** `Runtime.MarkContactClassicUntilKeys` /
  `ClearContactClassicUntilKeys` (`sdk.ErrContactLayerRequired`,
  `sdk.ErrContactLayerMarkUnavailable`); `DirectMessage.Protection` on the
  result of `SendDirectMessage` (`sdk.SendProtectionQueued` or
  `sdk.SendProtectionAwaitingKey`; nil on received messages).
  `SendDirectMessage` no longer returns `sdk.ErrLayerKeyPending`: the message
  is held and sent by the started runtime's queue. Without the datagram plane
  (the SDK default) no contact can be resolved, so every message to a contact
  whose layer is not stored waits — mark such contacts explicitly
  ([sdk.md](../sdk.md)).
- **Embedding `service.DesktopClient`.** Call `DesktopClient.Close(timeout)`
  after every send has drained and before closing the state database: it waits
  for the contact resolutions the protection gate started, which write to the
  database. On `false` keep the database open.

## Русский

**Не одобрено к публикации.** Финальный коммит, версия, SHA-256 артефактов и
доказательства финального кандидата ещё не готовы. Черновик описывает
постквантовую защиту личных сообщений на `dev` после v2.6.72; он не описывает
уже помеченный чистый коммит и не заменяет заметки выпуска, который её понесёт.

### Что меняется

- **Личные сообщения под двумя слоями.** Личное сообщение шифруется как раньше
  (`dm-v1`: X25519, AES-256-GCM, Ed25519), а для контакта, чья проверенная
  запись идентичности называет постквантовый ключ слоя, — ещё раз под внешним
  слоем: HPKE с ML-KEM-768, HKDF-SHA256 и AES-256-GCM, с префиксом `lp1.`.
  Тому, кто записывает трафик сейчас, чтобы прочесть его, нужно вскрыть оба
  слоя. Формат зафиксирован в
  [layered-encryption.md](../protocol/layered-encryption.md).
- **Каждый узел публикует свой ключ слоя.** Узел, принимающий личные
  сообщения, объявляет свой ключ поколения 1 в поле `layer_keys` записи
  идентичности и отдаёт его в ответ на датаграмму `key_material`. Ключ
  выводится из зерна идентичности; файл идентичности и формат бэкапа не
  меняются. Чтобы получить ключ контакта, нужна плоскость датаграмм: Desktop и
  `corsa-node` включают её по умолчанию (`CORSA_ENABLE_DATAGRAM_V1`), SDK по
  умолчанию — нет.
- **Что показывает окно.** Меню сообщения говорит, как оно защищено, —
  «Шифрование: P2P, постквантовое» или «Шифрование: P2P, без PQ» — со строками
  алгоритмов каждого слоя и с причиной, если сообщение ушло без слоя.
- **«Ожидает ключ».** Сообщение контакту, к которому слой требуется или о
  котором ещё ничего не известно, сохраняется сразу, на диске зашифрованным
  (`pd1.`), и уходит само, по порядку, когда ключ известен. Сообщения, набранные
  тому же контакту позже, ждут за ним.
- **«Не доставлено» / «не отправлено».** Сообщение, которое доставить нельзя,
  завершается с причиной в его меню: получатель отказал, не смог прочесть, не
  подписал квитанцию за сутки (`no_signed_receipt`), сохранённая копия не
  открылась, получатель больше не принимает личные сообщения или пропал файл.
  Его доставка останавливается.
- **Явный выбор отправить без слоя.** «Отправить без PQ» на ожидающем
  сообщении, «Без PQ — это и все предыдущие» глубже в очереди и «Отправить
  заново без PQ» на сообщении, завершённом `no_signed_receipt` или
  `unreadable_by_recipient`. Каждое действие сначала спрашивает. Контакту, к
  которому слой требуется, ничего не уходит классикой само по себе.
- **Пометка контакта «Без PQ, пока нет ключей».** Для контакта, которого не удаётся
  разрешить, сообщения уходят классикой, пока о его слое ничего не известно;
  пометка снимается сама первой проверенной записью контакта с его ключом.
- **Снятие требования.** «Снять требование PQ…» в меню контакта показывает его
  состояние и просит подтверждения; устаревший предпросмотр отвергается.
  Закреплённые ключи остаются.
- **Однократное уведомление** после первого запуска, который мигрировал
  существующую базу.

### Совместимость

- **v2.6.72 и более ранние выпуски не читают `lp1.`.** Если узел такого контакта отвечает
  вживую записью без ключа слоя, сообщения ему уходят классикой с отметкой
  «без слоя» (`recipient_has_no_layer`). Иначе они ждут ключ и уходят
  классикой только по явному выбору пользователя или по пометке контакта.
  Сообщения контакту, который вообще недостижим, ждут, а не уходят классикой:
  это изменение по сравнению с прежними сборками, которые сохраняли их и
  доставляли позже.
- **v2.6.72 как ретранслятор** переносит `key_material`, сообщения `lp1.` и их
  подписанные квитанции между двумя обновлёнными узлами без изменений и
  передаёт записи с `layer_keys` байт в байт.
- **v2.6.72 может подписать «доставлено» для сообщения, которое не может
  прочесть.** Когда автор — его прямой входящий пир, он подписывает `delivered`
  на каждое сохранённое личное сообщение, читаемое или нет. Автор тогда видит
  «доставлено» на сообщении, которое контакт прочесть не может. Протокол ради
  этого не меняется. Если квитанция приходит неподписанной, предел
  неподписанных квитанций через сутки завершает сообщение `no_signed_receipt`.
- **Контакт, вернувшийся на старый выпуск,** выпускает новую запись без ключа
  слоя и при подключении проталкивает её по собственной сессии. Этот push,
  живой ответ его узла на поиск или `decrypt_failed`, который шлёт его
  выпущенное приложение, означает понижение версии: контакт показан как
  «PQ: адресат понизил версию», многослойные сообщения ему, ещё находящиеся в
  `sent`, завершаются `unreadable_by_recipient` и их доставка останавливается,
  а новые сообщения ждут с предложением отправить без PQ. Уже подтверждённые им
  сообщения статус сохраняют. Запись контакта, пересланная кем-то другим,
  ничего не означает; пока не пришёл один из сигналов выше, сообщения ему
  уходят под двумя слоями.
- **Промежуточная сборка**, которая публикует `layer_keys`, но отправляет
  классикой, не была помечена тегом. Там, где она работает, она и эта сборка
  обмениваются сообщениями в обе стороны: она читает `lp1.`, а её классические
  сообщения читаются здесь.

### Перед обновлением или откатом

- **Миграция базы 0010 для установки необратима.** После первого запуска этой
  сборки любой бинарь без 0010 отказывается открыть базу состояния с
  `ErrSchemaTooNew`. Вернуться можно только из SQLite-согласованной копии базы,
  снятой до обновления; всё, что записано после копии, включая сообщения,
  теряется вместе с ней.
- **Публикация `layer_keys` видна контактам.** После отката запись узла больше
  не называет ключ, и контакты, требовавшие слой, делают вывод о понижении
  версии (см. выше).
- Требования слоя к контактам не входят в бэкап идентичности: на чистой
  установке из бэкапа они восстанавливаются из сети.

### Что не покрыто

- **Файлы** объявляются внутри личного сообщения, но их содержимое передаётся
  только под классическим шифрованием; постквантовый слой для файлов — следующий
  этап.
- **Служебные сообщения (control-DM)** и конверты, которые клиент передаёт узлу
  готовыми по RPC, остаются классикой.
- **Арабские и китайские тексты** новых экранов — черновики, ждущие вычитки
  носителем языка.
- **Windows и Tor** — по текущей политике выпуска: проверки Windows
  runtime/DACL и настоящего Tor остаются DEFERRED / UNVERIFIED.
- Политика `require_layered` (никогда не классикой) есть в решении, но пока не
  настраивается ни в Desktop, ни в SDK, ни в RPC: каждый клиент работает с
  `prefer_layered`.

### Для операторов SDK и RPC

- **RPC.** `sendDm` отвечает полем `protection`: `queued` (запечатано и
  передано дальше) или `awaiting_key` (сохранено, уйдёт позже). Новые команды,
  все с аутентификацией: `markContactClassicUntilKeys`,
  `clearContactClassicUntilKeys`, `previewContactLayerRelease`,
  `confirmContactLayerRelease` — `TransportLoopbackOnly`;
  `previewContactLayerReleaseUI`, `confirmContactLayerReleaseUI` —
  `TransportInProcessOnly`, только для окна
  ([rpc/message.md](../rpc/message.md)).
- **SDK.** `Runtime.MarkContactClassicUntilKeys` /
  `ClearContactClassicUntilKeys` (`sdk.ErrContactLayerRequired`,
  `sdk.ErrContactLayerMarkUnavailable`); `DirectMessage.Protection` в
  результате `SendDirectMessage` (`sdk.SendProtectionQueued` или
  `sdk.SendProtectionAwaitingKey`; nil у полученных сообщений).
  `SendDirectMessage` больше не возвращает `sdk.ErrLayerKeyPending`: сообщение
  удерживается и уходит из очереди запущенного runtime. Без плоскости датаграмм
  (по умолчанию в SDK) ни один контакт разрешить нельзя, поэтому каждое
  сообщение контакту, чей слой не сохранён, ждёт — помечайте такие контакты
  явно ([sdk.md](../sdk.md)).
- **Встраивание `service.DesktopClient`.** Вызывайте
  `DesktopClient.Close(timeout)` после того, как все отправки завершились, и до
  закрытия базы состояния: он дожидается разрешений контактов, начатых шлюзом
  защиты, которые пишут в базу. При `false` базу держите открытой.
