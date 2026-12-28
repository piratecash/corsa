# Corsa v3.4.80

## English

### Protected profiles on macOS

The signed build for macOS 15 and later stores the profile in a protected App Group shared by Corsa Desktop and `corsa-node`. On first launch, either component moves the default profile into the group in one operation and leaves a link at the old location. A lock keeps Desktop and the node from opening the same identity at the same time.

**Before switching to the protected build, quit Desktop and stop all Corsa nodes, then back up the entire profile.** Keep using a standard build if your profile uses a custom data path or a link to an external volume. [Profile migration and recovery](https://github.com/piratecash/corsa/blob/v3.4.80/docs/design/macos-app-data-protection.md)

Detailed logs live inside the container. A separate log at `~/Library/Logs/Corsa/corsa.log` exposes selected events for troubleshooting from Terminal. The Apple Silicon and Intel release archives are now built and signed locally on a Mac. [macOS release process](https://github.com/piratecash/corsa/blob/v3.4.80/docs/release.md#local-macos-releases)

### Downloads, images and chats

- Interrupted downloads resume from saved progress when the partial file is intact. Cleanup of cancelled downloads can continue after a restart.
- The image viewer keeps the delete confirmation tied to the selected image and dismisses it if the image is replaced. Deleting the local copy leaves the message in the chat. The viewer also reuses decoded previews while browsing.
- If chat history fails to load when you open a conversation, the next successful load restores the conversation and its unread marker. Deleting messages also clears the corresponding cached entries.

### Delivery and shutdown

- Improved the ordering of queued network writes and the cleanup of expired or cancelled deliveries. Route refreshes now update the active routing view so a renewed route remains usable.
- Long-running sessions release old traffic counters and keep notification state for settled messages on disk, reducing the state they retain in memory.
- Desktop, the node and the SDK coordinate shutdown with background work and storage. Shutdown waits for work already in progress before releasing the resources it uses.

## Русский

### Защищённый профиль на macOS

Подписанная сборка для macOS 15 и новее хранит профиль в защищённом контейнере App Group, общем для Corsa Desktop и `corsa-node`. При первом запуске любой из компонентов переносит стандартный профиль в контейнер одной операцией и оставляет ссылку на прежнем месте. Блокировка не даёт Desktop и узлу одновременно открыть данные одной идентичности.

**Перед переходом на защищённую сборку закройте Desktop, остановите все узлы Corsa и сделайте резервную копию всего профиля.** Если профиль находится в нестандартном каталоге или за ссылкой на внешний том, продолжайте пользоваться обычной сборкой. [Перенос и восстановление профиля](https://github.com/piratecash/corsa/blob/v3.4.80/docs/design/macos-app-data-protection.md)

Подробные журналы хранятся внутри контейнера. Выбранные диагностические события можно посмотреть в Terminal в файле `~/Library/Logs/Corsa/corsa.log`. Релизные архивы для Apple Silicon и Intel теперь собираются и подписываются локально на Mac. [Порядок выпуска для macOS](https://github.com/piratecash/corsa/blob/v3.4.80/docs/release.md#локальный-выпуск-macos)

### Загрузки, изображения и чаты

- Прерванная загрузка продолжается с сохранённой позиции, если частичный файл сохранился целиком до этой позиции. Очистка после отмены загрузки может продолжиться после перезапуска.
- Подтверждение удаления привязано к выбранному изображению. Если галерея подставит на его место другое, запрос на удаление закроется. Удаление локальной копии оставляет сообщение в чате. При пролистывании просмотрщик повторно использует готовые миниатюры.
- Если историю не удалось загрузить при открытии чата, следующая успешная загрузка восстанавливает переписку и отметку о непрочитанном. При удалении сообщений соответствующие записи очищаются и из кэша.

### Доставка и завершение работы

- Исправлен порядок записи данных из сетевой очереди и очистка просроченных или отменённых отправок. При продлении срока действия маршрута узел обновляет рабочую таблицу, чтобы маршрут оставался доступным.
- При длительной работе Corsa освобождает устаревшие счётчики трафика и хранит отметки об уже показанных уведомлениях на диске. Это сокращает объём данных, которые приложение держит в памяти.
- Desktop, узел и SDK согласованно останавливают фоновые задачи и хранилище. При завершении работы они дожидаются уже начатых операций, прежде чем освободить используемые ресурсы.
