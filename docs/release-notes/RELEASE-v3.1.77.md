# Corsa v3.1.77

## English

### Windows startup with DHT enabled

In v3.0.76, Desktop Full could exit before opening its window with `strict durable storage unsupported` in `corsa.log`. Full `corsa-node` installations could fail for the same reason. Corsa can now save the journal required by the `xor` and `responder` roles on local NTFS volumes with persistent access control lists (ACLs). Full nodes still use `xor` by default.

**If you disabled DHT to start v3.0.76**, remove the `CORSA_D1_ROLE=off` override and restart Corsa. If you set it only in a terminal, close that terminal and launch Corsa normally. No profile reset is needed. To verify the active role, enter `getDHTStats` in the Desktop console or run `corsa-cli getDHTStats`.

The network protocol remains at version 32, with support for peers running protocol 31.

## Русский

### Запуск на Windows с включённой DHT

В версии 3.0.76 Desktop в режиме Full мог завершаться до открытия окна с ошибкой `strict durable storage unsupported` в журнале `corsa.log`. По той же причине мог не запускаться полный узел `corsa-node`. Теперь Corsa может сохранять журнал, необходимый для ролей `xor` и `responder`, на локальных томах NTFS со списками контроля доступа (ACL). По умолчанию полные узлы используют `xor`.

**Если вы отключили DHT для запуска версии 3.0.76**, уберите настройку `CORSA_D1_ROLE=off` и перезапустите Corsa. Если вы задали её только в окне терминала, закройте это окно и запустите Corsa обычным способом. Сбрасывать профиль не нужно. Чтобы проверить активную роль, введите `getDHTStats` в консоли Desktop или выполните `corsa-cli getDHTStats`.

Версия сетевого протокола осталась прежней — 32. Поддержка узлов с протоколом 31 сохраняется.
