# S6 observation sources / Источники наблюдения S6

> **Archive · 2026-12-13.** The [release policy](../release.md) retires all pilots, observation windows and rollout thresholds for every release.
> **Архив.** По [решению владельца](../release.md) ни для одного выпуска не применяются пилоты, сроки наблюдения и пороги распространения.

## Current verification scope / Текущая область проверки — 2026-10-23

The [later owner decision](../operations/d1-release-decision-proposal.md#measurement-scope-2026-10-23) defers real Windows/DACL and Tor measurements while work proceeds on macOS/Linux. Earlier unconditional Windows/Tor release prerequisites below are superseded only in that scope; the historical results are retained. Windows and Tor remain UNVERIFIED/UNKNOWN, never PASS. Schema 2 retains all 17 conditions: 7 done, 2 partial, 7 not_done and 1 deferred (`tor_phase_measurement`). The unsafe-store composite remains partial; clearnet/real-old-release first-contact timing and timeout derivation remain required. Proxy/no-direct-fallback, authentication, independent crypto review, other tests, G2 and separate release decisions remain required. The gate is closed. Any Tor observation role remains deferred; macOS/Linux data establishes no Tor threshold or guarantee.

[Последнее решение владельца](../operations/d1-release-decision-proposal.md#measurement-scope-2026-10-23) переносит реальные Windows/DACL и Tor замеры; работа идёт на macOS/Linux. Прежние безусловные требования Windows/Tor ниже заменены только в этой области, исторические результаты сохранены. Фактический статус — UNVERIFIED/UNKNOWN, не PASS. Schema 2 сохраняет 17 условий: 7 done, 2 partial, 7 not_done и 1 deferred (`tor_phase_measurement`). Условие небезопасного хранилища остаётся partial; clearnet/настоящие старые выпуски, замеры первого контакта и вывод timeout остаются обязательными. Proxy/no-direct-fallback, аутентификация, независимая криптоэкспертиза, остальные проверки, G2 и отдельные решения о выпуске сохраняются. Gate закрыт. Tor-роль наблюдения отложена; данные macOS/Linux не доказывают пороги или гарантии Tor.

## Current implementation delta / Изменение реализации — 2026-11-02

The table below records the 10/23 inspection and remains historical. Its
missing-source statements for K3/K5/K9/K10/K12 are superseded by the
[current strong-A source audit](s6-strong-observation-implementation-scope.md#current-source-audit--актуальная-сверка-источников--2026-11-02)
and implementation sections 10–39; they are not instructions to rebuild those
sources. This update supplies source inspection, not new runtime evidence.

Таблица ниже сохраняет состояние сверки 10/23. Теперь реализованы восемь
неактивных typed readout: K3 registered-proven/advertised/raw-membership,
K5 handshake-node/connection-total, K9 guard duration, K10 registered terminal
и K12 pending. Их exact-prefix, source-specific UNKNOWN, bounded-history и
ограничения population сохраняются. `NewWithS6ObservationProbe` выбирает их
только при диагностическом tag; ordinary daemon/Desktop/SDK остаются OFF.

The finite FD consumer now has source/ordinary QA evidence in [section 39](s6-strong-observation-implementation-scope.md#39-closed-s6-diagnostic-fd-entry-2026-11-02): 73 native RUN/PASS, two scoped tagged lints and Linux test compile-only. Parent FD inheritance, standalone artifact and actual enabled-source cost still require qualification. / Конечный FD-consumer реализован и проверен обычным QA; настоящий parent/артефакт и стоимость ON остаются открытыми.

Remaining / Осталось: parent FD launcher/standalone CLI cost artifact; independently
verified run/artifact/boot/clock binding and UTC/retention/gap handling;
configured capacities/cadence and actual OFF/ON cost; K3 cross-anchor continuous
predicate and current-pin qualification; K5 independent benign-load/UTC issuers;
K11 candidate/unchanged-Desktop FIRST and K16 old-event capability. Neither local
COMPLETE nor caller labels establish these facts. Counts/polling B do not replace
selected A. K10 coarse CodeStatus, K5 Total 0 DISABLED and raw pin-membership's
non-durability qualification must survive every future transport unchanged.

No thresholds, gate statuses, fleet permissions, resource admission or release
choices change here. / Пороги, статусы17условий, разрешения и решение выпуска
не меняются; пропуски остаются UNKNOWN.

**Separate measurement acceptance, 2026-11-02:** the agreed [Common32](s6-common32-baseline-dev-2026-11-02.ru.md) and [pin-write](s6-pin-write-baseline-dev-2026-11-02.ru.md) pairs close only the finite `load_run_on_candidate` condition. The manifest now records 8 done, 2 partial, 6 not_done and 1 deferred; the release decision is still null. Enabled-source cost, first-contact, loopback and other S6 obligations remain separate. This does not establish full standalone 512 MB suitability or statistical regression bounds.

**Отдельное принятие измерений, 2026-11-02:** Common32 и pin-write закрывают только выбранное конечное условие `load_run_on_candidate`. Теперь в манифесте 8 done, 2 partial, 6 not_done и 1 deferred; решение о выпуске — null. Стоимость включённых источников, first-contact, loopback и остальные обязательства S6 остаются отдельными. Полная пригодность standalone corsad в 512 МБ и статистические границы регрессии не доказаны.

**Subsequent loopback acceptance, 2026-11-02:** the [component report](s6-loopback-cli-checks-2026-11-02.md) joins nine measured default-bound/offender checks with the earlier policy and compatibility evidence, closing only `loopback_inbound_class`. The manifest now records 9 done, 2 partial, 5 not_done and 1 deferred; `release_decision` remains null. The same report preserves the actual CLI matrix as INCOMPLETE and the diagnostic S6 ELF as BUILT_NOT_EXECUTED. Enabled-source OFF/ON cost and full A observation remain unverified.

**Последующее принятие loopback, 2026-11-02:** [компонентный отчёт](s6-loopback-cli-checks-2026-11-02.md) связывает девять измеренных проверок границ/нарушителей с прежними свидетельствами политики и совместимости, закрывая только `loopback_inbound_class`. В манифесте теперь 9 done, 2 partial, 5 not_done и 1 deferred; `release_decision=null`. В том же отчёте actual CLI остаётся INCOMPLETE, diagnostic S6 ELF — BUILT_NOT_EXECUTED. Стоимость OFF/ON и полное наблюдение A не подтверждены.

Source audit / Сверка исходников: **2026-10-23**. Status / Статус: **draft source matrix; full observation plan incomplete / проект матрицы источников; полный план наблюдения не завершён**.

**11 November source QA / QA исходников 11 ноября.** Four K5 reducer tests
passed on macOS arm64, covering the strict UTC day threshold, interval union,
scope, coverage and segment reconstruction. Live UTC binding and independently
verified permitted benign load remain open. For K11, four SQLite/store tests
passed. A fresh read-only snapshot saw the exact tuple after `AppendReportNew`,
while an older snapshot did not. The unchanged published Linux amd64 Desktop
was rechecked by SHA-256. K11 still needs the functional check on both Desktop
artifacts and calibrated time bounds on the comparison platform.

Четыре теста K5 подтвердили строгий суточный порог, объединение интервалов,
область и покрытие, а также восстановление сегментов. Привязка к UTC на стенде
и независимое подтверждение разрешённой добросовестной нагрузки ещё открыты.
По K11 четыре теста SQLite/store прошли. Точный кортеж виден свежему read-only
snapshot после `AppendReportNew`, старый snapshot его не увидел. SHA-256
опубликованного Linux amd64 Desktop совпал. Для K11 остаются функциональная
проверка обоих Desktop и калиброванные границы на платформе сравнения.

**K5 UTC projection QA / QA преобразования K5 в UTC.** A test-only Go overlay
confirmed conversion of checkpoint-relative intervals with a fixture offset
enclosure, conservative uncertainty bounds and UTC-day clipping with a gap.
Seven tests and 30 subtests passed. Real calibration, clock continuity,
artifact/run attribution and the independent benign-load witness remain open.

Семь тестов и 30 подтестов подтвердили арифметику преобразования checkpoint
на заданной модели погрешности. При пропуске подтверждённое превышение часа
остаётся P, а ровно час остаётся UNKNOWN. Реальные калибровка, непрерывность,
привязка к запуску и независимое свидетельство нагрузки ещё открыты.

**K3 continuous-window QA / QA непрерывного окна K3.** A reference check
over fixture interval bounds passed 10 cases for the three simultaneous
thresholds, including cross-anchor deduplication and a brief dip between
polls. Three Go tests of the source owners passed 25 test events on macOS
with loopback available. A release check still needs qualified interval
construction, current-pin evidence and continuous cross-anchor coverage.

Десять проверок эталонного расчёта K3 на тестовых интервалах прошли, включая
дедупликацию между узлами и краткий провал между опросами. Три Go-теста
исходных владельцев дали 25 RUN/PASS с подтестами. Для приёмки ещё нужны
подтверждённые интервалы, текущие pins и непрерывное покрытие всех узлов.

**K3 pin custody QA / QA источника pins для K3.** Store tests distinguished
30 memory-only pins with equal `written`/`changes`, 31 live pins while
only 29 were on disk, and the exact 30-pin image recovered after a successful
write followed by an earlier-stage refusal of the next write. A sufficient
K3 lower bound can use the intersection of current memory and a qualified
writer image in the same epoch. The current raw source does not publish that
bound. Qualification must cover all accessible writers, recovery and gaps.

Тесты показали 30 pins в memory-only при равных `written`/`changes`,
31 pin в памяти при 29 на диске и ровно 30 после открытия успешного образа.
Достаточная нижняя граница K3 может считать пересечение текущей карты и
подтверждённого образа той же эпохи. Источник этого свидетельства ещё нужно
подключить к доступным writer/recovery путям и проверять непрерывность.

**K16 previous Desktop / K16 на предыдущем Desktop.** Rechecked the
unchanged published v2.4.70 Linux amd64 Desktop and its matching source.
`fetchPeerHealth` and `getActiveConnections` expose point state. The internal
`peer.disconnected` topic omits ConnID/generation/cause, can follow a failed
dial, and is not a complete loss-accounted observation stream. K16 still
needs an external observer proven against the unchanged artifact. The
delivery part remains tied to K11.

На неизменённом v2.4.70 Linux amd64 статически подтверждены точечные API.
Внутренний `peer.disconnected` не содержит ConnID, поколения и причины,
может следовать за неудачным dial и не даёт полного потока с учётом потерь.
Для K16 остаётся проверка внешнего источника на том же бинарнике. Доставка
остаётся связана с K11.

## English

The owner approved only the calendar and spread threshold in the [recorded decision](d1-release-decision-proposal.md): seven baseline days before the tag, 72 acute hours, all three spread tests together for three consecutive days, then 14 stability days; verdict no earlier than day 28 after the tag. The spread tests remain ≥40% of distinct connected identities advertising protocol ≥31, ≥30 distinct identities with v2 proof across anchors, and ≥30 pins on every public anchor. Day 45 without spread requires a separate decision; day 60 is not automatic success. The recorded reset rules apply to affecting changes.

This matrix checks what current code actually exposes. It does not select the other K1–K17 numerical thresholds, resources, hosts, sampling rates or permissions for polling, deployment or release. Those remain **UNSELECTED**. It does not close `network_observation_plan` in the [17-condition admission manifest](../../packaging/release-admission.json). Windows/DACL is **UNVERIFIED**; independent cryptographic review is **OPEN**, as described in the [external-review package](s6-external-review-package.md).

## Русский

Владелец утвердил только календарь и порог распространения в [записанном решении](d1-release-decision-proposal.md): семь суток baseline до тега, 72 часа острой фазы, все три порога одновременно три дня подряд, затем 14 суток устойчивости; итог не раньше 28-х суток после тега. Пороги сохраняются: ≥40% различных соединённых identity объявляют протокол ≥31; ≥30 различных identity доказали v2 в объединении опорных узлов; ≥30 pin на каждом публичном опорном узле. На 45-е сутки без распространения нужно отдельное решение; 60 суток не дают автоматического успеха. Действуют записанные правила повторного наблюдения после затрагивающих изменений.

Матрица сверяет доступные источники с текущим кодом. Другие численные пороги K1–K17, ресурсы, hosts, частота сбора и разрешения опроса, развёртывания и выпуска остаются **НЕ ВЫБРАНЫ**. Матрица не закрывает `network_observation_plan` в [манифесте 17 условий](../../packaging/release-admission.json). Windows/DACL **НЕ ПРОВЕРЕНЫ**, независимая криптоэкспертиза **ОТКРЫТА**; см. [внешний пакет](s6-external-review-package.md).

## K1–K17: code and limitations / Код и ограничения

Sources below are source-inspection findings, not executed candidate or old-release API checks. Revalidate them on the selected release candidate. / Ниже — результат чтения исходников, а не запуска кандидата или API старого выпуска. Источники заново сверяются на выбранном кандидате.

| Criterion / Критерий | Source / Источник | Available semantics / Доступная семантика | Remaining definition or gap / Что уточнить |
|---|---|---|---|
| K1 · v2 share / доля v2 | [session_kind_metrics.go](../../internal/core/node/session_kind_metrics.go): `SessionKindStats`, `sessionKindDirection.note`, `refreshLiveSessionKinds` | Cumulative counts are sessions; outbound counts cover CM publication, while live gauges also include the legacy dial path. / Накопительные числа считают сессии; исходящие — публикацию CM, живые gauges включают и старый путь дозвона. | Define eligible population, denominator-zero and minimum exposure; local counters cannot attribute remote TLS-first settings or DPI. / Определить выборку, нулевой знаменатель и минимальную экспозицию; причина legacy из этих чисел не следует. |
| K2 · legacy claiming v2 / legacy с заявленной v2 | Same file / тот же файл: `sessionKindDirection.note` | `legacy_at_claimed_v2` exists, counts sessions and has no per-peer attribution. / Счётчик есть, считает сессии, атрибуции конкретному пиру нет. | Define “sustained growth” and correlate investigation evidence; growth alone does not prove interception. / Определить «устойчивый рост» и источники разбора; рост не доказывает перехват. |
| K3 · spread / распространение | [session_kind_metrics.go](../../internal/core/node/session_kind_metrics.go): `liveKindBucket.count`; [frame.go](../../internal/core/protocol/frame.go): `PeerHealthFrame`; [peer_management.go](../../internal/core/node/peer_management.go): `peerHealthFrames`, `ActiveConnectionsJSON` | Live v2 gauges expose per-direction distinct counts, not identity sets; peer-health has no current-v2-proof discriminator. / Живые v2-gauges дают различные identity внутри каждого направления без множеств; peer-health не различает текущее доказательство v2. | Exact union is unavailable. **Conservative witness:** maximum of ready per-anchor/per-direction distinct-v2 counts lower-bounds their union; maximum ≥30 suffices for the observed slice, maximum <30 leaves union UNKNOWN. Never sum counts or require ≥30 on a particular anchor. A point witness does not establish three-day coverage. The full plan must choose sufficient sampled coverage or an exact bounded identity source, preserving approved thresholds. / Точного объединения нет. **Достаточное свидетельство:** максимум готовых distinct-v2-gauges по узлам/направлениям — нижняя граница объединения; ≥30 достаточно для наблюдаемого среза, <30 оставляет union НЕИЗВЕСТНЫМ. Не суммировать числа и не требовать 30 на заданном узле. Точечное свидетельство не доказывает три дня наблюдения. Полный план выбирает достаточное покрытие либо точный ограниченный источник identity, сохраняя утверждённые пороги. |
| K4 · dial outcomes / исходы дозвона | [rollout_metrics.go](../../internal/core/node/rollout_metrics.go): `sessionOutcomeCounters.record`, `snapshot` | Completed outbound attempts classified as success/connect/compat/other; not handshake-phase counters. / Завершённые исходящие попытки: успех/connect/compat/other; фаз рукопожатия нет. | Define zero-baseline comparison, minimum attempts, and precedence between percentage-point and multiplier rules. / Определить сравнение с нулевой базой, минимум попыток и приоритет правил в п.п. и множителях. |
| K5 · listener refusals / отказы слушателя | [listener_refusal.go](../../internal/core/node/listener_refusal.go): `listenerRefusals.stats`; [routing_commands.go](../../internal/core/rpc/routing_commands.go): `RegisterRoutingCommands` | Reason counters have their own timestamps; `closed_without_alert` is a subset of refusals. / У счётчиков причин свои timestamps; `closed_without_alert` входит в число отказов. | Counters do not measure sustained refusal duration or honest-load attribution. Define sampled-duration evidence and denominator without double counting, or provide actual duration if required. / Счётчики не измеряют длительность отказов и честность нагрузки. Определить дискретное наблюдение длительности и знаменатель без двойного счёта либо отдельный источник длительности. |
| K6 · pin capacity / ёмкость pin | [secure_session_store.go](../../internal/core/node/secure_session_store.go): `stats`, `identityPinCapacityUsedLocked` | Full uses accounted capacity including reservations; `pinned_identities` is current stored identities. Existing pins remain served. / Заполнение учитывает резервы; `pinned_identities` — текущие записи, прежние pin обслуживаются. | Do not label pin count as irreversible ever-proved total: approved removals can reduce it. Decide capacity/refusal escalation separately. / Не считать число pin необратимым числом всех когда-либо доказавших v2; предусмотренное снятие уменьшает его. Реакция на заполнение утверждается отдельно. |
| K7 · endpoint bindings / привязки endpoint | Same file / тот же файл: `stats`; [secure_session.go](../../internal/core/domain/secure_session.go): `SecureSessionStoreStats` | Protected capacity is shared by K and R; K has a reserve. Reasoned refusal counters are available. / Защищённая ёмкость общая для K и R, у K есть резерв; счётчики отказов по причинам доступны. | Use `(K+R)/protected_capacity` and R ceiling `capacity-reserve`; separate per-identity refusals from aggregate occupancy. Thresholds remain unselected. / Использовать общую занятость `(K+R)/protected_capacity` и потолок R `capacity-reserve`; отказы одной identity не равны общей занятости. Пороги не выбраны. |
| K8 · downgrade/backoff / downgrade и backoff | [secure_session.go](../../internal/core/domain/secure_session.go): refusal/backoff fields; [secure_session_store.go](../../internal/core/node/secure_session_store.go): `stats` | Identity refusal also covers a live v2 requirement; retry pacing may reflect ordinary failure or full storage. / Отказ identity включает требование живой v2-сессии; pacing может быть следствием обычного сбоя или заполнения. | Define rates, exposure, zero baseline and investigation; correlated growth alone is not proof of mass rollback or DPI. / Определить скорости, экспозицию, нулевую базу и разбор; одновременный рост не доказывает массовый откат или DPI. |
| K9 · store/time / хранилище и время | [secure_session_store.go](../../internal/core/node/secure_session_store.go): `auditPinStoreLocations`, `startupRefusal`, `stats`, `reportClockJump` | Unsafe storage can prevent startup, so no successful RPC reports it. Clock fields exist; `secure_sessions` has `read_at`, not its own `started_at`. / Небезопасное хранилище может запретить старт и исключить RPC. Поля часов есть; у раздела нет собственного `started_at`. | Include startup/supervisor logs; pair counters using `session_kinds.started_at` in the same response, and account for gaps when measuring active-clock duration. / Включить логи старта/супервизора; пары счётчиков привязать к `session_kinds.started_at` того же ответа, пропуски учитывать отдельно. |
| K10 · connection health/disconnects / состояние и разрывы | [peer_management.go](../../internal/core/node/peer_management.go): `peerHealthFrames`, `isActiveConnectionFrame`, `ActiveConnectionsJSON` | Live state is sampled; `last_disconnect_code` clears on successful reconnection. / Состояние наблюдается дискретно; последний код разрыва очищается при успешном подключении. | Polls miss brief events: no claim of true disconnect frequency/top-three events. Define sampled-state proportions and freshness; event totals need a different source if required. / Опрос пропускает короткие события: истинная частота и топ-3 разрывов недоступны. Определить доли наблюдений и свежесть либо отдельный источник событий. |
| K11 · delivery canary / канарейка доставки | [command_table.go](../../internal/core/rpc/command_table.go): `RegisterMessageCommands`, `RegisterChatlogCommands`; [provider.go](../../internal/core/rpc/provider.go): `DMRouterProvider.SendMessage`; [dm_router.go](../../internal/core/service/dm_router.go): `DMRouter.SendMessage`; [frame.go](../../internal/core/protocol/frame.go): `ChatEntryFrame` | `sendDm` returns pending/message/to, **no message ID**; pending is neither sent nor delivered, and later asynchronous failure is not reflected in that response. Chatlog has IDs/status but no delivery timestamp. / `sendDm` возвращает pending/message/to **без ID сообщения**; pending не означает отправку или доставку, последующий асинхронный сбой в ответ не попадает. В chatlog есть ID/статус без времени доставки. | Obtain and unambiguously correlate the ID through a selected chatlog/API method; that method is still unverified. Define denominator/accounting for missing or ambiguous matches, API errors and asynchronous failures. Pending/uncorrelated results are UNKNOWN, not zero or success. Separate send/receipt-poll cadence and monotonic first-observation bounds: a 15-minute poll cannot establish 60-second/10-minute delivery. Workload budget is unselected. / ID нужно отдельно получить и однозначно связать с отправкой через выбранный метод chatlog/API; метод ещё не проверен. Учёт отсутствующих/неоднозначных совпадений, ошибок API и асинхронных сбоев в знаменателе не выбран. Pending и несопоставленные исходы — НЕИЗВЕСТНО, не ноль и не успех. Разделить частоту отправки/опроса и monotonic-границы первого наблюдения: опрос раз в 15 минут не доказывает доставку за 60 секунд/10 минут. Бюджет нагрузки не выбран. |
| K12 · delivery/queues / доставка и очереди | [aggregate_status.go](../../internal/core/node/aggregate_status.go): `AggregateStatus`; [datagram_diagnostics.go](../../internal/core/node/datagram_diagnostics.go): `FetchDatagramSummary`; [metrics.go](../../internal/core/datagram/metrics.go): `CollectDiagnostics`, `Snapshot` | Queue gauges and datagram/handler/local-sender counters exist with different scopes/stamps. Handler panics are included in failures; disabled datagram returns an error. / Очереди и счётчики есть с разными областями и stamps; паники входят в ошибки, отключённая datagram даёт ошибку. | Pair each family by its own stamps; preserve exact JSON casing. Do not sum overlapping pending scopes, count panics twice, or treat disabled as measured zero. Define no-traffic and queue-drain semantics. / Пары — по stamps каждого семейства, регистр JSON сохранять; не суммировать пересекающиеся очереди и паники повторно, отключение не считать нулём. Определить отсутствие трафика и дренирование. |
| K13 · resources / ресурсы | [resource_usage.go](../../internal/core/node/resource_usage.go): `ResourceUsage`; [runtime_metrics.go](../../internal/core/node/runtime_metrics.go): `RuntimeMetrics`; [runtime_metrics_commands.go](../../internal/core/rpc/runtime_metrics_commands.go): `RegisterRuntimeMetricsCommand`; [resource_breakdown.go](../../internal/core/node/resource_breakdown.go): `ResourceBreakdown`, `sessionsUsage` | `getRuntimeMetrics` already exists with authenticated loopback policy. CPU values are runtime estimates; OS accounting remains authoritative. MemStats/cgroup are not RSS; breakdown is a floor, not total memory. / Runtime-RPC уже есть с loopback-аутентификацией. CPU — оценка runtime, учёт ОС отдельно. MemStats/cgroup не равны RSS, breakdown — нижняя граница. | Select OS RSS/CPU sources and process/container/Desktop scope; retain unsupported values as unknown. Traffic bytes divided by connections measure exposure, not memory per connection. Resource thresholds need comparable baseline/noise and separate approval. / Выбрать RSS/CPU ОС и область process/container/Desktop; unsupported не превращать в ноль. Traffic/соединения не даёт память на соединение. Ресурсные пороги требуют сопоставимой базы/шума и отдельного решения. |
| K14 · crashes/start refusals / падения и отказ старта | Shared `Service.startedAt`; [secure_session_store.go](../../internal/core/node/secure_session_store.go): `startupRefusal`; operator/supervisor logs / логи оператора и супервизора | New process start is observable; its cause is not. Failed startup may have no RPC. / Новый запуск виден, его причина — нет; при отказе старта RPC может отсутствовать. | Correlate planned operator/release/recovery stops with exit records; distinguish crash, unreachable endpoint and safety refusal. / Сопоставить плановые остановки, выпуск и recovery с exit-записями; различать падение, недоступность и защитный отказ. |
| K15 · complaints / обращения | Named support/issue intake / назначенный канал поддержки | Human reports have no current machine-metric equivalent. / Машинная метрика не заменяет сообщения пользователей. | Select intake owner/channel, independent-user deduplication and classification; thresholds remain unselected. / Назначить канал, ответственного, дедупликацию пользователей и классы; пороги не выбраны. |
| K16 · old-release control / контроль старого выпуска | Same peer-health/chatlog commands, on the selected old artifact / те же команды выбранного старого артефакта | Current-source inspection does not establish old binary API or available chatlog. Historical `v2.4.70` is not automatically the selected baseline. / Текущий код не доказывает API старого бинарника или chatlog; прежняя ссылка на `v2.4.70` не выбирает baseline. | Pin old release/artifact and verify response capabilities before baseline; select control duration and bidirectional canary coverage separately. / Зафиксировать старый выпуск/артефакт, проверить ответы до baseline; отдельно выбрать длительность контроля и направления канарейки. |
| K17 · TLS-first switch / выключатель TLS-first | [routing_commands.go](../../internal/core/rpc/routing_commands.go): `RegisterRoutingCommands`; [secure_session_store.go](../../internal/core/node/secure_session_store.go): `SecureSessionStoreStats` | `v2_tls_first_disabled`, `dials_opened_by_probe`, `v1_refusals_after_v2_welcome` already exist locally. / Локальные поля выключателя и исходов уже есть. | Local flag is not network-wide switch usage or its cause. Correlate operator/support rationale; define isolated DPI versus wider incidents separately. / Локальный флаг не показывает долю сети и причину выключения. Нужны объяснения оператора/поддержки и отдельная классификация инцидентов. |

## Before the full plan is owner-reviewable / До передачи полного плана владельцу

1. Choose a valid K3 evidence method: conservative ready-gauge witnesses with explicit time coverage, or a bounded proof-linked identity source for exact deduplication. Do not infer proof from advertised version, sum aggregate counts or turn the sufficient witness into an extra per-anchor threshold. / Выбрать свидетельство K3: консервативные готовые gauges с явным временным покрытием либо ограниченный источник identity с доказательством для точной дедупликации. Не выводить доказательство из версии, не суммировать агрегаты и не превращать достаточное свидетельство в дополнительный порог каждого узла.
2. Define common data-quality rules: candidate/build and anchor identity; sequential poller; same-instance counter pairs; each family's `read_at`; restart segments; gauge readiness/freshness; missing intervals; zero denominators and minimum exposure. **Missing, unreadable, unsupported or insufficient evidence is UNKNOWN, not zero or PASS.** / Определить сборку и узлы, последовательный опрос, пары одного экземпляра, `read_at` каждого семейства, рестарты, готовность gauges, пропуски, знаменатели и экспозицию. **Отсутствующее, нечитаемое, неподдерживаемое или недостаточное свидетельство — НЕИЗВЕСТНО, не ноль и не PASS.**
3. Resolve the old-release capability matrix and canary timing contract. Then prepare only the necessary collection work; this audit creates no collector requirement or new framework. Historical claims that runtime CPU/goroutine or switch diagnostics are absent are stale; the existing sources retain the limitations above. / Сверить возможности старого выпуска и временной контракт канарейки, затем готовить необходимый сбор. Матрица не вводит новый framework. Старые утверждения об отсутствии runtime CPU/goroutine и switch-метрик устарели, но ограничения источников сохраняются.
4. Present one coherent owner packet for remaining thresholds, exposure/coverage numbers, anchor roles/hosts, responsible people, cadence/workload, support and retention. Preserve STOP/review handling in the calendar proposal; no new numerical criterion is approved here. Live access, resources and release remain separate. / Подготовить единый пакет оставшихся порогов, экспозиции/покрытия, hosts/ролей, ответственных, частоты/нагрузки, поддержки и хранения. Сохранить порядок STOP/разбора из календарного предложения; новых численных критериев здесь не утверждено. Доступ, ресурсы и выпуск согласуются отдельно.
