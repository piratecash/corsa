# Inactive own-DM record admission / Неактивный допуск записей own-DM

## English

One unused INTERNAL constructor `NewInactiveOwnDMAdmissionCandidate` creates a new
Service, its owner-bound port and the existing charged R admission owner together.
It requires an explicit finite `OwnDMResidenceProfile`; there is no deployment
value/default, config/RPC/wire flag, existing-Service getter or late attachment.
Normal node/Desktop/DMCrypto/SDK/raw/import/reseed constructors remain inactive.
The separate provenance-only constructor still stages no R records.

The lifetime starts at entry to node candidate Submit, before that call's
prepare/verification/storage. Earlier service key lookup/encryption and the
start of the user's action are outside this boundary. The private existing
observed-monotonic clock supplies the original anchor and exact actual-Run
started token. An original pre-Run Submit remains NoAdmission even when storage
returns after Run starts. A required copied finite profile, checked overflow,
original context Done, message TTL, exact delivery cancellation and shutdown
bound PRESTAGE authority. The interval is half-open; ACK, retry, queue residence,
new records and redraw do not refresh it. Tests supply proposal durations only;
numeric deployment/G2 approval and measurement remain separate.

The genuine typed encrypted message follows ordinary storage, actual CM Ready,
Route and the common first directed item. Only its actual successful socket
Write closes the retained ACK. The Submit tail reserves X then distinct Y in
the SAME fixed256 table; pending ACK, verification, Processing and earned work
use the same table as R1b. The table type also hosts the separate immediate-K
variant; this construction enables charged R only and does not activate combined
K work. One free slot permits X only; a full table refuses
without eviction/debit. X==Y uses one slot/record; a new allocation uses
OutgoingSend. Distinct roles admit/confirm independently, without an atomic pair
promise. They share the existing charged R FIFO, aggregate30/60 rolling rate
and startup60 observed seconds. The one existing paced joined worker polls ACK
nonblockingly; there is no new queue/map/worker/waiter/timer/dial.

X's original pin observation is captured before storage; Y's exact CM proof,
ConnID/session and original pin binding precede its readiness waits. Settlement
consumes the genuine original claim once, transferring only reserved refs. Raw
frames, imported keys, incoming DM and diagnostics cannot mint this authority.
The already available exact-network signed record is copied into fixed bounded
storage and genuinely verified with min_session>=2 outside owner locks. Missing,
foreign, min1 or changed records refuse only optional admission; no lookup/dial
or fake Window TargetProof is added. Existing unsolicited receiver policy is
not bypassed or declared complete by this local-use path.

Final stage locks gateR -> evidenceR -> deliveryMu -> resolver.mu -> trust.muR
-> store.mu and rechecks original Run/deadline/cancel/claim/owners, exact Body AND
Sig/sequence/min2 and shared rate/quotas. Both typed validators enter common
allocation/revision/C3 mechanics. X and Y get OutgoingSend and ProvenNextHop;
already eligible R origin is preserved. The original absent-X observation is
not refreshed after ACK: its own stage publishes only the exact same-claim
earned binding for sibling validation. C3 delete/readd cannot reuse it. That
binding certifies in-memory protection, never strict durability/confirmation.

Stage, owed binding and debit commit without a fallible gap. Existing strict
snapshot ACK and legacy drain/purge complete the obligation. Unknown/failed
writes do not refund or confirm it. Deadline/cancel after stage cannot erase
protection; actual backend return AND Close precede physical slot release.
Shutdown joins the existing worker and keeps any stopped earned history in that
closed Service only; restart does not replay runtime claim/queue authority.
Ordinary successful storage/DirectMessage echo stays true if optional provenance
or admission fails. No activation, resource/latency acceptance or D1 release is
implied. Fixed per-owner pointers/arrays exclude ciphertext/channel backing and
allocator costs; existing delivery/outbox populations are not globally bounded.

Node functional sources cover real Run/CM/socket ACK/strict positive using a
private pre-Run clock fixture. Service sources independently cover real typed
DMCrypto encryption, SQLite, CM/writer provenance and optional-refusal echo.
This slice does not claim a combined successful service R stage. Ordinary
import_contacts makes X a trusted contact, not K: K is only the local contact fact
of `AddLocalContact` ([local contact pin](session-v2-local-contact-pin.md)). No
public test bridge or private clock is added.

**Recipient record supplied by the layer gate.** The post-quantum layer gate of a
send runs in the service before Node Submit, outside this admission boundary. When
the recipient's layer is not stored yet, its live `get_identity` question with a
target proof imports X's own verified signed record into the trust store
([layered encryption](../protocol/layered-encryption.md) §18). A min2 record of X
is then the "already available" record of role X: the same original claim earns X
as OutgoingSend and Y as ProvenNextHop, independently and in the shared FIFO, X
usually first. The gate adds no authority: the lookup is the gate's own, R2 still
adds no lookup or dial, and the worker re-verifies the copied record with
min_session>=2 against the exact current trust-store bytes; the authority is the
original own-send claim alone. A send that stays classic (no layer, or the user's
"classic until it has keys" mark) imports nothing, and X's role refuses for a
missing record exactly as before. The SDK integration test asserts both roles of
one claim.

## Русский

Неиспользуемый INTERNAL-конструктор одновременно создаёт новый Service, opaque
port и прежний общий owner R. Конечный профиль времени обязателен; значения для
выпуска и default нет. Обычные конструкторы, config/RPC/wire, импорт и outbox
не получают origin. Прежний provenance-only кандидат R не ставит.

Anchor фиксируется на входе в node Submit до его prepare/verify/store. Более
ранние lookup/encryption сервиса и начало действия пользователя не входят в эту
границу. Используются исходные monotonic sample и token фактического Run. Вызов
Submit до Run не получает admission после ожидания хранения. Конечный скопированный
профиль, overflow-проверки, исходные Done/TTL, точная отмена delivery и shutdown
ограничивают право ДО stage. Ровно на deadline право истекло; ACK, retry, очередь
и новый record срок не продлевают. Числа тестов — предложения, не политика G2.

Настоящие CM Ready, Route и первый item остаются в пути; ACK закрывает только
успешный socket Write. X и отдельный Y занимают прежние общие 256 слотов вместе
с pending ACK, Processing и earned work. При одном свободном месте допускается
X, при полном owner — отказ без вытеснения/дебета. X==Y учитывается один раз.
Общий FIFO класса R, лимит30/60 и startup60 сохранены. Используется один прежний
paced/joined worker без новой очереди, map, waiter, таймера или dial.

Исходные X observation и Y CM proof/binding не снимаются заново после ожиданий.
Только уже имеющийся signed record точной сети/identity с min_session>=2 проходит
настоящую проверку вне locks. TargetProof Window не подделывается. Перед stage
проверяются исходный claim/Run/deadline/отмена, owners, текущие Body И Sig/seq,
лимиты20k/R8192 и общий rate. Для разных X/Y допускается независимый результат;
атомарная пара не обещается. Собственный stage отсутствовавшего X оставляет
точный earned binding того же claim для Y; C3 delete/readd его не возрождает.
Это факт защиты в памяти, не подтверждение записи.

Прежний strict ACK и drain/purge завершают earned обязательство. Unknown/ошибка
не возвращают дебет и не дают подтверждения. Отмена/срок после stage не снимают
защиту; слот освобождается только после реальных return и Close. Очередь не
восстанавливается после рестарта. Успешные обычные storage/echo остаются правдивыми.
Активация, численный профиль G2, ресурсная приёмка и выпуск D1 отдельно.

Node-тесты содержат положительный путь настоящих Run/CM/ACK/strict с private
clock до Run. Service-тесты отдельно проверяют настоящие DMCrypto/SQLite/CM и
правдивый echo при отказе. Полный положительный service R stage здесь не заявлен.
Обычный import_contacts делает X доверенным контактом, но не K: K — только
локальный факт контакта из `AddLocalContact`
([локальный pin контакта](session-v2-local-contact-pin.md)). Новый test bridge и
private clock не добавляются.

**Запись получателя, которую приносит шлюз слоя.** Шлюз постквантового слоя
отправки работает в service до Node Submit, вне этой границы допуска. Если слой
получателя ещё не сохранён, его живой вопрос `get_identity` с target proof
импортирует собственную проверенную подписанную запись X в trust store
([послойное шифрование](../protocol/layered-encryption.md) §18). Тогда min2-запись X
и есть «уже доступная» запись роли X: та же исходная заявка зарабатывает X как
OutgoingSend и Y как ProvenNextHop — независимо, в общей FIFO, обычно X первым.
Шлюз не добавляет authority: поиск принадлежит самому шлюзу, R2 по-прежнему не
добавляет lookup или dial, а worker заново проверяет скопированную запись с
min_session>=2 против точных текущих байтов trust store; authority — только
исходная заявка собственной отправки. Отправка, оставшаяся классической (слоя нет
или стоит пользовательская пометка «классика, пока нет ключей»), ничего не
импортирует, и роль X, как и раньше, отказывает из-за отсутствия записи.
Интеграционный SDK-тест проверяет обе роли одной заявки.
