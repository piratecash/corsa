# Releases

## Release policy / Правила выпуска

**All versions.** The owner retired live pilots and mandatory observation windows on 2026-12-13.
No release requires a live baseline, a waiting period, an adoption threshold or a post-release report.
The local S6 tests exercise the code offline. Separate performance checks do not require a live deployment.
Earlier schedules in decision records are historical.

**Для всех версий.** С 13 декабря 2026 года по решению владельца мы не проводим пилоты
и недельные наблюдения. Выпуск не требует сбора данных с боевых узлов, ожидания до или
после тега, порога распространения или отчёта после обновления. Тесты S6 выполняются локально.
Отдельные проверки производительности можно проводить на стенде. Прежние календари отменены.

## Interim 2.5.71 publication — 2026-10-30

Historical scope only: the owner approved release without product, Python and
CGO test execution, while admission, lint and all five builds remained mandatory.
The successful Release run is [40978571833](https://github.com/piratecash/corsa/actions/runs/40978571833).
The archived [approval](https://github.com/piratecash/corsa/blob/f8139aa949df89e3f51f0a240eaf440b6f171255/packaging/interim-release-v2.5.71.json)
is bound to that published tree. It is no longer a DEV publication path. The
release did not complete S6, independent crypto review, Windows/DACL or Tor checks,
D1/G2 activation or full-load 512 MB acceptance. Failed and skipped tests remain
unverified; this publication is not a green product-suite result.

Историческая область: владелец разрешил опубликовать 2.5.71 без продуктовых,
Python и CGO-тестов с сохранением admission, lint и пяти сборок. Этот допуск
относится к опубликованному срезу, а не к последующей работе DEV; S6, D1/G2 и
ресурсная приёмка им не закрыты. Отказы и пропуски не переименованы в PASS.

> **Current S6 release scope — 2026-10-29.** The
> [urgent full-product scope](operations/urgent-full-product-release-scope.md)
> covers current DEV, daemon and clients. The owner deferred session
> K2/R1b/R2/N-in activation to the next release and accepted protocol-only
> compatibility with selected PirateCash 071855, satisfied by source 31≥31.
> The selected matrix is daemon+Desktop on Linux amd64, macOS arm64/amd64
> and Windows amd64/arm64; Android APK/AAB follow separately. Only overlaysim
> is DEFERRED to D1, not PASS; generic make test-all is not green. All other
> applicable emitted-product/routing/TLS/pin tests and builds remain required.
> D1/G2 activation is outside this S6 release; older G2 requirements below
> concern that separate activation boundary. Applicable conditions in the
> release gate, independent crypto review, the full suite and final
> release admission remain fail-closed until accepted evidence and owner
> decision; recorded Windows/Tor deferrals stay UNVERIFIED.
>
> **Текущая область S6 — 2026-10-29.**
> [Срочный полный релиз](operations/urgent-full-product-release-scope.ru.md)
> включает текущий DEV, демон и клиенты. Владелец перенёс активацию session
> K2/R1b/R2/N-in на следующий релиз; для выбранного PirateCash 071855 принят
> только протокольный критерий, выполненный проверкой исходников 31≥31.
> Матрица — демон+Desktop на Linux amd64, macOS arm64/amd64 и Windows
> amd64/arm64; Android APK/AAB позже отдельно. Только overlaysim DEFERRED
> до D1, не PASS; общий make test-all не зелёный. Все остальные применимые
> тесты выпускаемых продуктов, routing/TLS/pins и сборки сохраняются.
> Активация D1/G2 вне этого S6-релиза; прежние требования G2 ниже относятся
> к отдельной границе активации. Применимые условия допуска,
> независимая crypto review, полный набор тестов и итоговый допуск остаются
> закрытыми до принятия свидетельств и решения владельца; записанные
> отсрочки Windows/Tor остаются UNVERIFIED.

## Scope / Область проверки

[The recorded Tor deferral](operations/d1-release-decision-proposal.md#measurement-scope-2026-10-23)
remains in force. Proxy safety and authentication still apply. Codex and Claude Fable review
the same candidate and recheck fixes to the reviewed paths.

[Решение по Tor](operations/d1-release-decision-proposal.md#measurement-scope-2026-10-23)
остаётся в силе. Сохраняются проверки прокси и аутентификации. Codex и Claude Fable
проверяют один и тот же коммит и повторно рассматривают затронутые исправления.

## English

### What publishes a release

| Path | What it publishes | Gated |
|---|---|---|
| `.github/workflows/release.yml`, on a pushed `v*` tag | binaries for every platform as workflow artifacts, then a GitHub release with them | yes, the `admission` job |
| `make build-android-release`, `make build-android-aab` | the release-signed APK and App Bundle meant for a store | yes, `release-admission` is a prerequisite |
| `.github/workflows/ci.yml`, on pushes to `dev`/`master` and pull requests | nothing: lint, vulnerability check and tests only | — |
| `Dockerfile`, `docker-compose.yaml` | nothing: images are built locally, no workflow pushes them | — |

There is no nightly or automatic release from a branch.

**Outside the gate:** `make build-node-*`, `build-desktop-*`, `build-cli-*`, `build-all`,
`build-android`, `build-android-debug` and `install-desktop-linux` are development builds and do not
run the gate. Uploading a locally built binary by hand is not covered by anything in the repository;
a release is what the release workflow publishes.

### Release admission gate

A build that runs the secure session (protocol v2, [session_v2.md](protocol/session_v2.md)) may be
published only after a fixed list of release conditions is met and the project owner has decided,
separately, to release that version. The gate is code, not a checklist:

- `make release-admission` runs `internal/tools/releaseadmission`. It reads the constants the node is
  compiled with (`internal/core/config`: protocol versions and the release version) and derives the
  session mode exactly as the node does.
- It reads `packaging/release-admission.json` and refuses — exit status 1, with the list of what is
  outstanding — unless every applicable condition has status `done` with evidence (only the exact recorded Tor
  measurement may be `deferred`, separately reported as UNVERIFIED) **and** `release_decision`
  names the owner's decision to release **this** version.
- A build whose protocol version is below the activation the manifest records is refused: turning the
  secure session off again is not a way around its conditions.
- `RELEASE_TAG` (the workflow passes the pushed tag) must equal the build's release version, and so
  must `release_decision.version`.
- Evidence of developer and expert work names the full 40-character commit it was checked on (owner
  decisions carry none). The final-candidate condition names the commit all checks ran on; it must
  stay reachable — an ancestor of the tagged commit, never rebased or force-pushed away. The gate
  compares the tree being released with it: only the manifest, `docs/release-notes/RELEASE-v<version>.md`
  and the test that pins the manifest may differ. Recording evidence and the decision after the
  checks therefore needs no re-run; any other change does. Evidence names the commit of the report,
  not the tag, for the same reason.
- The `crypto_review` evidence must name the same commit as `final_candidate_checks`.
  Both reports and their dispositions are checked during review.
- The comparison does not trust local git settings: global and system config, `GIT_*` variables,
  excludes files and replace refs are ignored; an index entry marked assume-unchanged or
  skip-worktree refuses; every untracked or ignored file counts as a change except the build caches
  `.gocache/` and `.gomodcache/` (an ignored `.go` file is still compiled); names are read
  NUL-separated.
- `docs/release-notes/RELEASE-v<version>.md` must exist as a regular file, not a link. The release
  job publishes exactly that file as the release body; there is no fallback to generated notes.
- It is fail-closed. A missing or unreadable manifest, invalid JSON, a repeated key or a key in
  another case, an unknown field, an unknown executor or status, a condition missing, repeated or
  unknown to the gate, a `done` condition without evidence, a final-candidate condition without a
  commit, a malformed release decision, a manifest written for another activation, a history that
  cannot be read — each refuses.
- The set of conditions lives in code (`internal/release/admission`); the manifest records their
  state. Removing a condition takes a code change, not a JSON edit.

Manifest fields:

| Field | Meaning |
|---|---|
| `schema` | format version, `2` |
| `activation_protocol_version` | protocol version at which the secure session activates; must match the build |
| `release_decision` | `null`, or `{"number": N, "date": "YYYY-MM-DD", "version": "MAJOR.MINOR.BUILD"}` — the owner's decision to release that version |
| `conditions[].id` | condition identifier known to the gate |
| `conditions[].condition` | what must be true |
| `conditions[].executor` | `owner`, `developer` or `external_expert` |
| `conditions[].check` | how it is verified |
| `conditions[].evidence` | `null`, or `{"report": "...", "commit": "<hex>" or null}` — what confirms it and the commit it was checked on |
| `conditions[].status` | `not_done`, `partial`, `done` or the strictly scoped `deferred`; only the exact recorded Tor deferral is exempted, never reported done |

### How the gate is wired

Every job of the release workflow lists `admission` in `needs` **directly**, so a refusal stops the
builds and the artifact uploads, not just the GitHub release. Tests in `internal/release/admission`
check, and fail on each known way around it:

- every job of the release workflow needs the gate, and has no job-level `if` (any condition can be
  written to run after a failed dependency);
- any job in **any** workflow that uploads artifacts, creates a release, pushes an image, calls a
  reusable workflow or may write with its token needs the gate too — a job with no `permissions`
  block anywhere runs with the repository default token and counts as writing;
- the gate job and its steps are checked against allow-lists of keys: the job has only `name`,
  `runs-on: ubuntu-latest`, `steps` and a literal `timeout-minutes`; its steps are exactly checkout
  (only `fetch-depth: 0` — no other ref, repository or path), setup-go (`go-version-file: go.mod`,
  optional literal `cache`) and `run: make release-admission RELEASE_TAG="${GITHUB_REF_NAME:?}"`
  compared whole. So no `if`, `continue-on-error`, `shell` (`"true {0}"` would skip the command),
  `working-directory`, `env`, `defaults`, `container` or write token, and no `env` or `defaults` at
  workflow level either;
- release runs only on pushes of `v*` tags. The publication job checks out that event's source
  with credential persistence disabled. It uses the triggering tag, passes `github.sha` as
  `target_commitish`, and publishes `body_path: docs/release-notes/RELEASE-${{ github.ref_name }}.md`;
- the archive verification step re-reads the remote tag immediately before handing off to
  publication and requires it to resolve to the checked commit. The tag ruleset also covers the
  interval between that check and publication;
- the signed Android targets depend on `release-admission`.

A test also pins the committed manifest to its current state, so opening the gate is a reviewed
change to the manifest and to that test together.

**Repository setting the gate relies on.** GitHub runs the workflow file of the tagged commit. A
`v*` tag pushed on an older commit — one from before the gate existed, or one whose workflow lost it
— would publish without being checked. Protect `v*` tags with a ruleset: creating, updating and
deleting them restricted to the owner, no force-update.

### Preparing each release

1. Set the build version, prepare bilingual notes and update the [manifest](../packaging/release-admission.json).
   Leave `release_decision` null until the owner approves this version.
2. On pull requests and pushes to `dev` or `master`, Checks validates the manifest against the build
   and reports remaining conditions. A draft can pass CI. The test reads the version and progress
   from the build and manifest, so changing them needs no edits to Go tests.
3. Attach evidence, verify the release builds and record the owner's decision.
   From a clean checkout with full history run `make release-admission RELEASE_TAG=vX.Y.Z`
   before tagging. Publication still requires the tag workflow's full admission check.

## Русский

### Что публикует выпуск

| Путь | Что публикует | Под гейтом |
|---|---|---|
| `.github/workflows/release.yml`, по тегу `v*` | бинарники всех платформ как артефакты workflow, затем GitHub-выпуск с ними | да, джоба `admission` |
| `make build-android-release`, `make build-android-aab` | APK и App Bundle, подписанные ключом выпуска, — для магазина | да, `release-admission` — пререквизит |
| `.github/workflows/ci.yml`, на pull request | ничего: только линтер, проверка уязвимостей и тесты | — |
| `Dockerfile`, `docker-compose.yaml` | ничего: образы собираются локально, ни один workflow их не публикует | — |

Ночных и автоматических выпусков из ветки нет.

**Вне гейта:** `make build-node-*`, `build-desktop-*`, `build-cli-*`, `build-all`, `build-android`,
`build-android-debug` и `install-desktop-linux` — сборки для разработки, гейт они не запускают. Ручная
выкладка локально собранного бинарника ничем в репозитории не покрыта; выпуск — это то, что
публикует release workflow.

### Гейт допуска выпуска

Сборку, в которой работает защищённая сессия (протокол v2, [session_v2.md](protocol/session_v2.md)),
можно опубликовать только после выполнения закреплённого списка условий выпуска и отдельного решения
владельца проекта о выпуске именно этой версии. Гейт — это код, а не чек-лист:

- `make release-admission` запускает `internal/tools/releaseadmission`. Он читает константы, с
  которыми собран узел (`internal/core/config`: версии протокола и версия выпуска), и выводит режим
  сессии так же, как узел.
- Он читает `packaging/release-admission.json` и отказывает — код выхода 1 и список невыполненного —
  если не все применимые условия имеют статус `done` с подтверждением (только точный записанный
  перенос замера Tor допускает `deferred`, отдельно выводимый как UNVERIFIED) **или** в `release_decision` нет
  решения владельца о выпуске **этой** версии.
- Сборка, у которой версия протокола ниже активации, записанной в манифесте, получает отказ: снова
  выключить защищённую сессию — не способ обойти её условия.
- `RELEASE_TAG` (workflow передаёт опубликованный тег) обязан совпадать с версией выпуска сборки, как и
  `release_decision.version`.
- Подтверждение работы разработчика и эксперта называет полный 40-символьный коммит, на котором она
  проверена (у решений владельца коммита нет). Условие о финальном кандидате называет коммит, на
  котором прошли все проверки; он обязан оставаться достижимым — предком коммита под тегом, без
  rebase и force-push. Гейт сравнивает с ним публикуемое дерево: отличаться могут только манифест,
  `docs/release-notes/RELEASE-v<версия>.md` и тест, закрепляющий манифест. Поэтому внесение
  подтверждений и решения после проверок перепрогона не требует, а любое другое изменение — требует.
  По той же причине подтверждение ссылается на коммит отчёта, а не на тег.
- Подтверждение `crypto_review` должно указывать тот же коммит, что и
  `final_candidate_checks`. Оба отчёта и решения по находкам сверяются при ревью.
- Сравнение не доверяет локальным настройкам git: глобальный и системный конфиг, переменные `GIT_*`,
  файлы исключений и replace-ссылки игнорируются; запись индекса с флагом assume-unchanged или
  skip-worktree — отказ; любой неотслеживаемый или игнорируемый файл считается изменением, кроме
  кешей сборки `.gocache/` и `.gomodcache/` (игнорируемый `.go`-файл всё равно компилируется); имена
  читаются через NUL.
- `docs/release-notes/RELEASE-v<версия>.md` обязан существовать как обычный файл, не ссылка. Джоба
  выпуска публикует ровно его как текст выпуска; запасного варианта со сгенерированным текстом нет.
- Отказ — по умолчанию. Отсутствующий или нечитаемый манифест, некорректный JSON, повторённый ключ
  или ключ в другом регистре, неизвестное поле, неизвестный исполнитель или статус, условие
  пропущенное, повторённое или неизвестное гейту, условие `done` без подтверждения, условие о
  финальном кандидате без коммита, некорректное решение о выпуске, манифест для другой активации,
  недоступная история — каждый случай даёт отказ.
- Набор условий задан в коде (`internal/release/admission`), манифест хранит их состояние. Убрать
  условие можно только правкой кода, а не JSON.

Поля манифеста:

| Поле | Значение |
|---|---|
| `schema` | версия формата, `2` |
| `activation_protocol_version` | версия протокола, с которой включается защищённая сессия; должна совпадать со сборкой |
| `release_decision` | `null` или `{"number": N, "date": "YYYY-MM-DD", "version": "MAJOR.MINOR.BUILD"}` — решение владельца о выпуске этой версии |
| `conditions[].id` | идентификатор условия, известный гейту |
| `conditions[].condition` | что должно быть выполнено |
| `conditions[].executor` | `owner`, `developer` или `external_expert` |
| `conditions[].check` | как это проверяется |
| `conditions[].evidence` | `null` или `{"report": "...", "commit": "<hex>" или null}` — чем подтверждено и на каком коммите проверено |
| `conditions[].status` | `not_done`, `partial`, `done` или строго ограниченный `deferred`; исключается только точный записанный перенос Tor, без отметки done |

### Как подключён гейт

Каждая джоба release workflow перечисляет `admission` в `needs` **напрямую**, поэтому отказ
останавливает сборки и загрузку артефактов, а не только GitHub-выпуск. Тесты
`internal/release/admission` проверяют это и падают на каждом известном способе обхода:

- каждая джоба release workflow зависит от гейта и не имеет условия `if` уровня джобы (любое условие
  можно написать так, чтобы джоба шла после упавшей зависимости);
- любая джоба **любого** workflow, которая загружает артефакты, создаёт выпуск, публикует образ,
  вызывает reusable workflow или может писать своим токеном, тоже зависит от гейта; джоба без блока
  `permissions` нигде работает с токеном репозитория по умолчанию и считается пишущей;
- джоба гейта и её шаги проверяются по белым спискам ключей: у джобы только `name`,
  `runs-on: ubuntu-latest`, `steps` и литеральный `timeout-minutes`; шаги — ровно checkout (только
  `fetch-depth: 0`, без другого ref, репозитория или пути), setup-go (`go-version-file: go.mod`,
  необязательный литеральный `cache`) и `run: make release-admission RELEASE_TAG="${GITHUB_REF_NAME:?}"`,
  сравниваемый целиком. То есть никаких `if`, `continue-on-error`, `shell` (`"true {0}"` пропустил бы
  команду), `working-directory`, `env`, `defaults`, `container` и токена на запись, а на уровне
  workflow — никаких `env` и `defaults`;
- выпуск запускается только при отправке тега `v*`. Джоба публикации читает исходники этого
  события с отключённым сохранением токена. Она использует тег события, передаёт `github.sha`
  как `target_commitish` и публикует `body_path: docs/release-notes/RELEASE-${{ github.ref_name }}.md`;
- перед передачей архивов на публикацию проверка повторно читает тег на сервере и сверяет
  его с проверенным коммитом. Ruleset защищает тег и в промежутке до публикации;
- подписанные Android-цели зависят от `release-admission`.

Ещё один тест закрепляет текущее состояние закоммиченного манифеста: открыть гейт можно только
проверяемой правкой манифеста вместе с этим тестом.

**Настройка репозитория, на которую опирается гейт.** GitHub выполняет файл workflow из коммита под
тегом. Тег `v*` на старом коммите — до появления гейта или там, где workflow его потерял, —
опубликует выпуск без проверки. Защитите теги `v*` ruleset-ом: создание, изменение и удаление —
только владелец, без force-update.

### Подготовка каждого выпуска

1. Установите версию сборки, подготовьте двуязычные заметки и обновите [манифест](../packaging/release-admission.json).
   До решения владельца оставьте `release_decision` равным `null`.
2. При каждом PR и push в `dev` или `master` задача Checks сверяет манифест со сборкой
   и показывает незакрытые условия. Черновик может пройти CI. Версия и статусы берутся
   из сборки и манифеста. При их смене править тесты Go не требуется.
3. Запишите результаты проверок, проверьте сборки и зафиксируйте решение владельца.
   До тега запустите `make release-admission RELEASE_TAG=vX.Y.Z` в чистой копии с полной историей.
   При публикации по тегу GitHub Actions повторяет полную проверку допуска.
