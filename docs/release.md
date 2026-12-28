# Releases / Выпуски

## Русский

Публикацию запускает отправка тега `vX.Y.Z` в GitHub. Тег означает решение выпустить указанную версию.

1. Обновите `ClientVersionMajor`, `ClientVersionMinor` и `ClientVersionBuild` в [config.go](../internal/core/config/config.go).
2. Подготовьте текст релиза на английском и русском в `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub покажет содержимое этого файла.
3. Выполните `make release-check RELEASE_TAG=vX.Y.Z` с номером выпуска. Команда сверяет тег с версией сборки, проверяет версии протокола и наличие непустого файла заметок. Без параметра она берёт версию из кода.
4. После успешных проверок на `master` отправьте тег для выбранного коммита.

[Release](../.github/workflows/release.yml) проверяет тег и заметки, запускает линтер и тесты, включая SQLite с CGO. Для `overlaysim` используется режим `-short`, который сохраняет проверку эталонного графа и пропускает длительные замеры. Затем собирает три архива для Linux amd64 и Windows amd64/arm64. Перед публикацией GitHub Release проверяет комплект архивов и их соответствие коммиту тега.

Сборки веток служат для проверки. Подписанные Android APK и AAB собираются отдельно через `make build-android-release` и `make build-android-aab`.

### Локальная сборка для iPhone

На Mac выполните `make export-ios IOS_BUILD_NUMBER=2`. Для следующей загрузки увеличьте номер сборки. [Инструкция для iOS](../packaging/ios/README.md) описывает подпись, проверку и локальный экспорт IPA. Загрузка в App Store Connect выполняется отдельно.

### Локальный выпуск macOS

GitHub Actions не собирает и не публикует macOS. На доверенном Mac с Xcode и Go из чистого рабочего дерева того же коммита, что и тег, выполните `make release-sign-macos RELEASE_TAG=vX.Y.Z`. Без параметра команда сверяет версию из кода с заметками. Указание тега проверяет номер версии, но не переключает Git на этот коммит.

Команда выбирает единственный действующий Developer ID Application из Связки ключей. При нескольких сертификатах задайте `MACOS_TEAM_ID` и `MACOS_SIGN_IDENTITY` (имя или отпечаток) локально. Закрытый ключ остаётся на Mac. Для каждой архитектуры подписываются Desktop и узел с [App Groups](design/macos-app-data-protection.md). Скрипт проверяет архитектуру и подписи, распаковывает оба архива и повторно проверяет подписи.

Команда `release-sign-macos` сохраняет подписанные архивы без нотариализации в `dist/macos-<версия>.<суффикс>/release/`. Для распространения используйте команду ниже. Обе команды оставляют публикацию на GitHub отдельным шагом.

#### Нотариализация через Apple

Один раз создайте [пароль приложения](https://support.apple.com/ru-ru/102654) для своего Apple Account. Подставьте адрес и Team ID команды Developer ID. Пароль вводите только в интерактивном запросе `notarytool`. При ошибке 401 проверьте аккаунт и создайте новый пароль приложения.

```sh
xcrun notarytool store-credentials corsa-notary --apple-id "YOUR_APPLE_ID" --team-id "YOUR_TEAM_ID"
```

Для каждого выпуска из корня проекта выполните одну команду. Если профиль уже создан под другим именем, добавьте `MACOS_NOTARY_PROFILE=имя` к команде.

```sh
make release-notarize-macos
```

Команда проверяет профиль в Связке ключей, собирает и подписывает обе архитектуры. Для каждой архитектуры она отправляет в [службу Apple](https://developer.apple.com/documentation/security/notarizing-macos-software-before-distribution) ZIP только с приложением и узлом и ждёт статуса `Accepted`. Билет прикрепляется к `.app`. После распаковки проверяются подписи и билет приложения. Для отдельного исполняемого файла узла проверка билета выполняется онлайн. При первом запуске узла может потребоваться интернет.

После успешной проверки обеих архитектур в `dist/macos-notarized-<версия>.<суффикс>/release/` появятся `corsa-darwin-arm64.tar.bz2`, `corsa-darwin-amd64.tar.bz2` и `SHA256SUMS`. В соседних каталогах `arm64/` и `amd64/` сохраняются ID заявки в `submission.json`, ответ `result.json` и, если доступен, журнал `notary-log.json`. При обрыве связи проверьте статус командой `xcrun notarytool info ID --keychain-profile corsa-notary`. Повторный запуск Make создаёт новые заявки. Распространяйте только содержимое `release/`.

## English

Pushing a `vX.Y.Z` tag to GitHub authorizes publication of that version.

1. Update `ClientVersionMajor`, `ClientVersionMinor` and `ClientVersionBuild` in [config.go](../internal/core/config/config.go).
2. Write the English and Russian release notes in `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub uses this file as the release body.
3. Run `make release-check RELEASE_TAG=vX.Y.Z` with the intended tag. It checks the tag against the build version, verifies protocol versions and requires a nonempty notes file. Omit the argument to use the version from the source.
4. Once checks pass on `master`, push the tag for the selected commit.

[Release](../.github/workflows/release.yml) checks the tag and notes, runs lint and tests including SQLite with CGO, and uses `-short` for `overlaysim` to check the reference graph while skipping long measurements. It then builds three archives for Linux amd64 and Windows amd64/arm64. It verifies the archive set against the tagged commit before publishing the GitHub release.

Branch builds are for validation only. Build signed Android packages separately with `make build-android-release` and `make build-android-aab`.

### Local iPhone builds

Run `make export-ios IOS_BUILD_NUMBER=2` on a Mac. Increment the build number for the next upload. The [iOS guide](../packaging/ios/README.md) covers signing, testing and local IPA export. Upload to App Store Connect separately.

### Local macOS releases

GitHub Actions skips macOS builds and uploads. On a trusted Mac with Xcode and Go, check out a clean copy of the tagged commit and run `make release-sign-macos RELEASE_TAG=vX.Y.Z`. The tag argument checks the version string only. It does not check out the tag. Omit it to validate the version from the source against the release notes.

The command selects the sole valid Developer ID Application identity in Keychain. If there are multiple identities, set `MACOS_TEAM_ID` and `MACOS_SIGN_IDENTITY` (name or fingerprint) locally. The private key stays on the Mac. The script checks the architecture, signs Desktop and the node with [App Groups](design/macos-app-data-protection.md), and verifies signatures before and after unpacking each archive.

`release-sign-macos` stores signed packages without notarization under `dist/macos-<version>.<suffix>/release/`. For distribution, use the command below. Both commands leave publishing to GitHub as a separate step.

#### Apple notarization

Once per Mac, create an [app-specific password](https://support.apple.com/en-us/102654) for your Apple Account. Substitute your account address and Developer ID team. Enter the password only at the interactive prompt. For HTTP 401, check the account and generate a fresh app-specific password.

```sh
xcrun notarytool store-credentials corsa-notary --apple-id "YOUR_APPLE_ID" --team-id "YOUR_TEAM_ID"
```

For each release, run the following command at the repository root. Append `MACOS_NOTARY_PROFILE=name` if you already use another Keychain profile.

```sh
make release-notarize-macos
```

This checks the Keychain profile, builds and signs each architecture, submits a ZIP containing only the app and node to [Apple](https://developer.apple.com/documentation/security/notarizing-macos-software-before-distribution), waits for `Accepted` and staples the app ticket. It verifies both signatures and the stapled ticket after unpacking. The standalone node requires an online ticket check and may need internet access on first launch.

Once both architectures pass, distribute only `corsa-darwin-arm64.tar.bz2`, `corsa-darwin-amd64.tar.bz2` and `SHA256SUMS` from `dist/macos-notarized-<version>.<suffix>/release/`. The adjacent `arm64/` and `amd64/` directories retain the submission ID in `submission.json`, the result in `result.json` and Apple's `notary-log.json` when available. If interrupted, check status using `xcrun notarytool info ID --keychain-profile corsa-notary`. Rerunning Make creates new submissions.
