# Releases / Выпуски

## Русский

Публикацию запускает отправка тега `vX.Y.Z` в GitHub. Тег означает решение выпустить указанную версию.

1. Обновите `ClientVersionMajor`, `ClientVersionMinor` и `ClientVersionBuild` в [config.go](../internal/core/config/config.go).
2. Подготовьте текст релиза на английском и русском в `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub покажет содержимое этого файла.
3. Выполните `make release-check RELEASE_TAG=vX.Y.Z` с номером выпуска. Команда сверяет тег с версией сборки, проверяет версии протокола и наличие непустого файла заметок. Без параметра она берёт версию из кода.
4. После успешных проверок на `master` отправьте тег для выбранного коммита.

[Release](../.github/workflows/release.yml) проверяет тег и заметки, запускает линтер и тесты, включая SQLite с CGO. Для `overlaysim` используется режим `-short`, который сохраняет проверку эталонного графа и пропускает длительные замеры. Затем собирает три архива для Linux amd64 и Windows amd64/arm64. Перед публикацией GitHub Release проверяет комплект архивов и их соответствие коммиту тега.

Сборки веток служат для проверки. Подписанные Android APK и AAB собираются отдельно через `make build-android-release` и `make build-android-aab`.

### Локальный выпуск macOS

GitHub Actions не собирает и не публикует macOS. На доверенном Mac с Xcode и Go из чистого рабочего дерева того же коммита, что и тег, выполните `make release-sign-macos RELEASE_TAG=vX.Y.Z`. Без параметра команда сверяет версию из кода с заметками. Указание тега проверяет номер версии, но не переключает Git на этот коммит.

Команда выбирает единственный действующий Developer ID Application из Связки ключей. При нескольких сертификатах задайте `MACOS_TEAM_ID` и `MACOS_SIGN_IDENTITY` (имя или отпечаток) локально. Закрытый ключ остаётся на Mac. Для каждой архитектуры подписываются Desktop и узел с [App Groups](design/macos-app-data-protection.md). Скрипт проверяет архитектуру и подписи, распаковывает оба архива и повторно проверяет подписи.

В каталоге `dist/macos-<версия>.<суффикс>/release/` будут `corsa-darwin-arm64.tar.bz2`, `corsa-darwin-amd64.tar.bz2` и `SHA256SUMS`. Нотариализация и добавление файлов к GitHub Release выполняются отдельно. После любых изменений архивов пересчитайте контрольные суммы.

## English

Pushing a `vX.Y.Z` tag to GitHub authorizes publication of that version.

1. Update `ClientVersionMajor`, `ClientVersionMinor` and `ClientVersionBuild` in [config.go](../internal/core/config/config.go).
2. Write the English and Russian release notes in `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub uses this file as the release body.
3. Run `make release-check RELEASE_TAG=vX.Y.Z` with the intended tag. It checks the tag against the build version, verifies protocol versions and requires a nonempty notes file. Omit the argument to use the version from the source.
4. Once checks pass on `master`, push the tag for the selected commit.

[Release](../.github/workflows/release.yml) checks the tag and notes, runs lint and tests including SQLite with CGO, and uses `-short` for `overlaysim` to check the reference graph while skipping long measurements. It then builds three archives for Linux amd64 and Windows amd64/arm64. It verifies the archive set against the tagged commit before publishing the GitHub release.

Branch builds are for validation only. Build signed Android packages separately with `make build-android-release` and `make build-android-aab`.

### Local macOS releases

GitHub Actions skips macOS builds and uploads. On a trusted Mac with Xcode and Go, check out a clean copy of the tagged commit and run `make release-sign-macos RELEASE_TAG=vX.Y.Z`. The tag argument checks the version string only. It does not check out the tag. Omit it to validate the version from the source against the release notes.

The command selects the sole valid Developer ID Application identity in Keychain. If there are multiple identities, set `MACOS_TEAM_ID` and `MACOS_SIGN_IDENTITY` (name or fingerprint) locally. The private key stays on the Mac. The script checks the architecture, signs Desktop and the node with [App Groups](design/macos-app-data-protection.md), and verifies signatures before and after unpacking each archive.

Find `corsa-darwin-arm64.tar.bz2`, `corsa-darwin-amd64.tar.bz2` and `SHA256SUMS` under `dist/macos-<version>.<suffix>/release/`. Notarization and attaching files to the GitHub release are separate steps. Recompute checksums if the archives change.
