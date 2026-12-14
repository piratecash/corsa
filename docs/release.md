# Releases / Выпуски

## Русский

Публикацию запускает отправка тега `vX.Y.Z` в GitHub. Тег означает решение выпустить указанную версию.

1. Обновите `ClientVersionMajor`, `ClientVersionMinor` и `ClientVersionBuild` в [config.go](../internal/core/config/config.go).
2. Подготовьте текст релиза на английском и русском в `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub покажет содержимое этого файла.
3. Выполните `make release-check RELEASE_TAG=vX.Y.Z` с номером выпуска. Команда сверяет тег с версией сборки, проверяет версии протокола и наличие непустого файла заметок. Без параметра она берёт версию из кода.
4. После успешных проверок на `master` отправьте тег для выбранного коммита.

[Release](../.github/workflows/release.yml) проверяет тег и заметки, запускает линтер и тесты, включая SQLite с CGO. Для `overlaysim` используется режим `-short`, который сохраняет проверку эталонного графа и пропускает длительные замеры. Затем собирает пять архивов для Linux amd64, macOS arm64/amd64 и Windows amd64/arm64. Перед публикацией GitHub Release проверяет комплект архивов и их соответствие коммиту тега.

Сборки веток служат для проверки. Подписанные Android APK и AAB собираются отдельно через `make build-android-release` и `make build-android-aab`.

## English

Pushing a `vX.Y.Z` tag to GitHub authorizes publication of that version.

1. Update `ClientVersionMajor`, `ClientVersionMinor` and `ClientVersionBuild` in [config.go](../internal/core/config/config.go).
2. Write the English and Russian release notes in `docs/release-notes/RELEASE-vX.Y.Z.md`. GitHub uses this file as the release body.
3. Run `make release-check RELEASE_TAG=vX.Y.Z` with the intended tag. It checks the tag against the build version, verifies protocol versions and requires a nonempty notes file. Omit the argument to use the version from the source.
4. Once checks pass on `master`, push the tag for the selected commit.

[Release](../.github/workflows/release.yml) checks the tag and notes, runs lint and tests including SQLite with CGO, and uses `-short` for `overlaysim` to check the reference graph while skipping long measurements. It then builds five archives for Linux amd64, macOS arm64/amd64 and Windows amd64/arm64. It verifies the archive set against the tagged commit before publishing the GitHub release.

Branch builds are for validation only. Build signed Android packages separately with `make build-android-release` and `make build-android-aab`.
