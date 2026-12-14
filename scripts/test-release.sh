#!/usr/bin/env bash
# Release runs overlaysim in a separate step with its own timeout.
set -euo pipefail

readonly module=github.com/piratecash/corsa
readonly overlaysim="$module/internal/overlaysim"
go_command=${GO:-go}

# A failed inventory must not turn partial stdout into a successful test run.
inventory=$("$go_command" list ./...) || exit "$?"
if [[ -z "$inventory" ]]; then
    echo 'release tests: empty package inventory' >&2
    exit 1
fi

packages=()
seen=()
overlaysim_count=0
while IFS= read -r package; do
    if [[ ! "$package" =~ ^github\.com/piratecash/corsa(/[A-Za-z0-9_.-]+)*$ ]] ||
       [[ "$package" == */. || "$package" == */.. || "$package" == */./* || "$package" == */../* ]]; then
        echo 'release tests: malformed package inventory' >&2
        exit 1
    fi
    if [[ "$package" == "$module/docs/refactoring" || "$package" == "$module/docs/refactoring/"* ]]; then
        echo 'release tests: local refactoring archives in inventory. Use a source-only checkout.' >&2
        exit 1
    fi
    for previous in "${seen[@]+"${seen[@]}"}"; do
        if [[ "$previous" == "$package" ]]; then
            echo 'release tests: duplicate package inventory' >&2
            exit 1
        fi
    done
    seen+=("$package")
    if [[ "$package" == "$overlaysim" ]]; then
        overlaysim_count=$((overlaysim_count + 1))
    else
        packages+=("$package")
    fi
done <<< "$inventory"

if [[ "$overlaysim_count" -ne 1 || "${#packages[@]}" -eq 0 ]]; then
    echo 'release tests: expected one overlaysim package and nonempty remaining scope' >&2
    exit 1
fi
printf 'Run separately in Release: %s\n' "$overlaysim" >&2
printf 'Release test scope: %d packages selected\n' "${#packages[@]}" >&2
printf 'Release test package: %s\n' "${packages[@]}" >&2
exec "$go_command" test -count=1 -timeout=15m "${packages[@]}"
