#!/bin/bash
# Offline macOS integration test. Use real plutil, ZIP and tar, with synthetic
# builds and local stand-ins for every signing and Apple service operation.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "$(uname -s)" == Darwin ]] || { echo "Requires macOS plutil" >&2; exit 1; }
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
export MACOS_TEAM_ID=TEST123456 MACOS_SIGN_IDENTITY=test MACOS_NOTARY_PROFILE=test-profile
export GO_LDFLAGS="" GO_DESKTOP_LDFLAGS="" CORSA_VERSION=2.5.71 CORSA_BUILD=71
unset GITHUB_ACTIONS

make() {
    local out=${3#DIST_DIR=} arch=${1##*-}
    local contents="$out/Corsa-darwin-$arch.app/Contents"
    mkdir -p "$contents/MacOS"
    sed -e 's/@CORSA_VERSION@/2.5.71/g' -e 's/@CORSA_BUILD@/71/g' packaging/macos/Info.plist > "$contents/Info.plist"
    echo desktop > "$contents/MacOS/Corsa"
    echo node > "$out/corsa-node-darwin-$arch"
    echo private > "$out/unsigned-build"
}

lipo() {
    case "$2" in
        *darwin-arm64*) echo arm64 ;;
        *darwin-amd64*) echo x86_64 ;;
        *) exit 1 ;;
    esac
}

codesign() {
    if [[ "$*" == *--check-notarization* ]]; then
        [[ "$*" == *unpacked/corsa-node-* && "$scenario" != node-failure ]]
    fi
}

xcrun() {
    if [[ "$1" == notarytool ]]; then
        [[ "$*" == *"--keychain-profile test-profile"* ]]
    fi
    case "$1 $2" in
        '--find stapler') ;;
        'notarytool history') [[ "$scenario" != credentials ]] ;;
        'notarytool submit')
            local name=${3##*/}
            local arch=${name%.zip}
            arch=${arch##*-}
            [[ "$(unzip -Z1 "$3" | cut -d/ -f1 | sort -u)" == "$(printf 'Corsa-darwin-%s.app\ncorsa-node-darwin-%s' "$arch" "$arch")" ]]
            printf '{"id":"%s"}\n' "$arch"
            ;;
        'notarytool wait')
            if [[ "$scenario" == rejected && "$3" == amd64 ]]; then
                echo '{"status":"Invalid"}'
            elif [[ "$scenario" == unavailable ]]; then
                return 1
            else
                echo '{"status":"Accepted"}'
            fi
            ;;
        'notarytool log') echo '{}' > "$4" ;;
        'stapler staple') echo ticket > "$3/Contents/CodeResources" ;;
        'stapler validate') [[ "$3" == */unpacked/*.app && -f "$3/Contents/CodeResources" && "$scenario" != bad-ticket ]] ;;
        *) echo "Unexpected command: xcrun $*" >&2; exit 1 ;;
    esac
}

for scenario in success credentials rejected unavailable bad-ticket node-failure github signed-only; do
    DIST_DIR="$root/$scenario"
    mkdir "$DIST_DIR"
    mode=--notarize
    if [[ "$scenario" == signed-only ]]; then mode=--release; fi
    # Keep errexit enabled in the script under test, including inside functions.
    set +e
    (
        if [[ "$scenario" == github ]]; then GITHUB_ACTIONS=true; fi
        source packaging/macos/build-protected.sh "$mode"
    ) > "$DIST_DIR/output" 2>&1
    result=$?
    set -e
    if [[ "$scenario" == success || "$scenario" == signed-only ]]; then
        [[ "$result" == 0 ]] || { cat "$DIST_DIR/output"; exit 1; }
        (cd "$DIST_DIR"/macos-*/release && shasum -a 256 -c SHA256SUMS && [[ $(wc -l < SHA256SUMS) -eq 2 ]])
        if [[ "$scenario" == success ]]; then
            for cpu in arm64 amd64; do
                test -f "$DIST_DIR"/macos-notarized-*/"$cpu"/notary-log.json
            done
        else
            [[ -z "$(find "$DIST_DIR" -name submission.json)" ]]
        fi
    else
        [[ "$result" != 0 && -z "$(find "$DIST_DIR" -name release)" ]]
        case "$scenario" in
            credentials|github) [[ -z "$(find "$DIST_DIR" -name '*.app')" ]] ;;
            rejected) test -f "$DIST_DIR"/macos-notarized-*/amd64/notary-log.json ;;
        esac
    fi
    echo "$scenario OK"
done
