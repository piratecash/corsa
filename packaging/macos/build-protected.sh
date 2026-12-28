#!/bin/bash
# Local use only. The private key stays in the Mac's Keychain.
set -euo pipefail
if [[ -n "${GITHUB_ACTIONS:-}" || "$(uname -s)" != Darwin ]]; then
    echo 'Build and sign macOS packages on a local Mac.' >&2
    exit 2
fi

# Auto-select only an unambiguous Developer ID Application identity.
if [[ -z "${MACOS_TEAM_ID:-}" && -z "${MACOS_SIGN_IDENTITY:-}" ]]; then
    identities=$(security find-identity -v -p codesigning |
        sed -En 's/^[[:space:]]*[0-9]+\) ([0-9a-fA-F]{40}) "Developer ID Application: .* \(([A-Z0-9]{10})\)"[[:space:]]*$/\1 \2/p')
    if [[ -z "$identities" || "$identities" == *$'\n'* ]]; then
        echo 'Expected one Developer ID Application identity. Set MACOS_TEAM_ID and MACOS_SIGN_IDENTITY explicitly.' >&2
        exit 2
    fi
    read -r MACOS_SIGN_IDENTITY MACOS_TEAM_ID <<< "$identities"
fi
: "${MACOS_TEAM_ID:?Set MACOS_TEAM_ID to the Apple Developer team identifier}"
: "${MACOS_SIGN_IDENTITY:?Set MACOS_SIGN_IDENTITY to a Developer ID Application certificate}"
[[ "$MACOS_TEAM_ID" =~ ^[A-Z0-9]{10}$ && "$MACOS_SIGN_IDENTITY" != "-" ]] || {
    echo 'Protected storage requires a valid Team ID and certificate.' >&2
    exit 2
}

group="$MACOS_TEAM_ID.chat.corsa"
flag="-X github.com/piratecash/corsa/internal/core/appdata.macTeamID=$MACOS_TEAM_ID"
verify() {
    local artifact=$1 identifier=$2
    local requirement="anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists"
    requirement+=" and certificate leaf[subject.OU] = \"$MACOS_TEAM_ID\" and identifier \"$identifier\""
    requirement+=" and entitlement[\"com.apple.security.application-groups\"] = \"$group\""
    codesign --verify --strict --verbose=2 -R="$requirement" "$artifact"
}

sign() {
    local artifact=$1 identifier=$2 rights=$3
    codesign --force --options runtime --timestamp --identifier "$identifier" \
        --sign "$MACOS_SIGN_IDENTITY" --entitlements "$rights" "$artifact"
    verify "$artifact" "$identifier"
}

build() {
    local arch=$1 out=$2
    local rights="$out/entitlements.plist" app="$out/Corsa-darwin-$arch.app" node="$out/corsa-node-darwin-$arch"
    local cpu=arm64
    if [[ "$arch" == amd64 ]]; then cpu=x86_64; fi
    mkdir -p "$out"
    cat > "$rights" <<PLIST
<plist version="1.0"><dict>
<key>com.apple.security.application-groups</key>
<array><string>$group</string></array>
</dict></plist>
PLIST
    plutil -lint "$rights"
    make "build-desktop-macos-$arch" "build-node-macos-$arch" \
        DIST_DIR="$out" APP_NAME=Corsa CGO_ENABLED=1 \
        GO_LDFLAGS="$GO_LDFLAGS $flag" GO_DESKTOP_LDFLAGS="$GO_DESKTOP_LDFLAGS $flag"
    [[ "$(lipo -archs "$app/Contents/MacOS/Corsa")" == "$cpu" && "$(lipo -archs "$node")" == "$cpu" ]] || {
        echo "Unexpected architecture for $arch" >&2
        exit 1
    }
    plutil -insert LSMinimumSystemVersion -string 15.0 "$app/Contents/Info.plist"
    [[ "$(plutil -extract CFBundleShortVersionString raw "$app/Contents/Info.plist")" == "$CORSA_VERSION" &&
       "$(plutil -extract CFBundleVersion raw "$app/Contents/Info.plist")" == "$CORSA_BUILD" ]] || {
        echo "Unexpected macOS bundle version for $arch" >&2
        exit 1
    }
    sign "$app" chat.corsa "$rights"
    sign "$node" chat.corsa.node "$rights"
    printf 'Signed Corsa bundle and node:\n%s\n%s\n' "$app" "$node"
}

if [[ "${1:-}" == --release ]]; then
    # Keep incomplete packages out of the final directory. Never include a
    # standalone unsigned Desktop, intermediate files or a Keychain export.
    work=$(mktemp -d "$DIST_DIR/macos-$CORSA_VERSION.XXXXXXXX")
    mkdir "$work/packages"
    for arch in arm64 amd64; do
        build "$arch" "$work/$arch"
        archive="$work/packages/corsa-darwin-$arch.tar.bz2"
        COPYFILE_DISABLE=1 tar -cjf "$archive" -C "$work/$arch" "Corsa-darwin-$arch.app" "corsa-node-darwin-$arch"
        check="$work/$arch/unpacked"
        mkdir "$check"
        tar -xjf "$archive" -C "$check"
        verify "$check/Corsa-darwin-$arch.app" chat.corsa
        verify "$check/corsa-node-darwin-$arch" chat.corsa.node
    done
    (cd "$work/packages" && shasum -a 256 corsa-darwin-*.tar.bz2 > SHA256SUMS)
    mv "$work/packages" "$work/release"
    printf 'Verified local packages (not notarized or published): %s/release\n' "$work"
else
    arch=${MACOS_ARCH:-$(go env GOARCH)}
    case "$arch" in arm64|amd64) ;; *) echo 'Expected arm64 or amd64' >&2; exit 2 ;; esac
    build "$arch" "$(mktemp -d "$DIST_DIR/protected-$arch.XXXXXXXX")"
fi
