#!/bin/bash
# Called by make build-macos-protected. Sign both owners of the same App Group.
set -euo pipefail
: "${MACOS_TEAM_ID:?Set MACOS_TEAM_ID to the Apple Developer team identifier}"
: "${MACOS_SIGN_IDENTITY:?Set MACOS_SIGN_IDENTITY to a Developer ID Application certificate}"
[[ "$MACOS_TEAM_ID" =~ ^[A-Z0-9]{10}$ && "$MACOS_SIGN_IDENTITY" != "-" ]] || {
    echo 'Protected storage requires a valid Team ID and certificate.' >&2
    exit 2
}
arch=${MACOS_ARCH:-$(go env GOARCH)}
case "$arch" in arm64|amd64) ;; *) echo 'Expected arm64 or amd64' >&2; exit 2 ;; esac
out=$(mktemp -d "$DIST_DIR/protected-$arch.XXXXXXXX")
group="$MACOS_TEAM_ID.chat.corsa"
rights="$out/entitlements.plist"
cat > "$rights" <<PLIST
<plist version="1.0"><dict>
<key>com.apple.security.application-groups</key>
<array><string>$group</string></array>
</dict></plist>
PLIST
plutil -lint "$rights"
flag="-X github.com/piratecash/corsa/internal/core/appdata.macTeamID=$MACOS_TEAM_ID"
make "build-desktop-macos-$arch" "build-node-macos-$arch" \
    DIST_DIR="$out" APP_NAME=Corsa CGO_ENABLED=1 \
    GO_LDFLAGS="$GO_LDFLAGS $flag" GO_DESKTOP_LDFLAGS="$GO_DESKTOP_LDFLAGS $flag"
app="$out/Corsa-darwin-$arch.app"
node="$out/corsa-node-darwin-$arch"
plutil -insert LSMinimumSystemVersion -string 15.0 "$app/Contents/Info.plist"
sign() {
    local artifact=$1 identifier=$2
    codesign --force --options runtime --timestamp --identifier "$identifier" \
        --sign "$MACOS_SIGN_IDENTITY" --entitlements "$rights" "$artifact"
    codesign --verify --strict --verbose=2 "$artifact"
    codesign -dv "$artifact" 2>&1 | grep -Fx "TeamIdentifier=$MACOS_TEAM_ID"
    codesign -dv "$artifact" 2>&1 | grep -Fx "Identifier=$identifier"
    codesign --display --entitlements - --xml "$artifact" 2>/dev/null | grep -F "<string>$group</string>"
}
sign "$app" chat.corsa
sign "$node" chat.corsa.node
# The signed .app is the only supported launch context for Desktop.
printf 'Signed Corsa bundle and node ready for testing and notarization:\n%s\n%s\n' "$app" "$node"
