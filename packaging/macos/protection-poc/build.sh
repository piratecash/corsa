#!/bin/bash
# Build a disposable app. Never sign the release artifact or modify a real profile.
set -euo pipefail
cd "$(dirname "$0")/../../.."
mode=${1:-}
version=${2:-1}
[[ "$version" =~ ^[1-9][0-9]*$ ]] || exit 2
case "$mode" in
    sandbox)
        identity=${SIGN_IDENTITY:--}
        rights='<key>com.apple.security.app-sandbox</key><true/>'
        minimum=14.0
        ;;
    group)
        identity=${SIGN_IDENTITY:?Set SIGN_IDENTITY to a valid signing certificate}
        [[ "$identity" != "-" && "${TEAM_ID:-}" =~ ^[A-Z0-9]{10}$ ]] || {
            echo "A real signing identity and ten-character TEAM_ID are required" >&2
            exit 2
        }
        rights="<key>com.apple.security.application-groups</key><array><string>$TEAM_ID.chat.corsa.probe</string></array>"
        minimum=15.0
        ;;
    *) echo "usage: $0 sandbox|group [build number]" >&2; exit 2 ;;
esac
mkdir -p dist
out=$(mktemp -d "$PWD/dist/protection-poc.XXXXXXXX")
app="$out/CorsaProbe.app"
mkdir -p "$app/Contents/MacOS"
cat > "$app/Contents/Info.plist" <<PLIST
<plist version="1.0"><dict>
<key>CFBundleExecutable</key><string>CorsaProbe</string>
<key>CFBundleIdentifier</key><string>chat.corsa.probe.$mode</string>
<key>CFBundleName</key><string>CorsaProbe</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleVersion</key><string>$version</string>
<key>CFBundleShortVersionString</key><string>1.$version</string>
<key>LSMinimumSystemVersion</key><string>$minimum</string>
<key>LSUIElement</key><true/>
</dict></plist>
PLIST
echo "<plist version=\"1.0\"><dict>$rights</dict></plist>" > "$out/rights.plist"
plutil -lint "$app/Contents/Info.plist" "$out/rights.plist" >&2
export GOCACHE=${GOCACHE:-"$PWD/.gocache"} GOMODCACHE=${GOMODCACHE:-"$PWD/.gomodcache"}
CGO_ENABLED=1 go build -trimpath -o "$app/Contents/MacOS/CorsaProbe" ./packaging/macos/protection-poc
codesign --force --sign "$identity" --options runtime --entitlements "$out/rights.plist" "$app"
codesign --verify --strict --verbose=2 "$app"
if [[ "$mode" == group ]]; then
    codesign -dv "$app" 2>&1 | grep -Fx "TeamIdentifier=$TEAM_ID" >&2
fi
echo "$app"
