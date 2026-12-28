#!/bin/sh
set -eu
cd "$SRCROOT/../.."
export PATH="/usr/local/go/bin:/opt/homebrew/bin:/opt/local/bin:$PATH"
export GOCACHE="${GOCACHE:-$PWD/.gocache}" GOMODCACHE="${GOMODCACHE:-$PWD/.gomodcache}"
export GOOS=ios GOARCH=arm64 CGO_ENABLED=1
mkdir -p "$DERIVED_FILE_DIR"
set --
case "$PLATFORM_NAME" in
  iphoneos) triple="arm64-apple-ios${IPHONEOS_DEPLOYMENT_TARGET}" ;;
  iphonesimulator)
    triple="arm64-apple-ios${IPHONEOS_DEPLOYMENT_TARGET}-simulator"
    # Gio shader v1.0.9 assumes every arm64 target is a physical device.
    # Select its bundled simulator Metal libraries in a private module copy.
    # Leave go.mod, the module cache and the device build untouched.
    shader=$(go list -m -f '{{.Dir}}' gioui.org/shader)
    test -n "$shader" || { go mod download gioui.org/shader; shader=$(go list -m -f '{{.Dir}}' gioui.org/shader); }
    localshader="$DERIVED_FILE_DIR/shader"
    mkdir -p "$localshader"
    cp -R "$shader/." "$localshader/"
    chmod -R u+w "$localshader"
    for src in "$localshader/gio/shaders.go" "$localshader/piet/shaders.go"; do
      grep -q 'runtime.GOARCH == "amd64"' "$src" || { echo "Recheck Gio simulator shader selection" >&2; exit 1; }
      sed -i '' 's/runtime.GOARCH == "amd64"/true/g' "$src"
    done
    mod="$DERIVED_FILE_DIR/simulator.mod"
    cp go.mod "$mod"
    cp go.sum "$DERIVED_FILE_DIR/simulator.sum"
    go mod edit -modfile="$mod" -replace="gioui.org/shader=$localshader"
    set -- -modfile="$mod" ;;
  *) echo "Unsupported iOS platform: $PLATFORM_NAME" >&2; exit 1 ;;
esac
export CC="$(xcrun --sdk "$PLATFORM_NAME" --find clang)" CXX="$(xcrun --sdk "$PLATFORM_NAME" --find clang++)"
export CGO_CFLAGS="-target $triple -isysroot $SDKROOT"
export CGO_CXXFLAGS="$CGO_CFLAGS" CGO_LDFLAGS="$CGO_CFLAGS"
export CLANG_MODULE_CACHE_PATH="$PROJECT_TEMP_DIR/GoModuleCache"
go build "$@" -trimpath -buildmode=c-archive \
  -ldflags="-X gioui.org/app.ID=$PRODUCT_BUNDLE_IDENTIFIER -X gioui.org/app/internal/log.appID=$PRODUCT_BUNDLE_IDENTIFIER" \
  -o "$DERIVED_FILE_DIR/libCorsa.a" ./cmd/corsa-ios
