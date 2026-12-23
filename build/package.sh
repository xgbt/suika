#!/usr/bin/env bash
# 打包桌面应用到 bin/desktop/。用法：build/package.sh <darwin|linux|windows> <amd64|arm64>...
# darwin、linux 依赖 cgo，须在对应系统上执行，linux 只能打本机架构；windows 可交叉编译。
set -euo pipefail
cd "$(dirname "$0")/.."

os=$1
shift
version=${VERSION:-$(git describe --tags --always)}
version=${version#v}
# 无 tag 时得到的是提交哈希，可能以数字开头。
[[ $version == [0-9]*.* ]] || version="0.0.0+$version"
out=$PWD/bin/desktop
icon=web/public/appicon.png
stage=$(mktemp -d)
trap 'rm -rf "$stage" cmd/suika/rsrc_windows_*.syso' EXIT

if [[ ${SKIP_WEB:-} != 1 ]]; then
  (cd web && npm ci && npm run build)
fi
mkdir -p "$out"

# build <arch> <output> [ldflags]
build() {
  GOOS=$os GOARCH=$1 go build -mod=mod -trimpath -tags desktop,production \
    -ldflags "-s -w -X main.Version=v$version ${3:-}" -o "$2" ./cmd/suika
}

for arch in "$@"; do
  name=suika-$version-$os-$arch
  dir=$stage/$arch
  mkdir -p "$dir"
  case $os in
  darwin)
    app=$dir/Suika.app
    iconset=$stage/$arch.iconset
    mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources" "$iconset"
    CGO_ENABLED=1 CGO_CFLAGS="-O2 -mmacosx-version-min=13.0" CGO_LDFLAGS="-mmacosx-version-min=13.0" \
      build "$arch" "$app/Contents/MacOS/suika"
    for size in 16 32 128 256 512; do
      sips -z $size $size "$icon" --out "$iconset/icon_${size}x$size.png" >/dev/null
      sips -z $((size * 2)) $((size * 2)) "$icon" --out "$iconset/icon_${size}x$size@2x.png" >/dev/null
    done
    iconutil -c icns -o "$app/Contents/Resources/icon.icns" "$iconset"
    cat >"$app/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>Suika</string>
  <key>CFBundleIdentifier</key><string>io.github.xgbt.suika</string>
  <key>CFBundleExecutable</key><string>suika</string>
  <key>CFBundleIconFile</key><string>icon</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>$version</string>
  <key>CFBundleVersion</key><string>$version</string>
  <key>LSMinimumSystemVersion</key><string>13.0</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSAppTransportSecurity</key>
  <dict><key>NSAllowsLocalNetworking</key><true/></dict>
</dict>
</plist>
EOF
    # 无开发者证书，仅做本地签名。
    codesign --force --sign - "$app"
    ln -s /Applications "$dir/Applications"
    hdiutil create -quiet -volname Suika -srcfolder "$dir" -ov -format UDZO "$out/$name.dmg"
    ;;
  windows)
    go run github.com/tc-hib/go-winres@v0.3.3 simply --arch "$arch" --icon "$icon" --manifest gui \
      --product-name Suika --file-description Suika --out cmd/suika/rsrc
    CGO_ENABLED=0 build "$arch" "$dir/Suika.exe" -H=windowsgui
    rm -f "$out/$name.zip"
    (cd "$dir" && zip -q "$out/$name.zip" Suika.exe)
    ;;
  linux)
    CGO_ENABLED=1 build "$arch" "$dir/suika"
    tar -czf "$out/$name.tar.gz" -C "$dir" suika
    pkg=$dir/deb
    install -Dm755 "$dir/suika" "$pkg/usr/bin/suika"
    install -Dm644 "$icon" "$pkg/usr/share/pixmaps/suika.png"
    for f in build/icons/hicolor/*x*/apps/suika.png; do
      size=$(basename "$(dirname "$(dirname "$f")")")
      install -Dm644 "$f" "$pkg/usr/share/icons/hicolor/$size/apps/suika.png"
    done
    mkdir -p "$pkg/DEBIAN" "$pkg/usr/share/applications"
    cat >"$pkg/usr/share/applications/suika.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=Suika
Exec=suika
Icon=suika
Categories=AudioVideo;
EOF
    cat >"$pkg/DEBIAN/control" <<EOF
Package: suika
Version: $version
Architecture: $arch
Maintainer: xgbt
Depends: libgtk-4-1, libwebkitgtk-6.0-4, xdg-utils
Recommends: gstreamer1.0-plugins-good, gstreamer1.0-libav
Description: Bilibili live room recorder
EOF
    dpkg-deb --root-owner-group --build "$pkg" "$out/$name.deb" >/dev/null
    ;;
  *)
    echo "unsupported os: $os" >&2
    exit 1
    ;;
  esac
done
ls -lh "$out"
