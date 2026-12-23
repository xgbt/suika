#!/usr/bin/env bash
# 在本机构建 macOS 双架构安装包，并上传到当前 tag 的 GitHub Release。
# 用法：切到已推送的发布 tag 后执行 make release-macos。
set -euo pipefail
cd "$(dirname "$0")/.."

if ! tag=$(git describe --tags --exact-match 2>/dev/null); then
  echo "当前提交没有 tag，请先切到要发布的 tag" >&2
  exit 1
fi
if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
  echo "工作区有未提交的修改，请先清理后再构建" >&2
  exit 1
fi
if ! git ls-remote --exit-code --tags origin "refs/tags/$tag" >/dev/null; then
  echo "tag $tag 尚未推送到 origin" >&2
  exit 1
fi

version=${tag#v}
[[ $version == [0-9]*.* ]] || version="0.0.0+$version"

VERSION=$tag bash build/package.sh darwin amd64 arm64

# 本地先于 workflow 执行时创建 Release，后执行时直接上传。
if ! gh release view "$tag" >/dev/null 2>&1; then
  gh release create "$tag" --verify-tag --generate-notes \
    || gh release view "$tag" >/dev/null 2>&1
fi
gh release upload "$tag" \
  "bin/desktop/suika-$version-darwin-amd64.dmg" \
  "bin/desktop/suika-$version-darwin-arm64.dmg" \
  --clobber
