#!/usr/bin/env bash
# Bootstrap a separate checkout for the native-table benchmark with local PALF.
# Configure the local-PALF observer after this step, without build.sh --init.
# Host prerequisites are those of deps/init/dep_create.sh (wget, rpm2cpio, cpio).
set -euo pipefail

root=$(cd "$(dirname "$0")/../../.." && pwd)
profile="$root/build_local_palf_deps"
deps="$root/deps/3rd"

render_manifest() {
  # The local backend uses the in-tree PALF. Paimon's separate external-table
  # plug-in is loaded at runtime and is unnecessary for native table scans.
  sed -e '/^libpalf-.* target=libpalf$/d' \
      -e '/^devdeps-paimon-cpp-.*\.rpm$/d' \
      -e 's|^repo=http://mirrors.aliyun.com/|repo=https://mirrors.aliyun.com/|' "$1"
}

if [[ $# == 2 && $1 == --print-manifest && $2 =~ ^(el[789]|al8)\.(x86_64|aarch64)$ ]]; then
  render_manifest "$root/deps/init/oceanbase.$2.deps"
  exit
elif [[ $# != 0 ]]; then
  echo "Usage: $0 [--print-manifest el9.x86_64]" >&2
  exit 2
fi

mkdir -p "$profile/init"
exec 9>"$profile/bootstrap.lock"
flock 9

if [[ -e "$deps" || -L "$deps" ]] && [[ $(readlink "$deps") != "$profile/3rd" ]]; then
  echo "This checkout already has another deps/3rd. Run in a separate checkout." >&2
  exit 1
fi

for manifest in "$root"/deps/init/oceanbase.*.deps; do
  render_manifest "$manifest" > "$profile/init/${manifest##*/}"
done

# dep_create.sh chooses the host manifest and hashes its contents for both the
# workspace and shared cache. Its invocation path sets the extraction directory.
ln -sfn "$root/deps/init/dep_create.sh" "$profile/init/dep_create.sh"
(cd "$profile/init" && bash ./dep_create.sh)
if [[ ! -L "$deps" ]]; then
  ln -s "$profile/3rd" "$deps"
fi
