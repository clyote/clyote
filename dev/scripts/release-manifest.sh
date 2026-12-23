#!/usr/bin/env bash
# The digest list of the artifacts of a release run, in `sha256sum` form, with paths relative to the
# directory that holds one subdirectory per artifact.
#
#   dev/scripts/release-manifest.sh write <dir> <list>   write the list of every file of the artifacts
#   dev/scripts/release-manifest.sh check <dir> <list>   every listed file has its digest, and the
#                                                        artifacts hold no file the list does not name
set -euo pipefail

if [[ $# -ne 3 || ($1 != write && $1 != check) ]]; then
  echo "usage: release-manifest.sh write|check <directory> <list>" >&2
  exit 2
fi
action=$1
directory=$2
list=$3

# The files of the artifacts a release publishes, and nothing else under the directory.
artifact_files() {
  (
    cd "$directory"
    shopt -s nullglob
    roots=(release-packages-* release-images-* binary-size-* memory-gate)
    find "${roots[@]}" -type f | LC_ALL=C sort
  )
}

files=$(artifact_files)
[[ -n $files ]] || { echo "release-manifest: no artifact file under $directory" >&2; exit 1; }

if [[ $action == write ]]; then
  while IFS= read -r file; do
    (cd "$directory" && sha256sum -- "$file")
  done <<<"$files" >"$list"
  cat "$list"
  exit 0
fi

[[ -s $list ]] || { echo "release-manifest: $list is missing or empty" >&2; exit 1; }
listed=$(sed 's/^[0-9a-f]\{64\}  //' "$list" | LC_ALL=C sort)
if [[ $listed != "$files" ]]; then
  echo "release-manifest: the artifacts and the list do not name the same files" >&2
  diff <(printf '%s\n' "$listed") <(printf '%s\n' "$files") >&2 || true
  exit 1
fi
absolute=$(cd "$(dirname "$list")" && pwd)/$(basename "$list")
(cd "$directory" && sha256sum --check --strict --quiet "$absolute")
echo "release-manifest: $(wc -l <"$list") files match their digests"
