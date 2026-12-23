#!/usr/bin/env bash
# Publish the release binaries as one tarball per executable, each with a sha256 file, to a GCS prefix.
#
#   dev/scripts/publish-release-binaries.sh <binary-directory> <gs://bucket/prefix> <version>
#
# The binaries are the ones in deploy/release-binaries.txt, taken from <binary-directory> (the output
# of deploy/build-binaries.sh, built for linux/amd64). For every binary it uploads
#   <prefix>/<version>/<binary>-<version>-linux-amd64.tar.gz
#   <prefix>/<version>/<binary>-<version>-linux-amd64.tar.gz.sha256
# The tarball holds the executable at its root, with the link of each further name of its line. The
# sha256 file has the `sha256sum` format, so `sha256sum --check` reads it. A binary or a link missing
# from the directory, or a directory file that the list does not name, stops the script before any
# upload.
#
# Environment: BINARY_LIST (the list file) and GCLOUD (the gcloud command) default to the repository
# list and `gcloud`; the tests replace both. The script writes only under a temporary directory.
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: publish-release-binaries.sh <binary-directory> <gs://bucket/prefix> <version>" >&2
  exit 2
fi
directory=$1
prefix=${2%/}
version=$3
here=$(cd "$(dirname "$0")" && pwd)
list=${BINARY_LIST:-$here/../../deploy/release-binaries.txt}
gcloud=${GCLOUD:-gcloud}
platform=linux-amd64

[[ -d $directory ]] || { echo "publish-release-binaries: $directory is not a directory" >&2; exit 2; }
[[ $prefix =~ ^gs://[a-z0-9][a-z0-9._-]*(/.+)?$ ]] || { echo "publish-release-binaries: the prefix must be gs://bucket[/path], got $prefix" >&2; exit 2; }
[[ $version =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || { echo "publish-release-binaries: the version may hold letters, digits, dot, underscore and dash, got $version" >&2; exit 2; }
[[ -f $list ]] || { echo "publish-release-binaries: no binary list at $list" >&2; exit 2; }

digest() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi
}

binaries=()
# Every name the directory may hold: the executables and their links.
listed=()
# For each executable, the names its tarball holds, separated by spaces.
contents=()
while read -r package binary names; do
  [[ -z ${package:-} || $package == \#* ]] && continue
  [[ -n ${binary:-} && $names != */* ]] || { echo "publish-release-binaries: malformed line in $list" >&2; exit 2; }
  [[ -f $directory/$binary && ! -L $directory/$binary && -x $directory/$binary ]] || { echo "publish-release-binaries: $directory/$binary is missing or not executable" >&2; exit 1; }
  read -r -a links <<<"$names"
  for name in ${links[@]+"${links[@]}"}; do
    [[ -L $directory/$name && $(readlink "$directory/$name") == "$binary" ]] || { echo "publish-release-binaries: $directory/$name is not a link to $binary" >&2; exit 1; }
  done
  binaries+=("$binary")
  listed+=("$binary" ${links[@]+"${links[@]}"})
  contents+=("$binary${names:+ $names}")
done <"$list"
[[ ${#binaries[@]} -gt 0 ]] || { echo "publish-release-binaries: $list names no binary" >&2; exit 2; }

for entry in "$directory"/*; do
  name=$(basename "$entry")
  found=0
  for known in "${listed[@]}"; do [[ $known == "$name" ]] && found=1; done
  [[ $found -eq 1 ]] || { echo "publish-release-binaries: $name is in $directory but not in $list" >&2; exit 1; }
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for index in "${!binaries[@]}"; do
  archive="${binaries[$index]}-$version-$platform.tar.gz"
  read -r -a entries <<<"${contents[$index]}"
  tar -C "$directory" -czf "$work/$archive" "${entries[@]}"
  (cd "$work" && digest "$archive" | awk -v name="$archive" '{print $1 "  " name}' >"$archive.sha256")
done
for binary in "${binaries[@]}"; do
  archive="$binary-$version-$platform.tar.gz"
  "$gcloud" storage cp "$work/$archive" "$work/$archive.sha256" "$prefix/$version/"
done
echo "publish-release-binaries: ${#binaries[@]} binaries published to $prefix/$version/"
