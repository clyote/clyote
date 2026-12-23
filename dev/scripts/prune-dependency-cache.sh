#!/usr/bin/env bash
# Remove the workspace's own artifacts from the build directory, so that the cache the Gate saves
# holds compiled dependencies only, and print what is left and its compressed size, which counts
# against the repository's cache limit. For a CI runner: it deletes build output.
set -euo pipefail
cd "$(dirname "$0")/../.."
[[ ${GITHUB_ACTIONS:-} == true ]] || { echo "prune-dependency-cache: runs on a CI runner only" >&2; exit 64; }

packages=()
while IFS= read -r name; do
  packages+=(--package "$name")
done < <(cargo metadata --locked --no-deps --format-version 1 | jq -r '.packages[].name')
cargo clean "${packages[@]}"
rm -rf target/debug/incremental

cached=(target/debug/.fingerprint target/debug/build target/debug/deps
  "$HOME/.cargo/registry/index" "$HOME/.cargo/registry/cache")
[[ -d $HOME/.cargo/git/db ]] && cached+=("$HOME/.cargo/git/db")
du -shc "${cached[@]}"
echo "compressed size in bytes (zstd):"
tar -cf - "${cached[@]}" 2>/dev/null | zstd -T0 -q | wc -c
