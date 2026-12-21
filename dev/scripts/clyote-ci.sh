#!/usr/bin/env bash
# Build the Rust validation tool once per orchestration script, or use an explicit binary.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ -n ${CLYOTE_CI_BIN:-} ]]; then
  ci_binary=$CLYOTE_CI_BIN
else
  cargo build --locked -p clyote-ci >&2
  ci_binary=${CARGO_TARGET_DIR:-target}/debug/clyote-ci
fi
[[ -x $ci_binary ]] || { echo "clyote-ci: executable not found: $ci_binary (set CLYOTE_CI_BIN)" >&2; exit 2; }
if [[ ${1:-} == --print-path && $# == 1 ]]; then
  printf '%s\n' "$ci_binary"
else
  exec "$ci_binary" "$@"
fi
