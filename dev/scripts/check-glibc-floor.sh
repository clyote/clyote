#!/usr/bin/env bash
# Fail when a Linux executable needs a newer C library than install.sh, the Homebrew formula and the
# installation page say (glibc 2.34), or needs a C++ standard library, which they name nowhere:
# DuckDB's is linked into the executable (deploy/build-duckdb.sh).
#
#   dev/scripts/check-glibc-floor.sh <executable>
set -euo pipefail
floor=2.34
binary=${1:?usage: check-glibc-floor.sh <executable>}
shared=$(objdump -p "$binary" | awk '$1 == "NEEDED" { print $2 }')
if grep -qE '^lib(std)?c\+\+' <<<"$shared"; then
  echo "check-glibc-floor: $binary needs a C++ standard library at run time: $(tr '\n' ' ' <<<"$shared")" >&2
  exit 1
fi
needed=$(objdump -T "$binary" | grep -o 'GLIBC_[0-9][0-9.]*' | sed 's/^GLIBC_//' | sort -Vu | tail -n 1)
[[ -n $needed ]] || { echo "check-glibc-floor: $binary names no glibc version" >&2; exit 1; }
if [[ $(printf '%s\n%s\n' "$needed" "$floor" | sort -V | tail -n 1) != "$floor" ]]; then
  echo "check-glibc-floor: $binary needs glibc $needed, above the floor $floor that install.sh states" >&2
  exit 1
fi
echo "check-glibc-floor: $binary needs glibc $needed (floor $floor)"
