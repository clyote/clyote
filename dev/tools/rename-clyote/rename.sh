#!/usr/bin/env bash
# The Runnel -> Clyote rename. Run from anywhere inside a CLEAN work tree of the commit that holds this script.
# See README.md. Needs python3, git and cargo (only `cargo fmt`). Compiles and runs nothing.
# Idempotent: on a renamed tree it changes nothing. Exits 1, naming each place, when the old name is left over.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$(git -C "$here" rev-parse --show-toplevel)"
exec python3 -I "$here/rename.py" "$@"
