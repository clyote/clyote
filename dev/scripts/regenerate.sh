#!/usr/bin/env bash
# Rewrites every file of the repository that a generator writes, then shows what changed.
# Read the diff before you commit it: a golden file is what the product promises.
#
#   dev/scripts/regenerate.sh
#
# It compiles the workspace as the gate does, so it needs DUCKDB_LIB_DIR and the loader path of
# your platform (see CONTRIBUTING.md). Needs python3. A new golden or generated file adds its
# line here.
#
# Two things stay by hand: the schema snapshot of a release (docs/operations/release.md) and
# cli/extract/tests/hygiene/pending.txt, which would accept new offenders.
set -euo pipefail

cd "$(dirname "$0")/../.."

FEATURES=$(sed -n 's/^FEATURES=//p' dev/scripts/gate.sh)

run() {
  echo "+ $*" >&2
  "$@"
}

gate_test() {
  run cargo test --locked --workspace --features "$FEATURES" "$@"
}

# The copies the published crates compile in come first: the build below reads them.
run python3 dev/scripts/sync-packaged-files.py

# The generated pages.
gate_test --test diagnostic_registry regenerate_reference -- --ignored
gate_test --test integration source_conformance::regenerate_reference -- --ignored

# The golden files their own tests write. The output contract adds a version, never rewrites one.
BLESS_OUTPUT_CONTRACT=1 gate_test --test output_contract_version
UPDATE_GOLDEN=1 gate_test --test integration describe::
CLYOTE_TRANSFORM_UPDATE_GOLDEN=1 gate_test --test integration develop::
gate_test --features clyote-extract/grpc --test streaming_grpc_run \
  regenerate_the_example_descriptor -- --ignored

# The help trees have no test that writes them: ask each binary.
run cargo build --locked --workspace --bins --features "$FEATURES"
help_tree() {
  local tree
  tree=$("${CARGO_TARGET_DIR:-target}/debug/$1" help --json)
  # `companions` says what is installed beside the binary, so no golden file holds it.
  printf '%s' "$tree" | python3 -c '
import json, sys
tree = json.loads(sys.stdin.buffer.read())
tree.pop("companions", None)
sys.stdout.buffer.write((json.dumps(tree, indent=2, ensure_ascii=False) + "\n").encode())
' >"$2"
}
help_tree clyote-extract cli/extract/tests/fixtures/help/clyote-help.golden.json
help_tree clyote-enrich cli/enrich/tests/fixtures/help/enrich-help.golden.json
help_tree clyote-mcp cli/mcp/tests/fixtures/help/clyote-mcp-help.golden.json
help_tree clyote-ops cli/ops/tests/fixtures/help/clyote-ops-help.golden.json
help_tree clyote-transform cli/transform/tests/fixtures/help/transform-help.golden.json

git status --short
