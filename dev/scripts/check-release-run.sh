#!/bin/sh
# Prove that a released clyote runs on the system this script runs on, with nothing installed
# beside it: its version, every destination available, and a run into a DuckDB file and back out of
# it. POSIX sh and the basic tools only, so that it runs in a bare distribution image; no network.
#
#   dev/scripts/check-release-run.sh <directory that holds clyote>
#
# release.yml runs it in the oldest systems that install.sh and the installation page name.
set -eu

directory=$(cd "${1:?usage: check-release-run.sh <directory that holds clyote>}" && pwd)
clyote=$directory/clyote
work=$(mktemp -d "${TMPDIR:-/tmp}/clyote-release-run.XXXXXX")
trap 'rm -rf "$work"' EXIT
# The path without links and empty segments: TMPDIR of macOS ends with a slash, and a stream path
# may hold no empty segment.
work=$(cd "$work" && pwd -P)
cd "$work"

fail() {
  printf 'check-release-run: %s\n' "$*" >&2
  exit 1
}

"$clyote" --version
"$clyote" list destinations >destinations.txt
cat destinations.txt
tab=$(printf '\t')
awk -F "$tab" 'NR > 1 && $3 != "yes" { bad = 1; print "not available: " $0 } END { exit bad }' \
  destinations.txt || fail 'a destination is not compiled into this build'
grep -q "^duckdb$tab" destinations.txt || fail 'no duckdb destination is listed'

mkdir -p inbox manifests/inbox pipelines
cat >inbox/orders.csv <<'EOF'
id,status,updated_at
1,sent,2026-01-01T10:00:00Z
2,sent,2026-01-02T12:30:00Z
3,draft,2999-01-03T15:00:00Z
EOF
cat >manifests/inbox/manifest.yaml <<EOF
api_version: clyote/v1
kind: files
format: csv
streams:
  - name: orders
    path: file://$work/inbox/
    columns:
      - name: id
        type: integer
      - name: status
        type: string
      - name: updated_at
        type: timestamp
EOF
cat >pipelines/load.yaml <<EOF
api_version: clyote/v1
kind: pipeline
id: release-check-load
source:
  manifest: inbox
destination:
  manifest: duckdb
  config:
    path: $work/warehouse.duckdb
streams:
  - name: orders
    sync_mode: incremental
output:
  table_prefix: clyote
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      status: { type: string }
      updated_at: { type: string, format: date-time }
EOF
"$clyote" run --pipeline pipelines/load.yaml

# Time-zone arithmetic is DuckDB's `icu` extension: it has to be inside the executable, since
# nothing here can download it.
mkdir -p manifests/duckdb
cat >manifests/duckdb/manifest.yaml <<'EOF'
api_version: clyote/v1
kind: duckdb
EOF
cat >pipelines/back.yaml <<EOF
api_version: clyote/v1
kind: pipeline
id: release-check-back
source:
  manifest: duckdb
  config:
    path: $work/warehouse.duckdb
destination:
  manifest: local
  config:
    path: $work/out
    format: jsonl
streams:
  - name: clyote_orders
    sync_mode: full_refresh
    columns: [id, status, updated_at]
    where: updated_at < now() - INTERVAL '1 day' AND date_part('year', updated_at) = 2026
output:
  prefix: back
  write_mode: overwrite
  schema:
    type: object
    properties:
      id: { type: integer }
      status: { type: string }
      updated_at: { type: string, format: date-time }
EOF
"$clyote" run --pipeline pipelines/back.yaml

"$clyote" export --pipeline pipelines/back.yaml --jsonl >rows.jsonl
cat rows.jsonl
[ "$(wc -l <rows.jsonl)" -eq 2 ] || fail 'the DuckDB file did not give back the 2 rows of 2026'
echo 'check-release-run: passed'
