#!/usr/bin/env bash
# Feature-matrix check for the adapters and command surfaces the `clyote` binary can leave out.
#
#   dev/scripts/check-features.sh            # every group, in the order below (same as `all`)
#   dev/scripts/check-features.sh all
#   dev/scripts/check-features.sh <group>    # one group
#   dev/scripts/check-features.sh list       # the group names, one per line
#
# The matrix is split into named groups so that CI runs them as parallel jobs
# (.github/workflows/gate.yml, job `feature-group`): one job took about three hours as a single
# run. Every group is independent of the others, and the groups together run exactly the checks
# the single run did. A local run without an argument runs all of them in one process.
#
# Two kinds of check. A feature set is type-checked and linted only (`check_types`: one
# `cargo clippy --all-targets -D warnings`, which type-checks every library, binary and test target
# with those features, links nothing and writes metadata only), unless it is one of the full
# profiles, which are built, tested and linted (`check_full`: `cargo build`, `cargo test`, `cargo
# clippy`). The full profiles are chosen so that every feature-gated test runs in at least one of
# them. Per package:
#   clyote-extract    small host (`http,localfs`), default, every feature (`--all-features`), and
#                     two sets that only a build with the feature OFF runs: `gcs` without `http`
#                     (the `not(http)` tests) and `http,otel` (the `otel` without `otel-otlp` test)
#   clyote-runtime, clyote-core, clyote-transform-cli, clyote-enrich-cli, clyote-iceberg,
#   clyote-postgres, clyote-gcs, clyote-bigquery, clyote-pubsub, clyote-duckdb, clyote-mysql
#                     the default features and `--all-features`
#   the other packages  once (they have no features)
# A test gated on a feature (`required-features`, an inner `#![cfg(feature = ...)]`) runs under
# `--all-features`; a test gated on the absence of a feature runs under the default features or one
# of the two extra `clyote-extract` sets. docs/operations/build-features.md lists both and the reason.
#
# Groups, in the order `all` runs them:
#   profiles         the cloud-free `local` profile, then every combination of `http`, `gcs` and
#                    `bigquery` (full: `gcs`; the rest type-checked)
#   tested-profiles  the tested profiles `small` and `default` of `clyote-extract` (full)
#   cloud-crates     the `view`, `events`, telemetry and Sheets builds; each Google Cloud crate and
#                    `clyote-iceberg`; the `s3` build with the Iceberg REST catalog; the
#                    dependency-tree proofs that a build lists only the Google Cloud crates it
#                    names, among them that `s3` with `iceberg-rest` lists none
#   databases        the PostgreSQL and MySQL builds of `clyote-extract` (source, IAM, destination), and
#                    `clyote-postgres` and `clyote-mysql`
#   adapters         the all-adapters build, the `gcp` and DuckDB builds, and `clyote-duckdb`
#   every-feature    `clyote-extract --all-features`
#   single-adapters  one build of each of `clickhouse`, `snowflake`, `redshift`, `pubsub`,
#                    `kafka`, `sheets`, `files`, `mssql`, `s3` and `azure`, alone (all of them
#                    type-checked only: the group has no full profile)
#   transform        `clyote-transform`, `clyote-transform-cli` with its defaults, and the
#                    dependency tree of the transform tool (`dev/scripts/check-transform-tree.sh`)
#   transform-features
#                    `clyote-transform-cli` with `events`, `iceberg-rest`, `iceberg` and all features
#   enrich           `clyote-enrich-engine` and `clyote-enrich-cli`
#   ops              `clyote-ops` with its defaults: the `clyote` binary holds it with every
#                    adapter, so the workspace build never runs what it says without one
#   runtime-core     `clyote-runtime` and `clyote-core`
#   product-binary   the `clyote` package: the binary with every surface and the slim build without
#                    them (full), each surface alone and every feature at once (type-checked)
#
# Two proofs run before the checks of any group, so each group job states them again, and stop the
# script when they fail, because the builds that follow would say nothing useful: every shipped
# binary that links rustls prefers the post-quantum group, and the cloud-free `local` tree names no
# Google Cloud crate. The script also proves that each build lists only the Google Cloud crates it
# names: a GCS-only build lists no BigQuery, Pub/Sub or Sheets crate.
#
# CI calls this script; run it locally before merging changes to adapters,
# feature gates, or the composition root. DuckDB needs native libduckdb 1.5.6. Without an
# argument it takes hours on a small machine; name the group your change touches instead:
#
#   dev/scripts/check-features.sh
#   dev/scripts/check-features.sh databases
#
# The script runs every check of the selected groups and does not stop at the first failure. A
# failed build, test run, lint or tree proof is recorded, the next check still runs, and a summary
# at the end lists every failure; the exit status is non-zero when the list is not empty. A failed
# build of a full profile skips the test run and lint of the same combination, which would only
# repeat it.
#
# See docs/operations/build-features.md.
set -euo pipefail

cd "$(dirname "$0")/../.."

# Every combination of the HTTP and destination features; "" means none.
features=(http gcs bigquery)
combinations=()
for ((mask = 0; mask < 1 << ${#features[@]}; mask++)); do
  selected=()
  for ((bit = 0; bit < ${#features[@]}; bit++)); do
    if ((mask & 1 << bit)); then
      selected+=("${features[bit]}")
    fi
  done
  combinations+=("$(IFS=,; echo "${selected[*]-}")")
done

run() {
  echo "+ $*" >&2
  "$@"
}

# Every failure of the run, one line each, for the summary at the end.
failures=()

# Prints a failure and records it. The script goes on with the next check.
fail() {
  echo "$*" >&2
  failures+=("$*")
}

# Type-checks and lints one package with the given cargo arguments: `cargo clippy --all-targets`
# type-checks every library, binary, example, test and benchmark target with those features and
# denies warnings. It links nothing and writes metadata only, so it costs a fraction of a build and a
# test run, and it fails on any code or test that does not compile with the feature set. It does not
# run a test. A failed lint is recorded under the package and its arguments.
check_types() {
  local package=$1 label
  shift
  label="$package${*:+ $*}"
  run cargo clippy --locked -p "$package" --all-targets "$@" -- -D warnings ||
    fail "clippy failed: $label"
}

# Builds, tests and lints one package with the given cargo arguments: the full profile. A failed
# step is recorded under the package and its arguments.
check_full() {
  local package=$1 label
  shift
  label="$package${*:+ $*}"
  if ! run cargo build --locked -p "$package" "$@"; then
    fail "build failed: $label"
    return 0
  fi
  run cargo test --locked --no-fail-fast -p "$package" "$@" || fail "test failed: $label"
  run cargo clippy --locked -p "$package" --all-targets "$@" -- -D warnings ||
    fail "clippy failed: $label"
}

# Returns non-zero, after printing why, when the clyote tree of the feature set names a Google Cloud
# crate. The caller decides whether that stops the script.
check_cloud_free_tree() {
  local feature_set=$1 tree
  tree=$(cargo tree --locked -p clyote-extract --no-default-features --features "$feature_set" --prefix none) ||
    return 1
  if grep -E '(^|[[:space:]])(clyote-gcp-auth|clyote-gcs|clyote-gcs-client|clyote-secret-manager|clyote-pubsub|clyote-bigquery|clyote-sheets) v|google-cloud-' <<<"$tree" >/dev/null; then
    echo "$feature_set profile unexpectedly includes GCP dependencies" >&2
    return 1
  fi
}

# The package names of one `cargo tree`, one per line. The arguments are the `cargo tree` selection.
tree_names() {
  cargo tree --locked --prefix none "$@" | awk '{print $1}' | sort -u
}

# Proves one build lists the crates it names and none of the crates it must not carry. The first
# argument is the build's label; the next, up to `--`, are the crates that must be listed; the rest,
# after `--`, are the crates that must be absent. The `cargo tree` selection is in `TREE_ARGS`.
check_tree() {
  local label=$1 names present=() absent=() listed=1 bad=0
  shift
  for argument in "$@"; do
    if [[ $argument == -- ]]; then
      listed=0
    elif ((listed)); then
      present+=("$argument")
    else
      absent+=("$argument")
    fi
  done
  if ! names=$(tree_names "${TREE_ARGS[@]}"); then
    fail "$label: cargo tree failed"
    return 0
  fi
  for crate in "${present[@]-}"; do
    [[ -z $crate ]] || grep -Fxq "$crate" <<<"$names" || {
      fail "$label does not list $crate"
      bad=1
    }
  done
  for crate in "${absent[@]-}"; do
    if [[ -n $crate ]] && grep -Fxq "$crate" <<<"$names"; then
      fail "$label unexpectedly lists $crate"
      bad=1
    fi
  done
  ((bad)) || echo "ok: $label" >&2
}

# Proves the resolved tree of one shipped build: when it links rustls, rustls has the
# `prefer-post-quantum` feature, so the client offers the hybrid X25519MLKEM768 key exchange first.
# A build that links no rustls passes. The arguments are the `cargo tree` selection.
check_post_quantum() {
  local label=$1 tree
  shift
  if ! tree=$(cargo tree --locked -e features,normal -i rustls "$@" 2>/dev/null); then
    echo "$label: cargo tree failed, so the post-quantum preference is not proved" >&2
    exit 1
  fi
  if grep -q '^rustls v' <<<"$tree" && ! grep -q 'rustls feature "prefer-post-quantum"' <<<"$tree"; then
    echo "$label links rustls without the prefer-post-quantum feature" >&2
    exit 1
  fi
  echo "ok: post-quantum preference: $label" >&2
}

# The two proofs that stop the script. Every group job runs them again; they cost a few seconds.
proofs() {
  echo "== every shipped binary that links rustls prefers the post-quantum hybrid group" >&2
  check_post_quantum "clyote default" -p clyote
  for features in http gcs secrets gcp sheets bigquery postgres postgres-iam mysql iceberg-rest iceberg events otel-otlp local; do
    check_post_quantum "clyote --features $features" -p clyote --no-default-features --features "$features"
  done
  check_post_quantum "clyote-ops default" -p clyote-ops
  check_post_quantum "clyote-ops gcs" -p clyote-ops --no-default-features --features gcs
  check_post_quantum "clyote-ops http" -p clyote-ops --no-default-features --features http
  check_post_quantum "clyote-transform-cli default" -p clyote-transform-cli
  check_post_quantum "clyote-transform-cli events" -p clyote-transform-cli --features events
  check_post_quantum "clyote-transform-cli iceberg" -p clyote-transform-cli --features iceberg
  check_post_quantum "clyote-enrich-cli default" -p clyote-enrich-cli
  check_post_quantum "clyote-enrich-cli events" -p clyote-enrich-cli --features events

  echo "== clyote cloud-free local profile" >&2
  check_cloud_free_tree local || exit 1
}

# Type-checks `clyote-extract` with no default features and each feature set named, one set per argument.
check_clyote_types() {
  local features
  for features in "$@"; do
    echo "== clyote-extract --no-default-features --features '${features}' (type-check)" >&2
    check_types clyote-extract --no-default-features --features "$features"
  done
}

group_profiles() {
  check_types clyote-extract --no-default-features --features local

  # Every combination is type-checked. One is also built and tested: `gcs` alone, the only
  # combination that has `gcs` and no `http`, so the only one that runs the tests of a build
  # without `http` that also needs `gcs`. The other combinations run no test that a full profile
  # does not run.
  for features in "${combinations[@]}"; do
    if [[ $features == gcs ]]; then
      echo "== clyote-extract --no-default-features --features '${features}' (full: the build without http)" >&2
      check_full clyote-extract --no-default-features --features "$features"
    else
      echo "== clyote-extract --no-default-features --features '${features}' (type-check)" >&2
      check_types clyote-extract --no-default-features --features "$features"
    fi
  done

}

group_tested_profiles() {
  echo "== clyote-extract tested profiles of docs/operations/build-features.md: small host and default (full)" >&2
  check_full clyote-extract --no-default-features --features http,localfs
  check_full clyote-extract
}

group_cloud_crates() {
  echo "== clyote-extract view source (clyote-view over the GCS control store)" >&2
  check_types clyote-extract --no-default-features --features http,gcs,view

  echo "== clyote-extract local directory destination with the view source, with no cloud adapter" >&2
  check_cloud_free_tree http,localfs,view ||
    failures+=("http,localfs,view profile unexpectedly includes GCP dependencies")
  check_types clyote-extract --no-default-features --features http,localfs,view

  echo "== clyote-extract events (domain events to Pub/Sub after a committed GCS run)" >&2
  check_types clyote-extract --no-default-features --features http,events

  echo "== clyote-extract opt-in telemetry and the Sheets source, each alone" >&2
  # `http,otel` is built and tested: it is the one build with `otel` and without `otel-otlp`.
  check_full clyote-extract --no-default-features --features http,otel
  check_types clyote-extract --no-default-features --features http,otel-otlp
  check_types clyote-extract --no-default-features --features http,secrets,sheets

  echo "== clyote-extract protobuf response decoder, without the gRPC transport" >&2
  check_types clyote-extract --no-default-features --features http,localfs,protobuf

  echo "== the Google Cloud crates, one thing each (default features and all features)" >&2
  check_full clyote-gcp-auth
  check_full clyote-gcs-client
  check_full clyote-secret-manager
  check_full clyote-pubsub
  check_full clyote-pubsub --all-features
  check_full clyote-gcs
  check_full clyote-gcs --all-features
  check_full clyote-bigquery
  check_full clyote-bigquery --all-features
  check_full clyote-sheets
  check_full clyote-iceberg
  check_full clyote-iceberg --all-features
  check_types clyote-iceberg --features biglake,publish
  check_types clyote-iceberg --features rest,publish,sigv4

  echo "== clyote-extract with the Iceberg REST catalog and no Google Cloud crate (Amazon S3 destination)" >&2
  check_types clyote-extract --no-default-features --features s3,iceberg-rest

  echo "== dependency-tree proofs: a build lists only the Google Cloud crates it names" >&2
  TREE_ARGS=(-p clyote-gcs)
  check_tree "clyote-gcs" clyote-gcs clyote-gcs-client -- clyote-bigquery clyote-pubsub clyote-sheets clyote-iceberg
  TREE_ARGS=(-p clyote-extract)
  check_tree "clyote default build (GCS only)" clyote-gcs clyote-gcs-client clyote-secret-manager -- clyote-bigquery clyote-pubsub clyote-sheets
  TREE_ARGS=(-p clyote-extract --no-default-features --features http,events)
  check_tree "clyote with events" clyote-gcs clyote-pubsub -- clyote-bigquery clyote-sheets
  TREE_ARGS=(-p clyote-extract --no-default-features --features http,gcs,bigquery)
  check_tree "clyote with bigquery" clyote-gcs clyote-bigquery -- clyote-pubsub clyote-sheets
  TREE_ARGS=(-p clyote-extract --no-default-features --features http,gcs,sheets)
  check_tree "clyote with sheets" clyote-gcs clyote-sheets -- clyote-bigquery clyote-pubsub
  TREE_ARGS=(-p clyote-extract --no-default-features --features s3,iceberg-rest)
  check_tree "clyote with s3 and iceberg-rest" clyote-s3 clyote-iceberg -- clyote-gcs clyote-gcs-client clyote-gcp-auth clyote-secret-manager clyote-pubsub clyote-bigquery clyote-sheets
  TREE_ARGS=(-p clyote-iceberg --features rest,publish,sigv4)
  check_tree "clyote-iceberg without biglake" clyote-iceberg -- clyote-gcs clyote-gcs-client clyote-gcp-auth
  TREE_ARGS=(-p clyote-runtime --no-default-features --features iceberg-rest)
  check_tree "clyote-runtime with iceberg-rest" clyote-iceberg -- clyote-gcs clyote-gcs-client clyote-gcp-auth
}

group_databases() {
  echo "== clyote-extract --no-default-features --features postgres (type-check)" >&2
  check_types clyote-extract --no-default-features --features postgres

  echo "== clyote-extract --no-default-features --features postgres-iam (type-check)" >&2
  check_types clyote-extract --no-default-features --features postgres-iam

  check_clyote_types postgres-destination http,postgres-destination http,gcs,postgres,postgres-destination mysql http,mysql

  echo "== clyote-postgres (source only, with the destination, and with every feature)" >&2
  check_full clyote-postgres
  check_types clyote-postgres --features destination
  check_full clyote-postgres --all-features

  echo "== clyote-mysql (default features and all features)" >&2
  check_full clyote-mysql
  check_full clyote-mysql --all-features
}

group_adapters() {
  echo "== clyote-extract (all adapters: the former default feature set)" >&2
  check_types clyote-extract --no-default-features --features http,gcs,bigquery,postgres,iceberg

  check_clyote_types gcp http,gcp,duckdb duckdb http,duckdb postgres,duckdb http,gcs,bigquery,postgres,duckdb

  echo "== clyote-duckdb (default features and all features)" >&2
  check_full clyote-duckdb
  check_full clyote-duckdb --all-features
}

group_every_feature() {
  echo "== clyote-extract with every feature at once (full)" >&2
  check_full clyote-extract --all-features
}

group_single_adapters() {
  echo "== clyote-extract with the destination and source features that the matrix did not build alone (type-check)" >&2
  check_clyote_types clickhouse snowflake redshift pubsub kafka sheets files mssql s3 azure
}

group_transform() {
  echo "== clyote-transform library (third-party crates only: no clap, no parquet, no clyote crate)" >&2
  check_full clyote-transform

  echo "== clyote-transform-cli (default and all features in full; GCS only, events, iceberg-rest, iceberg, and events+iceberg type-checked)" >&2
  check_full clyote-transform-cli
  echo "== clyote-transform-cli and clyote-runtime stay off forbidden crates and gate HTTP" >&2
  run dev/scripts/check-transform-tree.sh || fail "check-transform-tree.sh failed"
}

group_transform_features() {
  echo "== clyote-transform-cli with events, the Iceberg features and all features" >&2
  check_types clyote-transform-cli --features events
  check_types clyote-transform-cli --features iceberg-rest
  check_types clyote-transform-cli --features iceberg
  check_types clyote-transform-cli --features events,iceberg
  check_full clyote-transform-cli --all-features
}

group_enrich() {
  echo "== clyote-enrich engine and CLI (offline enrichment tool)" >&2
  check_full clyote-enrich-engine
  check_full clyote-enrich-cli
  check_types clyote-enrich-cli --features events
  check_full clyote-enrich-cli --all-features
}

group_ops() {
  echo "== clyote-ops with its defaults: the refusals of the adapters it was built without (full)" >&2
  check_full clyote-ops
}

group_runtime_core() {
  echo "== clyote-runtime (default and all features in full; gcs, localfs and iceberg-rest type-checked)" >&2
  check_full clyote-runtime --no-default-features
  check_types clyote-runtime --no-default-features --features gcs
  check_types clyote-runtime --no-default-features --features localfs
  check_types clyote-runtime --no-default-features --features iceberg-rest
  check_full clyote-runtime --all-features

  echo "== clyote-core (default and all features in full; protobuf type-checked)" >&2
  check_full clyote-core
  check_types clyote-core --features protobuf
  check_full clyote-core --all-features
}

group_product_binary() {
  echo "== clyote: the default binary, every surface in it, and the slim build without them (full)" >&2
  check_full clyote
  check_full clyote --no-default-features --features http,gcs,localfs,secrets,otel-otlp

  echo "== clyote with one surface beside extract and load (type-check)" >&2
  check_types clyote --no-default-features --features transform
  check_types clyote --no-default-features --features enrich
  check_types clyote --no-default-features --features ops,gcs,localfs,secrets
  check_types clyote --no-default-features --features mcp

  echo "== clyote with every feature at once (type-check)" >&2
  check_types clyote --all-features
}

# The group names, in the order `all` runs them. A group's function is `group_` and its name with
# `-` written as `_`. .github/workflows/gate.yml lists the same names; workflow_policy.rs fails
# when the two differ.
group_names=(profiles tested-profiles cloud-crates databases adapters every-feature single-adapters transform transform-features
  enrich ops runtime-core product-binary)

usage() {
  local IFS='|'
  echo "usage: dev/scripts/check-features.sh [all|list|${group_names[*]}]" >&2
  exit 2
}

[[ $# -le 1 ]] || usage
selection=${1:-all}
case "$selection" in
  list)
    printf '%s\n' "${group_names[@]}"
    exit 0
    ;;
  all) selected=("${group_names[@]}") ;;
  *)
    case " ${group_names[*]} " in
      *" $selection "*) selected=("$selection") ;;
      *) usage ;;
    esac
    ;;
esac

proofs
for name in "${selected[@]}"; do
  echo "== group: $name" >&2
  "group_${name//-/_}"
done

if ((${#failures[@]})); then
  echo "feature matrix failed: ${#failures[@]} failure(s)" >&2
  printf '  %s\n' "${failures[@]}" >&2
  exit 1
fi
echo "feature matrix passed: $selection" >&2
