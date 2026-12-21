#!/usr/bin/env bash
# Proves that Clyote, `clyote-runtime`, and Clyote Transform keep clean dependency boundaries.
#
# - `clyote-extract` never lists `clyote-transform`, `clyote-transform-cli` or DataFusion, under the
#   default, the cloud-free `local` and the `--all-features` builds. `clyote-ops` is held to the same,
#   and so is the slim build of the `clyote` binary, without its surfaces.
# - `clyote-runtime` (`--all-features`) never lists `clyote-transform`, `clyote-transform-cli`, DataFusion,
#   `clyote`, `clyote-extract` or `clyote-ops`, and `--features gcs` never lists `clyote-http`.
# - `clyote-transform-cli` lists `clyote-transform`, DataFusion, `clap`, `parquet` and `clyote-runtime`, never lists
#   `clyote` or `clyote-extract` (`--all-features`), and never lists `clyote-http` in its default
#   (GCS-only) build (`clyote-http` is allowed only behind opt-in `events` or `iceberg` features).
# - the `clyote-transform` library lists neither `clap` nor `parquet` nor any `clyote-*` crate.
# - a GCS-only build lists no `clyote-bigquery`, `clyote-pubsub` or `clyote-sheets`: that holds for
#   `clyote-ops`, for `clyote-runtime --features gcs` and for the default `clyote-transform-cli`. With `events`,
#   `clyote-runtime` and `clyote-transform-cli` list `clyote-pubsub` and still no `clyote-bigquery`.
#
# Run it before merging changes to Clyote Transform, `clyote-runtime`, `clyote-transform-cli`, or the composition roots:
#
#   dev/scripts/check-transform-tree.sh
#
# See docs/operations/transform.md and docs/operations/build-features.md.
set -euo pipefail

cd "$(dirname "$0")/../.."

# The package names of one `cargo tree`, one per line. The first argument is the package.
tree_of() {
  local package=$1
  shift
  cargo tree --locked -p "$package" --prefix none "$@" | awk '{print $1}' | sort -u
}

fail() {
  echo "transform tree proof failed: $*" >&2
  exit 1
}

check_absent() {
  local label=$1 package=$2 names
  shift 2
  names=$(tree_of "$package" "$@")
  if grep -Eq '^(clyote-transform|clyote-transform-cli|datafusion)' <<<"$names"; then
    fail "$label lists clyote-transform, clyote-transform-cli or datafusion"
  fi
  echo "ok: $label lists none of clyote-transform, clyote-transform-cli and datafusion" >&2
}

check_absent "clyote-extract default build" clyote-extract
check_absent "clyote-extract local build" clyote-extract --no-default-features --features local
check_absent "clyote-extract all-features build" clyote-extract --all-features
check_absent "slim clyote build" clyote --no-default-features --features http,gcs,localfs,secrets,otel-otlp
check_absent "clyote-ops default build" clyote-ops
check_absent "clyote-ops all-features build" clyote-ops --all-features

# The shared runtime crate stays off transforms and CLI roots, and gates HTTP behind events/iceberg.
runtime_gcs=$(tree_of clyote-runtime --no-default-features --features gcs)
if grep -Eq '^(clyote-http|clyote|clyote-extract|clyote-ops|clyote-transform|clyote-transform-cli|datafusion.*)$' <<<"$runtime_gcs"; then
  fail "clyote-runtime --features gcs lists forbidden or un-gated dependency"
fi
runtime_all=$(tree_of clyote-runtime --all-features)
if grep -Eq '^(clyote|clyote-extract|clyote-ops|clyote-transform|clyote-transform-cli|datafusion.*)$' <<<"$runtime_all"; then
  fail "clyote-runtime --all-features lists forbidden dependency"
fi
echo "ok: clyote-runtime stays off transforms and CLI roots, and gates clyote-http" >&2

# Default clyote-transform-cli carries Clyote Transform and DataFusion, with no clyote-http and no
# extract-and-load runtime.
cli_default=$(tree_of clyote-transform-cli)
if grep -Eq '^(clyote-http|clyote|clyote-extract)$' <<<"$cli_default"; then
  fail "default clyote-transform-cli lists clyote-http, clyote or clyote-extract"
fi
cli=$(tree_of clyote-transform-cli --all-features)
grep -Fxq clyote-transform <<<"$cli" || fail "clyote-transform-cli does not list clyote-transform"
grep -Fxq datafusion <<<"$cli" || fail "clyote-transform-cli does not list datafusion"
grep -Fxq clyote-runtime <<<"$cli" || fail "clyote-transform-cli does not list clyote-runtime"
if grep -Eq '^(clyote|clyote-extract)$' <<<"$cli"; then
  fail "clyote-transform-cli --all-features lists clyote or clyote-extract"
fi
echo "ok: clyote-transform-cli lists clyote-transform, datafusion and clyote-runtime, gates clyote-http behind features, and omits clyote-extract" >&2

# The library is third-party only: the developer CLI's clap and parquet live in clyote-transform-cli.
# The tree names the library itself first; its own name is not a dependency.
library=$(tree_of clyote-transform --all-features | grep -Fxv clyote-transform || true)
if grep -Eq '^(clap|parquet|clyote.*)$' <<<"$library"; then
  fail "the clyote-transform library lists clap, parquet or a clyote crate"
fi
echo "ok: the clyote-transform library lists no clap, no parquet and no clyote crate" >&2
grep -Fxq clap <<<"$cli" && grep -Fxq parquet <<<"$cli" || fail "clyote-transform-cli does not list clap and parquet"
echo "ok: clyote-transform-cli lists clap and parquet" >&2

# A GCS-only build carries none of the BigQuery, Pub/Sub and Sheets code; `events` adds only Pub/Sub.
check_provider_free() {
  local label=$1 package=$2 names
  shift 2
  names=$(tree_of "$package" "$@")
  if grep -Eq '^(clyote-bigquery|clyote-pubsub|clyote-sheets)$' <<<"$names"; then
    fail "$label lists clyote-bigquery, clyote-pubsub or clyote-sheets"
  fi
  echo "ok: $label lists none of clyote-bigquery, clyote-pubsub and clyote-sheets" >&2
}

check_provider_free "clyote-ops default build" clyote-ops
check_provider_free "clyote-runtime --features gcs" clyote-runtime --no-default-features --features gcs
check_provider_free "clyote-transform-cli default build" clyote-transform-cli
check_provider_free "clyote-runtime --features iceberg-rest" clyote-runtime --no-default-features --features iceberg-rest
check_provider_free "clyote-transform-cli --features iceberg-rest" clyote-transform-cli --features iceberg-rest
check_provider_free "clyote-transform-cli --features iceberg" clyote-transform-cli --features iceberg

runtime_events=$(tree_of clyote-runtime --no-default-features --features events)
grep -Fxq clyote-pubsub <<<"$runtime_events" || fail "clyote-runtime --features events does not list clyote-pubsub"
if grep -Eq '^(clyote-bigquery|clyote-sheets)$' <<<"$runtime_events"; then
  fail "clyote-runtime --features events lists clyote-bigquery or clyote-sheets"
fi
cli_events=$(tree_of clyote-transform-cli --features events)
grep -Fxq clyote-pubsub <<<"$cli_events" || fail "clyote-transform-cli --features events does not list clyote-pubsub"
if grep -Eq '^(clyote-bigquery|clyote-sheets)$' <<<"$cli_events"; then
  fail "clyote-transform-cli --features events lists clyote-bigquery or clyote-sheets"
fi
echo "ok: with events, clyote-runtime and clyote-transform-cli list clyote-pubsub and neither clyote-bigquery nor clyote-sheets" >&2
