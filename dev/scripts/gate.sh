#!/usr/bin/env bash
# The gate: the checks a change must pass before it merges. CI (.github/workflows/gate.yml and
# supply-chain.yml) and CONTRIBUTING.md both call this script, so they cannot drift apart.
#
#   dev/scripts/gate.sh                 # every step, in the order below
#   dev/scripts/gate.sh fmt clippy      # only the named steps
#   dev/scripts/gate.sh --profile small # fmt, clippy and test of one feature profile only
#
# Steps:
#   fmt     cargo fmt --all -- --check
#   clippy  cargo clippy on the workspace, all targets, warnings denied
#   test    cargo test on the workspace
#   deny    cargo deny check licenses bans sources advisories (needs cargo-deny 0.20.2)
#
# Two more steps run only when named:
#   unit    the unit tests of every library and binary of the workspace and the architecture,
#           schema snapshot and diagnostic registry tests, with the features of the gate. It is a
#           part of `test`, for the quick check of a branch (.github/workflows/quick-check.yml).
#   battery the full profile of the audit regression battery (cli/extract/tests/audit_regression.rs):
#           the scenarios that wait for a 90 s lease to expire. About four minutes. The `test` step
#           already runs the fast profile.
#   test-unit, test-migration, test-integration
#           the three parts of `test`, which CI runs as parallel jobs. Together they run what `test`
#           runs: `test-unit` the unit tests of every library, binary and example; `test-migration`
#           the contract migration tests, which build a second executable and take longest, and the
#           documentation tests; `test-integration` every other integration test target that the
#           workspace builds. Needs `jq`.
#
# Profiles: `--profile NAME` comes first and takes the place of the full run. It runs `fmt`, `clippy`
# and `test` for the `clyote` package with the feature set of the profile and nothing else (the
# steps `deny` and `battery` do not take a profile). Name steps after the profile to run
# only those. The profiles are the four of docs/operations/build-features.md:
#   small       --no-default-features --features http,localfs
#   default     the default features of the package
#   sql         --no-default-features --features http,postgres-destination
#   everything  --all-features (links DuckDB)
# CI never passes `--profile`: without it the gate runs as before.
#
# The clippy and test steps link DuckDB: set DUCKDB_LIB_DIR, and the loader path of your
# platform, to a directory that holds libduckdb 1.5.6 (see CONTRIBUTING.md).
#
# Environment:
#   CARGO_TARGET_DIR                where cargo writes; default target
set -euo pipefail

cd "$(dirname "$0")/../.."

# The one feature list of the gate. A change that renames a feature updates it here.
FEATURES=clyote-extract/duckdb,clyote-extract/bigquery,clyote-extract/postgres,clyote-extract/iceberg
ALL_STEPS=(fmt clippy test deny)
# Steps that run only when named.
EXTRA_STEPS=(unit battery test-unit test-migration test-integration)
# The tested profiles, and the steps that take one. A change to a profile updates this list,
# profile_arguments below and docs/operations/build-features.md.
PROFILES=(small default sql everything)
PROFILE_STEPS=(fmt clippy test)
PROFILE=
PROFILE_ARGS=()

# Sets PROFILE_ARGS to the cargo arguments of the profile $1, after `-p clyote-extract` or `-p clyote`.
profile_arguments() {
  case $1 in
    small) PROFILE_ARGS=(--no-default-features --features http,localfs) ;;
    default) PROFILE_ARGS=() ;;
    sql) PROFILE_ARGS=(--no-default-features --features http,postgres-destination) ;;
    everything) PROFILE_ARGS=(--all-features) ;;
    *)
      echo "gate: unknown profile '$1' (profiles: ${PROFILES[*]})" >&2
      exit 2
      ;;
  esac
}

run() {
  echo "+ $*" >&2
  "$@"
}

step_fmt() {
  run cargo fmt --all -- --check
}

step_clippy() {
  if [[ -n $PROFILE ]]; then
    run cargo clippy --locked -p clyote-extract --all-targets ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} -- -D warnings
    # The same features on the product binary, which holds the surfaces they leave in.
    run cargo clippy --locked -p clyote --all-targets ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} -- -D warnings
  else
    run cargo clippy --workspace --all-targets --locked --features "$FEATURES" -- -D warnings
  fi
}

step_test() {
  if [[ -n $PROFILE ]]; then
    run cargo test --locked --no-fail-fast -p clyote-extract ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"}
  else
    run cargo test --workspace --locked --no-fail-fast --features "$FEATURES"
  fi
}

# No other integration test: those are what makes `test` take long.
step_unit() {
  run cargo test --workspace --locked --no-fail-fast --features "$FEATURES" --lib --bins \
    --test architecture --test schema_snapshot --test diagnostic_registry
}

# The one integration test target that `test-migration` runs and `test-integration` leaves out.
MIGRATION_TEST=contract_migration_local
WORKSPACE_TEST=(cargo test --workspace --locked --no-fail-fast --features "$FEATURES")

step_test-unit() {
  run "${WORKSPACE_TEST[@]}" --lib --bins --examples
}

step_test-migration() {
  run "${WORKSPACE_TEST[@]}" --test "$MIGRATION_TEST"
  run "${WORKSPACE_TEST[@]}" --doc
}

# The names come from what cargo builds for the workspace, so a new test target is picked up without
# a list to keep, and a target that needs a feature the gate leaves off is not asked for.
step_test-integration() {
  local names name selection=()
  names=$(run "${WORKSPACE_TEST[@]}" --no-run --message-format=json-render-diagnostics |
    jq -r 'select(.reason == "compiler-artifact" and .profile.test and (.target.kind | index("test"))) | .target.name' |
    LC_ALL=C sort -u)
  for name in $names; do
    [[ $name == "$MIGRATION_TEST" ]] || selection+=(--test "$name")
  done
  if [[ ${#selection[@]} -eq 0 ]]; then
    echo "gate: cargo built no integration test target" >&2
    return 1
  fi
  run "${WORKSPACE_TEST[@]}" "${selection[@]}"
}

step_deny() {
  run cargo deny check licenses bans sources advisories
}

step_battery() {
  run cargo test --locked -p clyote-extract --features "$FEATURES" --test audit_regression -- --ignored full_
}

if [[ ${1:-} == --profile ]]; then
  if [[ $# -lt 2 ]]; then
    echo "gate: --profile needs a name (profiles: ${PROFILES[*]})" >&2
    exit 2
  fi
  PROFILE=$2
  profile_arguments "$PROFILE"
  shift 2
fi
steps=("$@")
if [[ ${#steps[@]} -eq 0 ]]; then
  if [[ -n $PROFILE ]]; then
    steps=("${PROFILE_STEPS[@]}")
  else
    steps=("${ALL_STEPS[@]}")
  fi
fi
if [[ -n $PROFILE ]]; then
  for step in "${steps[@]}"; do
    case " ${PROFILE_STEPS[*]} " in
      *" $step "*) ;;
      *)
        echo "gate: step '$step' does not take a profile (steps: ${PROFILE_STEPS[*]})" >&2
        exit 2
        ;;
    esac
  done
fi
for step in "${steps[@]}"; do
  case " ${ALL_STEPS[*]} ${EXTRA_STEPS[*]} " in
    *" $step "*) ;;
    *)
      echo "gate: unknown step '$step' (steps: ${ALL_STEPS[*]} ${EXTRA_STEPS[*]})" >&2
      exit 2
      ;;
  esac
done
for step in "${steps[@]}"; do
  echo "== gate: $step" >&2
  "step_$step"
done
echo "gate passed: ${PROFILE:+profile $PROFILE: }${steps[*]}" >&2
