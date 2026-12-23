#!/usr/bin/env bash
# Build every binary named in deploy/release-binaries.txt with the release profile and copy them to
# one output directory, with a link beside each for every further name of its line.
#
#   deploy/build-binaries.sh <output-directory>
#
# The `clyote` of a release is the package's default features and `duckdb`, whose engine is linked
# from the static library that deploy/build-duckdb.sh compiles.
#
# Environment:
#   CLYOTE_FEATURES      replaces the features of the release for the `clyote` package (see
#                        docs/operations/build-features.md); empty keeps them. A list leaves out
#                        what it does not name, the command surfaces included: name `full`, or a
#                        surface, to keep it.
#   DUCKDB_LIB_DIR       the output directory of deploy/build-duckdb.sh; needed when the build
#                        holds DuckDB
#   BINARY_LIST          the list file; defaults to release-binaries.txt beside this script.
#   CARGO                the cargo command; defaults to `cargo`. The tests replace it.
#   CARGO_TARGET_DIR     where cargo writes; defaults to `target` under the repository root.
#
# Every cargo call uses --locked. Profile overrides (CARGO_PROFILE_RELEASE_LTO and the like) pass
# through the environment, so the same script builds the fat-LTO release image and the no-LTO test image.
#
# One exception to the release profile of Cargo.toml (fat LTO, one codegen unit), in
# release_settings_of below: a `clyote` that holds the transform surface is built with thin LTO and 16
# codegen units, the values of the release-dev profile. It then links the DataFusion SQL engine, and rustc
# with fat LTO and one codegen unit over it was killed for lack of memory on a 16 GB builder (release dry
# run, arm64). A feature list with neither `full` nor `transform` keeps fat LTO. An override of the caller
# (CARGO_PROFILE_RELEASE_LTO, CARGO_PROFILE_RELEASE_CODEGEN_UNITS) wins over the exception. The binary
# stays in target/release/.
set -euo pipefail

if [[ $# -ne 1 || -z $1 ]]; then
  echo "usage: build-binaries.sh <output-directory>" >&2
  exit 2
fi
output=$1
here=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$here/.." && pwd)
list=${BINARY_LIST:-$here/release-binaries.txt}
cargo=${CARGO:-cargo}
target_dir=${CARGO_TARGET_DIR:-$repository/target}
[[ -f $list ]] || { echo "build-binaries: no binary list at $list" >&2; exit 2; }

# Whether a `clyote` of this feature list (empty: the release) holds DuckDB.
holds_duckdb() {
  local listed=",${1// /,},"
  [[ -z $1 || $listed == *,duckdb,* || $listed == *,local,* ]]
}

# DuckDB is linked statically: nothing is installed beside the executable.
link_duckdb() {
  if [[ -z ${DUCKDB_LIB_DIR:-} || ! -f $DUCKDB_LIB_DIR/libduckdb_static.a ]]; then
    echo "build-binaries: this build holds DuckDB: run deploy/build-duckdb.sh <directory> and set DUCKDB_LIB_DIR to it, or name a list without \`duckdb\` in CLYOTE_FEATURES" >&2
    exit 2
  fi
  DUCKDB_LIB_DIR=$(cd "$DUCKDB_LIB_DIR" && pwd)
  export DUCKDB_LIB_DIR DUCKDB_STATIC=1
  # On Linux the C++ standard library is inside libduckdb_static.a. macOS has its own, linked here.
  if [[ $(uname -s) == Darwin ]]; then
    export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C link-arg=-lc++"
  fi
}

features_of() {
  case $1 in
    clyote) printf '%s' "${CLYOTE_FEATURES:-}" ;;
    *) printf '' ;;
  esac
}

# `<lto> <codegen-units>` for a build with settings other than the release profile of Cargo.toml, given
# the package and its feature list (empty for the default). The only entry, and the reason for it, is in
# the header of this script.
release_settings_of() {
  local listed=",${2// /,},"
  [[ $1 == clyote ]] || return 0
  if [[ -z $2 || $listed == *,full,* || $listed == *,transform,* ]]; then
    printf '%s' 'thin 16'
  fi
}

mkdir -p "$output"
count=0
while read -r package binary names; do
  [[ -z ${package:-} || $package == \#* ]] && continue
  if [[ -z ${binary:-} || $names == */* ]]; then
    echo "build-binaries: malformed line in $list: expected '<package> <binary> [<name>...]', got '$package ${binary:-} ${names:-}'" >&2
    exit 2
  fi
  features=$(features_of "$package")
  build=("$cargo" build --locked --release --package "$package")
  if [[ -n $features ]]; then
    build+=(--no-default-features --features "$features")
  elif [[ $package == clyote ]]; then
    build+=(--features duckdb)
  fi
  if [[ $package == clyote ]] && holds_duckdb "$features"; then
    link_duckdb
  fi
  settings=$(release_settings_of "$package" "$features")
  if [[ -n $settings ]]; then
    read -r lto units <<<"$settings"
    env CARGO_PROFILE_RELEASE_LTO="${CARGO_PROFILE_RELEASE_LTO:-$lto}" \
      CARGO_PROFILE_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-$units}" \
      "${build[@]}"
  else
    "${build[@]}"
  fi
  install -m 0755 "$target_dir/release/$binary" "$output/$binary"
  read -r -a links <<<"$names"
  for name in ${links[@]+"${links[@]}"}; do
    ln -sfn "$binary" "$output/$name"
  done
  count=$((count + 1))
done <"$list"

if [[ $count -eq 0 ]]; then
  echo "build-binaries: $list names no binary" >&2
  exit 2
fi
echo "build-binaries: $count binaries in $output"
