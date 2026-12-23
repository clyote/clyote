#!/usr/bin/env bash
# Compile DuckDB from its source into one static library, for the `duckdb` feature of clyote.
#
#   deploy/build-duckdb.sh <output-directory>
#   DUCKDB_LIB_DIR=<output-directory> deploy/build-binaries.sh <binaries-directory>
#
# The output directory receives:
#   libduckdb_static.a   the engine with the extensions of DuckDB's own library (core_functions,
#                        parquet, json, icu, autocomplete); on Linux the C++ standard library is
#                        inside it too, so the executable needs no libstdc++ at run time
#   NOTICES.duckdb       the license files of what the library is built from
#
# The `duckdb` crate cannot compile these extensions from its own sources, and without `icu` a
# query that needs a time zone, such as `now() - INTERVAL '1 day'`, has nothing to run on. The
# library neither downloads nor loads an extension by itself (adapters/duckdb turns both off on
# every connection too); the ones inside it are loaded when a database opens.
#
# Needs git, CMake, a C++ compiler, ar (Linux) or libtool (macOS), and the network to fetch the
# source. Ninja is used when present. About 10 to 20 minutes on 4 cores.
#
# Environment:
#   CLYOTE_FEATURES      the feature list of the clyote build (deploy/build-binaries.sh): when it
#                        is set and names neither `duckdb` nor `local`, nothing is compiled
#   CLYOTE_DUCKDB_JOBS   parallel compile jobs; default the number of processors
set -euo pipefail

# The DuckDB release the `duckdb` crate of Cargo.toml is made for, and the commit of its tag.
version=1.5.6
commit=069cc9f9b5be802405797faecc284961b07c70ef

if [[ $# -ne 1 || -z $1 ]]; then
  echo "usage: build-duckdb.sh <output-directory>" >&2
  exit 2
fi
mkdir -p "$1"
output=$(cd "$1" && pwd)

features=",${CLYOTE_FEATURES:-},"
features=${features// /,}
if [[ -n ${CLYOTE_FEATURES:-} && $features != *,duckdb,* && $features != *,local,* ]]; then
  echo "build-duckdb: the feature list leaves DuckDB out, nothing to compile"
  exit 0
fi
if [[ -f $output/libduckdb_static.a && -f $output/built-$commit ]]; then
  echo "build-duckdb: $output already holds DuckDB $version"
  exit 0
fi

work=$(mktemp -d "$output/build.XXXXXX")
trap 'rm -rf "$work"' EXIT
source_dir=$work/source
build=$work/build

git -c advice.detachedHead=false clone --quiet --depth 1 --branch "v$version" \
  https://github.com/duckdb/duckdb "$source_dir"
found=$(git -C "$source_dir" rev-parse HEAD)
if [[ $found != "$commit" ]]; then
  echo "build-duckdb: tag v$version is commit $found, not the pinned $commit" >&2
  exit 1
fi

jobs=${CLYOTE_DUCKDB_JOBS:-$(getconf _NPROCESSORS_ONLN)}
configure=(-S "$source_dir" -B "$build" -DCMAKE_BUILD_TYPE=Release
  -DBUILD_UNITTESTS=OFF -DBUILD_SHELL=OFF
  -DBUILD_EXTENSIONS='icu;json;autocomplete'
  -DENABLE_EXTENSION_AUTOLOADING=OFF -DENABLE_EXTENSION_AUTOINSTALL=OFF
  -DOVERRIDE_GIT_DESCRIBE="v$version")
if command -v ninja >/dev/null 2>&1; then
  configure+=(-G Ninja)
fi
system=$(uname -s)
if [[ $system == Darwin ]]; then
  # The oldest macOS the Rust part of the executable runs on.
  configure+=(-DCMAKE_OSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-11.0}")
fi
cmake "${configure[@]}"
# `duckdb`, the shared library, is named so that every library it links is built too.
cmake --build "$build" --parallel "$jobs" --target duckdb duckdb_static \
  duckdb_generated_extension_loader core_functions_extension parquet_extension json_extension \
  icu_extension autocomplete_extension

# The set of DuckDB's own `gather-libs`.
libraries=("$build/src/libduckdb_static.a" "$build"/third_party/*/libduckdb_*.a
  "$build/extension/libduckdb_generated_extension_loader.a" "$build"/extension/*/lib*_extension.a)
bundle=$work/bundle
mkdir -p "$bundle"
names=()
for library in "${libraries[@]}"; do
  [[ -f $library ]] || { echo "build-duckdb: CMake built no $library" >&2; exit 1; }
  cp "$library" "$bundle/"
  names+=("$(basename "$library")")
done
for extension in core_functions parquet json icu autocomplete; do
  [[ -f $bundle/lib${extension}_extension.a ]] ||
    { echo "build-duckdb: the $extension extension was not built" >&2; exit 1; }
done

rm -f "$output/libduckdb_static.a"
if [[ $system == Darwin ]]; then
  (cd "$bundle" && libtool -static -o "$output/libduckdb_static.a" "${names[@]}")
else
  standard=$("${CXX:-c++}" -print-file-name=libstdc++.a)
  [[ -f $standard ]] || { echo "build-duckdb: the compiler has no static libstdc++.a" >&2; exit 1; }
  # A name without `+`, which an ar script cannot hold.
  cp "$standard" "$bundle/libcxxstandard.a"
  names+=(libcxxstandard.a)
  (
    cd "$bundle"
    {
      echo 'create merged.a'
      for name in "${names[@]}"; do
        echo "addlib $name"
      done
      echo save
      echo end
    } | ar -M
    ranlib merged.a
    mv merged.a "$output/libduckdb_static.a"
  )
fi

{
  printf 'DuckDB %s (https://github.com/duckdb/duckdb, commit %s), compiled into clyote,\n' "$version" "$commit"
  printf 'with the third-party code its source tree carries. Their license files follow.\n'
  (
    cd "$source_dir"
    find LICENSE third_party extension/icu src -type f -iname 'license*' | LC_ALL=C sort |
      while read -r license; do
        printf '\n## %s\n\n' "$license"
        cat "$license"
      done
  )
} >"$output/NOTICES.duckdb"

: >"$output/built-$commit"
echo "build-duckdb: DuckDB $version in $output/libduckdb_static.a"
