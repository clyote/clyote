#!/bin/sh
# Install Clyote: download the release archive for this system, check it against its sha256 and put
# the `clyote` executable in one directory. See docs/operations/install.md.
#
#   curl -fsSL https://github.com/clyote/clyote/releases/latest/download/install.sh | sh
#   sh install.sh [--uninstall] [--help]
#
# Environment:
#   CLYOTE_VERSION        install this version (0.1.0 or v0.1.0) instead of the one of this script
#   CLYOTE_INSTALL_DIR    where to put it; default $HOME/.local/bin
#   CLYOTE_DOWNLOAD_BASE  a mirror of the release downloads
#
# It never uses sudo and never edits a shell file. Everything runs from the call on the last line, so
# a download of this script that stops early runs nothing.
set -eu

# The release workflow writes the version of the release here.
release_version=''

repository='https://github.com/clyote/clyote'

say() {
  printf '%s\n' "$*"
}

fail() {
  printf 'clyote install: %s\n' "$*" >&2
  exit 1
}

have() {
  command -v "$1" >/dev/null 2>&1
}

usage() {
  say 'Usage: sh install.sh [--uninstall]'
  say ''
  say "Installs the clyote executable to \$HOME/.local/bin, or to CLYOTE_INSTALL_DIR."
  say 'CLYOTE_VERSION picks the version. --uninstall removes what this script installed.'
}

source_hint() {
  say "Build it from source (Rust 1.98.1 or later): cargo install --locked clyote"
}

sha256_of() {
  if have sha256sum; then
    sha256sum "$1" | awk '{print $1}'
  elif have shasum; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    openssl dgst -sha256 -r "$1" | awk '{print $1}'
  fi
}

# Sets `platform` to the archive suffix of this system, or explains why there is no archive for it.
find_platform() {
  os=$(uname -s)
  arch=$(uname -m)
  case $os in
    Linux)
      case $arch in
        x86_64 | amd64) platform=linux-amd64 ;;
        aarch64 | arm64) platform=linux-arm64 ;;
        *) platform='' ;;
      esac
      ;;
    Darwin)
      # A shell that runs under Rosetta reports x86_64 on Apple silicon.
      if [ "$arch" = x86_64 ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || true)" = 1 ]; then
        arch=arm64
      fi
      case $arch in
        arm64 | aarch64) platform=darwin-arm64 ;;
        *) platform='' ;;
      esac
      ;;
    *) platform='' ;;
  esac
  if [ -z "$platform" ]; then
    fail "there is no prebuilt clyote for $os $arch. Releases cover Linux x86_64 and arm64, and macOS on Apple silicon.
$(source_hint)"
  fi
}

check_libc() {
  glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null) || glibc=''
  case $glibc in
    'glibc '*) glibc=${glibc#glibc } ;;
    *)
      if ldd --version 2>&1 </dev/null | grep -qi musl; then
        fail "this system uses musl (Alpine, for example) and the release binaries need glibc 2.34 or later.
Use a glibc system such as Debian 12 or Ubuntu 22.04, or the container image ghcr.io/clyote/clyote.
$(source_hint)"
      fi
      fail "cannot find the version of glibc on this system, and the release binaries need 2.34 or later.
$(source_hint)"
      ;;
  esac
  major=${glibc%%.*}
  minor=${glibc#*.}
  minor=${minor%%.*}
  if [ "$major" -lt 2 ] || { [ "$major" -eq 2 ] && [ "$minor" -lt 34 ]; }; then
    fail "this system has glibc $glibc and the release binaries need 2.34 or later (Debian 12 or Ubuntu 22.04, for example).
$(source_hint)"
  fi
}

# fetch URL FILE
fetch() {
  if have curl; then
    if [ -n "${CLYOTE_DOWNLOAD_BASE:-}" ]; then
      curl -fsSL --retry 3 --connect-timeout 20 -o "$2" "$1"
    else
      curl -fsSL --proto '=https' --tlsv1.2 --retry 3 --connect-timeout 20 -o "$2" "$1"
    fi
  else
    wget -q -t 3 -T 60 -O "$2" "$1"
  fi
}

check_tools() {
  have curl || have wget || fail 'curl or wget is needed to download the release: install one of them'
  have tar || fail 'tar is needed to unpack the release: install it'
  have sha256sum || have shasum || have openssl ||
    fail 'sha256sum, shasum or openssl is needed to check the download: install one of them'
}

cleanup() {
  if [ -n "${work:-}" ]; then rm -rf "$work"; fi
  if [ -n "${stage:-}" ]; then rm -rf "$stage"; fi
}

uninstall() {
  receipt="$directory/.clyote-install"
  binary="$directory/clyote"
  if [ ! -f "$receipt" ]; then
    if [ -e "$binary" ]; then
      fail "$binary was not installed by this script (there is no $receipt), so it is left in place"
    fi
    say "Nothing to remove: this script installed no clyote in $directory."
    return 0
  fi
  recorded=$(sed -n 's/^sha256 //p' "$receipt")
  if [ -e "$binary" ]; then
    check_tools_for_sum
    if [ "$(sha256_of "$binary")" != "$recorded" ]; then
      fail "$binary changed after this script installed it, so it is left in place.
Remove it and $receipt by hand if that is what you want."
    fi
  fi
  rm -f "$binary" "$receipt" || fail "cannot remove $binary: check the permissions of $directory"
  say "Removed $binary."
}

check_tools_for_sum() {
  have sha256sum || have shasum || have openssl ||
    fail 'sha256sum, shasum or openssl is needed to check the installed file: install one of them'
}

install_clyote() {
  find_platform
  if [ "$os" = Linux ]; then
    check_libc
  fi

  version=${CLYOTE_VERSION:-$release_version}
  version=${version#v}
  case $version in
    '') fail "this copy of install.sh names no version. Set CLYOTE_VERSION=X.Y.Z, or use the install.sh of a release:
$repository/releases/latest/download/install.sh" ;;
    *[!0-9A-Za-z.-]*) fail "CLYOTE_VERSION '$version' is not a version such as 0.1.0" ;;
  esac
  check_tools

  binary="$directory/clyote"
  mkdir -p "$directory" 2>/dev/null ||
    fail "cannot create $directory. Set CLYOTE_INSTALL_DIR to a directory you can write to."
  [ -w "$directory" ] ||
    fail "cannot write to $directory. Set CLYOTE_INSTALL_DIR to a directory you can write to; this script never uses sudo."
  [ ! -d "$binary" ] || fail "$binary is a directory: remove it or set CLYOTE_INSTALL_DIR"

  base=${CLYOTE_DOWNLOAD_BASE:-$repository/releases/download}
  archive="clyote-$version-$platform.tar.gz"
  url="${base%/}/v$version/$archive"

  trap cleanup EXIT
  trap 'exit 130' HUP INT TERM
  work=$(mktemp -d "${TMPDIR:-/tmp}/clyote-install.XXXXXX") || fail 'cannot create a temporary directory'
  # The staging directory is beside the destination, so the last step is one rename.
  stage=$(mktemp -d "$directory/.clyote-install.XXXXXX") || fail "cannot write to $directory"

  say "Downloading clyote $version for $platform"
  fetch "$url" "$work/$archive" ||
    fail "could not download $url. Check that the version exists and that the network reaches it. Nothing was installed."
  fetch "$url.sha256" "$work/$archive.sha256" ||
    fail "could not download $url.sha256. Nothing was installed."

  expected=$(awk 'NR == 1 {print $1}' "$work/$archive.sha256")
  case $expected in
    *[!0-9a-f]*) fail "$url.sha256 holds no sha256. Nothing was installed." ;;
  esac
  [ "${#expected}" -eq 64 ] || fail "$url.sha256 holds no sha256. Nothing was installed."
  actual=$(sha256_of "$work/$archive")
  [ "$actual" = "$expected" ] || fail "$archive does not match its sha256: the download is incomplete or altered.
expected $expected
got      $actual
Nothing was installed. Try again."

  tar -xzf "$work/$archive" -C "$work" clyote ||
    fail "$archive holds no clyote executable. Nothing was installed."
  if [ ! -f "$work/clyote" ] || [ -h "$work/clyote" ]; then
    fail "$archive holds no clyote executable. Nothing was installed."
  fi
  cp "$work/clyote" "$stage/clyote"
  chmod 755 "$stage/clyote"
  # Run it before it replaces anything.
  installed=$("$stage/clyote" --version 2>&1 </dev/null) ||
    fail "the downloaded clyote does not run on this system: $installed
Nothing was installed."

  printf 'version %s\nsha256 %s\n' "$version" "$(sha256_of "$stage/clyote")" >"$stage/receipt"
  mv -f "$stage/clyote" "$binary" || fail "cannot replace $binary. Nothing was installed."
  mv -f "$stage/receipt" "$directory/.clyote-install" ||
    fail "installed $binary, but could not record it: --uninstall will leave it in place"

  say ''
  say "Installed $installed to $binary"
  case ":$PATH:" in
    *":$directory:"*)
      found=$(command -v clyote 2>/dev/null || true)
      if [ -n "$found" ] && [ "$found" != "$binary" ]; then
        say "Note: another clyote comes first in your PATH: $found"
      fi
      ;;
    *)
      say ''
      say "$directory is not in your PATH. Add it in this shell, and in your shell's startup file:"
      say "  export PATH=\"$directory:\$PATH\""
      ;;
  esac
  say ''
  say 'Next:'
  say '  clyote run source pokeapi --sample   look at a source'\''s rows, no pipeline needed'
  say '  clyote create pipeline <name>        say where the data comes from and where it goes'
  say '  clyote run pipeline <name>           load the data'
}

main() {
  action=install
  for argument in "$@"; do
    case $argument in
      --uninstall) action=uninstall ;;
      -h | --help)
        usage
        return 0
        ;;
      *) fail "unknown option '$argument' (options: --uninstall, --help)" ;;
    esac
  done

  directory=${CLYOTE_INSTALL_DIR:-}
  if [ -z "$directory" ]; then
    [ -n "${HOME:-}" ] || fail 'HOME is not set: set CLYOTE_INSTALL_DIR to the directory to install to'
    directory="$HOME/.local/bin"
  fi
  case $directory in
    /*) ;;
    *) directory="$(pwd)/$directory" ;;
  esac
  directory=${directory%/}

  if [ "$action" = uninstall ]; then
    uninstall
  else
    install_clyote
  fi
}

main "$@"
