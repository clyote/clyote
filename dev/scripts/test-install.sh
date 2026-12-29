#!/bin/sh
# Tests install.sh against a server on the loopback interface that serves small fake releases. It
# compiles nothing and writes only under a temporary directory, so it is safe to run anywhere:
#
#   dev/scripts/test-install.sh               # with `sh`
#   INSTALL_SH_SHELL=dash dev/scripts/test-install.sh
#
# Needs python3, curl, wget, tar and sha256sum or shasum. The "no write permission" case is skipped
# for root, who can write anywhere.
# The conditions of `check` are written in single quotes and expand when they are evaluated (SC2016);
# `ls -A` lists two or three names this test wrote itself (SC2012).
# shellcheck disable=SC2016,SC2012
set -eu

root=$(cd "$(dirname "$0")/../.." && pwd)
shell=${INSTALL_SH_SHELL:-sh}
work=$(mktemp -d "${TMPDIR:-/tmp}/clyote-install-test.XXXXXX")
server_pid=''
failed=0

finish() {
  if [ -n "$server_pid" ]; then kill "$server_pid" 2>/dev/null || true; fi
  chmod -R u+w "$work" 2>/dev/null || true
  rm -rf "$work"
}
trap finish EXIT
trap 'exit 130' HUP INT TERM

sum_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'
}

# fake_release VERSION [BODY]: the three archives of one version, each holding a `clyote` script.
fake_release() {
  version=$1
  body=${2:-"echo 'clyote $1'"}
  mkdir -p "$work/releases/v$version" "$work/pack/$version"
  printf '#!/bin/sh\n%s\n' "$body" >"$work/pack/$version/clyote"
  chmod 755 "$work/pack/$version/clyote"
  echo 'licence' >"$work/pack/$version/LICENSE"
  for platform in linux-amd64 linux-arm64 darwin-arm64; do
    archive="clyote-$version-$platform.tar.gz"
    COPYFILE_DISABLE=1 tar -czf "$work/releases/v$version/$archive" -C "$work/pack/$version" clyote LICENSE
    echo "$(sum_of "$work/releases/v$version/$archive")  $archive" >"$work/releases/v$version/$archive.sha256"
  done
}

fake_release 9.9.9
fake_release 9.9.6
# 9.9.7: a sha256 that does not match.
fake_release 9.9.7
for file in "$work"/releases/v9.9.7/*.sha256; do
  printf '%064d  wrong\n' 0 >"$file"
done
# 9.9.8: the server drops the connection in the middle of the archive.
fake_release 9.9.8
# 9.9.5: an executable that does not run.
fake_release 9.9.5 'echo broken >&2; exit 3'

cat >"$work/server.py" <<'PYTHON'
import http.server
import os
import sys

root, port_file = sys.argv[1], sys.argv[2]


class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=root, **kwargs)

    def log_message(self, *args):
        pass

    def do_GET(self):
        if "/v9.9.8/" in self.path and self.path.endswith(".tar.gz"):
            with open(os.path.join(root, self.path.lstrip("/")), "rb") as handle:
                data = handle.read()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data[: len(data) // 2])
            self.close_connection = True
            return
        super().do_GET()


server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(port_file + ".tmp", "w") as handle:
    handle.write(str(server.server_address[1]))
os.rename(port_file + ".tmp", port_file)
server.serve_forever()
PYTHON
python3 -I "$work/server.py" "$work/releases" "$work/port" &
server_pid=$!
tries=0
while [ ! -f "$work/port" ]; do
  tries=$((tries + 1))
  if [ "$tries" -gt 100 ]; then echo 'test-install: the server did not start' >&2; exit 1; fi
  sleep 0.1
done
base="http://127.0.0.1:$(cat "$work/port")"

# The script as a release ships it, and as the source tree holds it.
"$root/dev/scripts/stamp-install-script.sh" 9.9.9 >"$work/install.sh"

# A PATH without curl, to run the wget branch.
mkdir "$work/wget-only"
for tool in sh dash bash uname getconf ldd grep awk sed tar gzip mktemp mkdir rm cp mv chmod cat dirname sha256sum shasum openssl wget sysctl perl; do
  path=$(command -v "$tool" 2>/dev/null || true)
  if [ -n "$path" ]; then ln -s "$path" "$work/wget-only/$tool"; fi
done

# run NAME ENV... -- ARGS...: runs the stamped install.sh, keeps its output in $out and its status in $status.
run() {
  name=$1
  shift
  status=0
  env -u CLYOTE_VERSION -u CLYOTE_INSTALL_DIR CLYOTE_DOWNLOAD_BASE="$base" HOME="$work/user" "$@" \
    >"$work/$name.log" 2>&1 </dev/null || status=$?
  out=$(cat "$work/$name.log")
}

check() {
  if eval "$2"; then
    echo "ok: $1"
  else
    echo "FAILED: $1" >&2
    printf '  status %s\n%s\n' "${status:-?}" "${out:-}" >&2
    failed=1
  fi
}

says() {
  case $out in
    *"$1"*) return 0 ;;
    *) return 1 ;;
  esac
}

# Only the executable and the receipt: no staging directory is left behind.
listing() {
  LC_ALL=C ls -A "$1" | tr '\n' ' '
}

# --- a fresh install, in a directory with a space ------------------------------------------------
dir="$work/My Apps/bin"
run fresh CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh"
check 'fresh install succeeds' '[ "$status" -eq 0 ]'
check 'the executable runs' '[ "$("$dir/clyote" --version)" = "clyote 9.9.9" ]'
check 'only the executable and the receipt are written' '[ "$(listing "$dir")" = ".clyote-install clyote " ]'
check 'it ends with the version' 'says "Installed clyote 9.9.9"'
check 'it prints the PATH line, quoted' 'says "export PATH=\"$dir:\$PATH\""'
check 'it names the next three commands' 'says "clyote run source pokeapi --sample" && says "clyote create pipeline <name>" && says "clyote run pipeline <name>"'

# --- the default directory, and no PATH line when it is already there ----------------------------
run default PATH="$work/user/.local/bin:$PATH" "$shell" "$work/install.sh"
check 'the default directory is ~/.local/bin' '[ "$status" -eq 0 ] && [ -x "$work/user/.local/bin/clyote" ]'
check 'no PATH line when the directory is in PATH' '! says "export PATH="'
check 'no shell file is written' '[ "$(listing "$work/user")" = ".local " ]'

# --- reinstall, and a pinned version ------------------------------------------------------------
run again CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh"
check 'installing again succeeds' '[ "$status" -eq 0 ]'
run pinned CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION=v9.9.6 "$shell" "$work/install.sh"
check 'CLYOTE_VERSION pins the version' '[ "$status" -eq 0 ] && [ "$("$dir/clyote" --version)" = "clyote 9.9.6" ]'

# --- downloads that must not be installed --------------------------------------------------------
run wrong CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION=9.9.7 "$shell" "$work/install.sh"
check 'a wrong sha256 is refused' '[ "$status" -ne 0 ] && says "does not match its sha256"'
check 'a wrong sha256 keeps the installed version' '[ "$("$dir/clyote" --version)" = "clyote 9.9.6" ] && [ "$(listing "$dir")" = ".clyote-install clyote " ]'
run cut CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION=9.9.8 "$shell" "$work/install.sh"
check 'a cut download is refused' '[ "$status" -ne 0 ] && says "Nothing was installed"'
check 'a cut download keeps the installed version' '[ "$("$dir/clyote" --version)" = "clyote 9.9.6" ] && [ "$(listing "$dir")" = ".clyote-install clyote " ]'
run broken CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION=9.9.5 "$shell" "$work/install.sh"
check 'an executable that does not run is refused' '[ "$status" -ne 0 ] && says "does not run on this system"'
check 'and keeps the installed version' '[ "$("$dir/clyote" --version)" = "clyote 9.9.6" ]'
run absent CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION=1.2.3 "$shell" "$work/install.sh"
check 'a version that does not exist is refused' '[ "$status" -ne 0 ] && says "could not download"'
run strange CLYOTE_INSTALL_DIR="$dir" CLYOTE_VERSION='1.0;rm' "$shell" "$work/install.sh"
check 'a version with other characters is refused' '[ "$status" -ne 0 ] && says "is not a version"'
run unstamped CLYOTE_INSTALL_DIR="$dir" "$shell" "$root/install.sh"
check 'the copy of the source tree asks for a version' '[ "$status" -ne 0 ] && says "names no version"'

# --- wget ----------------------------------------------------------------------------------------
wget_dir="$work/with wget"
run wget CLYOTE_INSTALL_DIR="$wget_dir" PATH="$work/wget-only" "$shell" "$work/install.sh"
check 'wget installs too' '[ "$status" -eq 0 ] && [ -x "$wget_dir/clyote" ]'
run wget_cut CLYOTE_INSTALL_DIR="$wget_dir" CLYOTE_VERSION=9.9.8 PATH="$work/wget-only" "$shell" "$work/install.sh"
check 'a cut download is refused with wget' '[ "$status" -ne 0 ] && [ "$("$wget_dir/clyote" --version)" = "clyote 9.9.9" ]'

# --- a script that arrives in part ---------------------------------------------------------------
part_dir="$work/part"
lines=$(wc -l <"$work/install.sh")
for keep in 40 120 $((lines - 1)); do
  head -n "$keep" "$work/install.sh" >"$work/cut.sh"
  run "part$keep" CLYOTE_INSTALL_DIR="$part_dir" "$shell" "$work/cut.sh"
  check "the first $keep lines install nothing" '[ ! -e "$part_dir" ]'
done

# --- no write permission -------------------------------------------------------------------------
if [ "$(id -u)" -ne 0 ]; then
  mkdir "$work/locked"
  chmod 500 "$work/locked"
  run locked CLYOTE_INSTALL_DIR="$work/locked" "$shell" "$work/install.sh"
  check 'no write permission is refused' '[ "$status" -ne 0 ] && says "cannot write to"'
  check 'and names the way out' 'says "CLYOTE_INSTALL_DIR"'
  run locked_below CLYOTE_INSTALL_DIR="$work/locked/bin" "$shell" "$work/install.sh"
  check 'a directory that cannot be created is refused' '[ "$status" -ne 0 ] && says "cannot create"'
  chmod 700 "$work/locked"
else
  echo 'skipped: the no-write-permission cases (running as root)'
fi

# --- systems without an archive -------------------------------------------------------------------
# fake_system NAME OS MACHINE GLIBC LDD: stubs of uname, getconf and ldd.
fake_system() {
  mkdir "$work/$1"
  printf '#!/bin/sh\ncase $1 in -m) echo %s ;; *) echo %s ;; esac\n' "$3" "$2" >"$work/$1/uname"
  if [ -n "$4" ]; then
    printf '#!/bin/sh\necho "glibc %s"\n' "$4" >"$work/$1/getconf"
  else
    printf '#!/bin/sh\necho "getconf: unknown variable" >&2\nexit 1\n' >"$work/$1/getconf"
  fi
  printf '#!/bin/sh\necho "%s" >&2\nexit 1\n' "$5" >"$work/$1/ldd"
  chmod 755 "$work/$1/uname" "$work/$1/getconf" "$work/$1/ldd"
}
fake_system musl Linux x86_64 '' 'musl libc (x86_64)'
fake_system oldglibc Linux aarch64 2.31 'ldd (GNU libc) 2.31'
fake_system intelmac Darwin x86_64 '' ''
fake_system freebsd FreeBSD amd64 '' ''
refused="$work/refused"
run musl CLYOTE_INSTALL_DIR="$refused" PATH="$work/musl:$PATH" "$shell" "$work/install.sh"
check 'musl is refused by name' '[ "$status" -ne 0 ] && says "musl" && says "glibc 2.34" && says "cargo install"'
run oldglibc CLYOTE_INSTALL_DIR="$refused" PATH="$work/oldglibc:$PATH" "$shell" "$work/install.sh"
check 'an old glibc is refused with its version' '[ "$status" -ne 0 ] && says "glibc 2.31" && says "2.34"'
run freebsd CLYOTE_INSTALL_DIR="$refused" PATH="$work/freebsd:$PATH" "$shell" "$work/install.sh"
check 'another system is refused with how to build' '[ "$status" -ne 0 ] && says "no prebuilt clyote for FreeBSD amd64" && says "cargo install"'
# Rosetta reports x86_64 but answers sysctl; a real Intel Mac does not.
printf '#!/bin/sh\nexit 1\n' >"$work/intelmac/sysctl"
chmod 755 "$work/intelmac/sysctl"
run intelmac CLYOTE_INSTALL_DIR="$refused" PATH="$work/intelmac:$PATH" "$shell" "$work/install.sh"
check 'an Intel Mac is refused' '[ "$status" -ne 0 ] && says "no prebuilt clyote for Darwin x86_64"'
check 'a refusal writes nothing' '[ ! -e "$refused" ]'

# --- uninstall -----------------------------------------------------------------------------------
echo keep >"$dir/another tool"
run uninstall CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh" --uninstall
check 'uninstall removes what was installed' '[ "$status" -eq 0 ] && [ ! -e "$dir/clyote" ] && [ ! -e "$dir/.clyote-install" ]'
check 'uninstall keeps every other file' '[ "$(listing "$dir")" = "another tool " ]'
run twice CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh" --uninstall
check 'uninstalling twice says there is nothing to remove' '[ "$status" -eq 0 ] && says "Nothing to remove"'
echo foreign >"$dir/clyote"
run foreign CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh" --uninstall
check 'a clyote this script did not install stays' '[ "$status" -ne 0 ] && [ -e "$dir/clyote" ]'
rm "$dir/clyote"
run reinstall CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh"
echo changed >>"$dir/clyote"
run changed CLYOTE_INSTALL_DIR="$dir" "$shell" "$work/install.sh" --uninstall
check 'a changed executable stays' '[ "$status" -ne 0 ] && says "changed after" && [ -e "$dir/clyote" ]'
run unknown "$shell" "$work/install.sh" --nope
check 'an unknown option is refused' '[ "$status" -ne 0 ] && says "unknown option"'
check 'no staging directory is left anywhere' '[ -z "$(find "$work" -name ".clyote-install.*" -print)" ]'

if [ "$failed" -ne 0 ]; then
  echo 'test-install: failed' >&2
  exit 1
fi
echo "test-install: passed (shell: $shell)"
