#!/usr/bin/env bash
# macOS only, run by release.yml on the darwin-arm64 archive it has just built: install it with
# install.sh from a server on the loopback interface, then record what macOS makes of the
# executable when the archive was fetched with curl and when it carries the quarantine attribute a
# browser sets. The install must work; the rest is printed for docs/operations/install.md.
#
#   dev/scripts/check-macos-download.sh <directory-with-the-archive> <version>
set -euo pipefail

if [[ $# -ne 2 || $(uname -s) != Darwin ]]; then
  echo "usage (on macOS): check-macos-download.sh <directory-with-the-archive> <version>" >&2
  exit 2
fi
packages=$1
version=$2
root=$(cd "$(dirname "$0")/../.." && pwd)
archive="clyote-$version-darwin-arm64.tar.gz"
work=$(mktemp -d)
server=
trap '[[ -z $server ]] || kill "$server" 2>/dev/null || true; rm -rf "$work"' EXIT

mkdir -p "$work/releases/v$version" "$work/curl" "$work/browser"
cp "$packages/$archive" "$packages/$archive.sha256" "$work/releases/v$version/"
python3 -I -m http.server --bind 127.0.0.1 --directory "$work/releases" 8123 >/dev/null 2>&1 &
server=$!
base=http://127.0.0.1:8123
url="$base/v$version/$archive"
for _ in $(seq 1 100); do
  curl -fsS -o /dev/null "$url.sha256" 2>/dev/null && break
  sleep 0.1
done

echo '== install.sh with the archive of this run'
"$root/dev/scripts/stamp-install-script.sh" "$version" >"$work/install.sh"
CLYOTE_DOWNLOAD_BASE=$base CLYOTE_INSTALL_DIR="$work/bin" sh "$work/install.sh"
"$work/bin/clyote" --version
CLYOTE_INSTALL_DIR="$work/bin" sh "$work/install.sh" --uninstall

# Runs a command that Gatekeeper may stop behind a dialog nobody answers.
limited() {
  local status=0
  perl -e 'alarm 30; exec @ARGV' "$@" </dev/null || status=$?
  echo "exit status $status"
}

echo '== the system'
sw_vers
spctl --status || true

echo '== fetched with curl'
curl -fsS -o "$work/curl/$archive" "$url"
echo "attributes of the archive: $(xattr "$work/curl/$archive" | tr '\n' ' ')"
tar -xzf "$work/curl/$archive" -C "$work/curl" clyote
echo "attributes of the executable: $(xattr "$work/curl/clyote" | tr '\n' ' ')"
codesign -dv "$work/curl/clyote" 2>&1 || true
limited "$work/curl/clyote" --version

echo '== with the quarantine attribute of a browser download'
curl -fsS -o "$work/browser/$archive" "$url"
quarantine="0083;$(printf '%x' "$(date +%s)");Safari;"
xattr -w com.apple.quarantine "$quarantine" "$work/browser/$archive"
tar -xzf "$work/browser/$archive" -C "$work/browser" clyote
echo "attributes of the executable after tar: $(xattr "$work/browser/clyote" | tr '\n' ' ')"
# Finder's Archive Utility passes the attribute on to what it unpacks; set it as it would.
xattr -w com.apple.quarantine "$quarantine" "$work/browser/clyote"
spctl --assess --type execute --verbose=4 "$work/browser/clyote" 2>&1 || true
limited "$work/browser/clyote" --version
echo '== after removing the attribute'
xattr -d com.apple.quarantine "$work/browser/clyote"
limited "$work/browser/clyote" --version
