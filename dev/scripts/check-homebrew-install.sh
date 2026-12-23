#!/usr/bin/env bash
# macOS or Linux with Homebrew, run by release.yml: install the formula of the archives just built,
# from a tap made for the run and a server on the loopback interface, then remove both.
#
#   dev/scripts/check-homebrew-install.sh <directory-with-the-archives> <version>
#
# The directory needs the darwin-arm64 archive; the formula also names the Linux ones, whose
# checksum files are made up here when they are not in the directory, as Homebrew reads only the
# entry of the system it runs on.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: check-homebrew-install.sh <directory-with-the-archives> <version>" >&2
  exit 2
fi
packages=$1
version=$2
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
server=
tap=clyote-ci/local
finish() {
  brew uninstall --force "$tap/clyote" >/dev/null 2>&1 || true
  brew untap "$tap" >/dev/null 2>&1 || true
  [[ -z $server ]] || kill "$server" 2>/dev/null || true
  rm -rf "$work"
}
trap finish EXIT
export HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_ANALYTICS=1 HOMEBREW_NO_INSTALL_CLEANUP=1

mkdir -p "$work/releases/v$version"
cp "$packages"/clyote-"$version"-*.tar.gz "$packages"/clyote-"$version"-*.tar.gz.sha256 "$work/releases/v$version/"
for platform in linux-amd64 linux-arm64 darwin-arm64; do
  file="$work/releases/v$version/clyote-$version-$platform.tar.gz.sha256"
  [[ -f $file ]] || printf '%064d\n' 0 >"$file"
done
python3 -I -m http.server --bind 127.0.0.1 --directory "$work/releases" 8124 >/dev/null 2>&1 &
server=$!
for _ in $(seq 1 100); do
  curl -fsS -o /dev/null "http://127.0.0.1:8124/v$version/" 2>/dev/null && break
  sleep 0.1
done

brew tap-new --no-git "$tap"
CLYOTE_DOWNLOAD_BASE=http://127.0.0.1:8124 "$root/dev/scripts/homebrew-formula.sh" "$version" \
  "$work/releases/v$version" >"$(brew --repository "$tap")/Formula/clyote.rb"
brew install "$tap/clyote"
brew test "$tap/clyote"
prefix=$(brew --prefix)
for file in etc/bash_completion.d/clyote share/zsh/site-functions/_clyote share/fish/vendor_completions.d/clyote.fish; do
  [[ -s $prefix/$file ]] || { echo "check-homebrew-install: no completion at $prefix/$file" >&2; exit 1; }
done
"$prefix/bin/clyote" --version
