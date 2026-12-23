#!/usr/bin/env bash
# Tests dev/scripts/homebrew-formula.sh with made-up checksum files. It runs nothing of a release.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
formula=$root/dev/scripts/homebrew-formula.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fail() {
  echo "test-homebrew-formula: $*" >&2
  exit 1
}

digit=1
for platform in linux-amd64 linux-arm64 darwin-arm64; do
  printf '%064d  clyote-1.2.3-%s.tar.gz\n' "$digit" "$platform" >"$work/clyote-1.2.3-$platform.tar.gz.sha256"
  digit=$((digit + 1))
done

"$formula" 1.2.3 "$work" >"$work/clyote.rb"
# Each archive is named with its own sha256, on the line below it.
digit=1
for platform in linux-amd64 linux-arm64 darwin-arm64; do
  url="https://github.com/clyote/clyote/releases/download/v1.2.3/clyote-1.2.3-$platform.tar.gz"
  expected=$(printf 'sha256 "%064d"' "$digit")
  found=$(grep -A1 -F "url \"$url\"" "$work/clyote.rb" | tail -1 | sed 's/^ *//')
  [[ $found == "$expected" ]] || fail "$platform: expected $expected below its url, found '$found'"
  digit=$((digit + 1))
done
# Homebrew takes the version of a release from its address on GitHub; another address and a
# candidate state it.
if grep -q '^  version ' "$work/clyote.rb"; then fail 'a redundant version line'; fi
CLYOTE_DOWNLOAD_BASE=http://127.0.0.1:8124 "$formula" 1.2.3 "$work" >"$work/local.rb"
grep -Fxq '  version "1.2.3"' "$work/local.rb" || fail 'another address has no version line'
for platform in linux-amd64 linux-arm64 darwin-arm64; do
  cp "$work/clyote-1.2.3-$platform.tar.gz.sha256" "$work/clyote-1.2.3-rc.1-$platform.tar.gz.sha256"
done
"$formula" 1.2.3-rc.1 "$work" >"$work/candidate.rb"
grep -Fxq '  version "1.2.3-rc.1"' "$work/candidate.rb" || fail 'a candidate has no version line'
grep -Fq 'generate_completions_from_executable(bin/"clyote", "completions"' "$work/clyote.rb" ||
  fail 'no completions'
if command -v ruby >/dev/null 2>&1; then
  ruby -c "$work/clyote.rb" >/dev/null || fail 'the formula is not Ruby'
fi

rm "$work/clyote-1.2.3-linux-arm64.tar.gz.sha256"
if "$formula" 1.2.3 "$work" >"$work/partial.rb" 2>"$work/error"; then
  fail 'a missing checksum file was accepted'
fi
grep -q 'linux-arm64.tar.gz.sha256 is missing' "$work/error" || fail 'the error does not name the file'
[[ ! -s $work/partial.rb ]] || fail 'a partial formula was written'
echo 'not a checksum' >"$work/clyote-1.2.3-linux-arm64.tar.gz.sha256"
if "$formula" 1.2.3 "$work" >/dev/null 2>&1; then
  fail 'a file without a sha256 was accepted'
fi
if "$formula" '1.2.3"; system "x' "$work" >/dev/null 2>&1; then
  fail 'a version with other characters was accepted'
fi
echo 'test-homebrew-formula: passed'
