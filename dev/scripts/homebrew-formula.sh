#!/usr/bin/env bash
# Write the Homebrew formula of a release to stdout, with the sha256 of each archive it installs.
#
#   dev/scripts/homebrew-formula.sh <version> <directory-with-the-sha256-files>
#
# The directory holds clyote-<version>-{linux-amd64,linux-arm64,darwin-arm64}.tar.gz.sha256.
# CLYOTE_DOWNLOAD_BASE replaces the release downloads, to try the formula before a release exists.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: homebrew-formula.sh <version> <directory-with-the-sha256-files>" >&2
  exit 2
fi
version=$1
directory=$2
if [[ ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]]; then
  echo "homebrew-formula: '$version' is not a version such as 0.1.0" >&2
  exit 2
fi
base=${CLYOTE_DOWNLOAD_BASE:-https://github.com/clyote/clyote/releases/download}

sha_of() {
  local file="$directory/clyote-$version-$1.tar.gz.sha256" sha
  [[ -f $file ]] || { echo "homebrew-formula: $file is missing" >&2; return 1; }
  read -r sha _ <"$file" || true
  [[ $sha =~ ^[0-9a-f]{64}$ ]] || { echo "homebrew-formula: $file holds no sha256" >&2; return 1; }
  printf '%s' "$sha"
}
url_of() {
  printf '%s' "${base%/}/v$version/clyote-$version-$1.tar.gz"
}

mac=$(sha_of darwin-arm64)
linux_arm=$(sha_of linux-arm64)
linux_intel=$(sha_of linux-amd64)
# Homebrew reads the version from the address of a GitHub release and calls the line redundant. It
# cannot for a candidate, and from another address it reads the 64 of the platform.
version_line=
[[ $version != *-rc.* && -z ${CLYOTE_DOWNLOAD_BASE:-} ]] || version_line=$'\n  version "'$version'"'

cat <<FORMULA
# Written by dev/scripts/homebrew-formula.sh of clyote/clyote for the release v$version.
class Clyote < Formula
  desc "Load data from APIs into files, object storage and databases"
  homepage "https://github.com/clyote/clyote"$version_line
  license "Apache-2.0"

  on_macos do
    depends_on arch: :arm64
    on_arm do
      url "$(url_of darwin-arm64)"
      sha256 "$mac"
    end
  end

  on_linux do
    on_arm do
      url "$(url_of linux-arm64)"
      sha256 "$linux_arm"
    end
    on_intel do
      url "$(url_of linux-amd64)"
      sha256 "$linux_intel"
    end
  end

  def install
    bin.install "clyote"
    prefix.install "NOTICE", "THIRD_PARTY_NOTICES"
    generate_completions_from_executable(bin/"clyote", "completions")
  end

  test do
    assert_match "clyote #{version}", shell_output("#{bin}/clyote --version")
    assert_match "gcs", shell_output("#{bin}/clyote list destinations")
  end
end
FORMULA
