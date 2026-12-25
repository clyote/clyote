#!/usr/bin/env bash
# Print install.sh with the version of a release written in it, as the release ships it.
#
#   dev/scripts/stamp-install-script.sh <version>
set -euo pipefail
version=${1:-}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || {
  echo "usage: stamp-install-script.sh <version>, such as 0.1.0 or 0.1.0-rc.1" >&2
  exit 2
}
script=$(dirname "$0")/../../install.sh
[[ $(grep -c "^release_version=''\$" "$script") == 1 ]] || {
  echo "stamp-install-script: install.sh has no single empty release_version line" >&2
  exit 1
}
sed "s/^release_version=''\$/release_version='$version'/" "$script"
