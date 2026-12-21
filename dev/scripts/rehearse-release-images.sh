#!/usr/bin/env bash
# Run the publication of the images against a registry on this runner, so that a dry run exercises the
# steps a tag runs. It writes nothing outside the runner.
#
#   dev/scripts/rehearse-release-images.sh <artifacts-dir> <version>
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: rehearse-release-images.sh <artifacts-dir> <version>" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
# registry 2, multi-architecture index, pinned by digest.
registry='registry:2@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373'
out=$(mktemp -d)
name="clyote-rehearsal-$$"
trap 'docker rm --force "$name" >/dev/null 2>&1 || true; rm -rf "$out"' EXIT
docker run --detach --name "$name" --publish 127.0.0.1:5000:5000 "$registry" >/dev/null
ready=0
for _ in $(seq 1 60); do
  if curl --fail --silent --max-time 2 http://127.0.0.1:5000/v2/ >/dev/null; then
    ready=1
    break
  fi
  sleep 1
done
[[ $ready == 1 ]] || { docker logs --tail 50 "$name" >&2; echo "rehearsal: the registry did not answer" >&2; exit 1; }
"$here/push-release-images.sh" "$1" localhost:5000/rehearsal/clyote "$2" "$out" --insecure
