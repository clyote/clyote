#!/usr/bin/env bash
# Prove that a built image of Clyote does what a release does, through its own entrypoint. The
# image has no shell, so dev/scripts/check-release-run.sh runs on this machine with a `clyote` that
# starts one container of the image for each command. Also checks the account and the folder of
# the image, that its default user can start it, and that it has no shell.
#
#   dev/scripts/check-release-image.sh <image>
#
# release.yml runs it on the image of each architecture, and compose.yml on the image of a commit.
# Needs Docker; no network in the containers.
set -euo pipefail

image=${1:?usage: check-release-image.sh <image>}
here=$(cd "$(dirname "$0")" && pwd)

fail() {
  printf 'check-release-image: %s\n' "$*" >&2
  exit 1
}

configured=$(docker image inspect --format '{{.Config.User}} {{.Config.WorkingDir}}' "$image")
[[ $configured == 'clyote /home/clyote' ]] ||
  fail "the image runs as '$configured', not as clyote in /home/clyote"
if docker run --rm --network none --entrypoint /bin/sh "$image" -c true >/dev/null 2>&1; then
  fail 'the image has a shell'
fi
# The default account and the entrypoint, tini included.
docker run --rm --network none "$image" --version

directory=$(mktemp -d "${TMPDIR:-/tmp}/clyote-release-image.XXXXXX")
trap 'rm -rf "$directory"' EXIT
# The folder the checks work in is mounted at its own path, and belongs to the caller: the
# container runs as the caller.
cat >"$directory/clyote" <<WRAPPER
#!/bin/sh
exec docker run --rm --network none --user $(id -u):$(id -g) --env HOME="\$PWD" \\
  --volume "\$PWD:\$PWD" --workdir "\$PWD" '$image' "\$@"
WRAPPER
chmod +x "$directory/clyote"
"$here/check-release-run.sh" "$directory"
echo 'check-release-image: passed'
