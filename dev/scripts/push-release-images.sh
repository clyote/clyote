#!/usr/bin/env bash
# Push the OCI archives of a release run to a registry and join them into one multi-architecture
# image, with the SBOM and provenance attestations they carry.
#
#   dev/scripts/push-release-images.sh <artifacts-dir> <image> <version> <out-dir> [--insecure]
#
# Each architecture's archive is pushed as <image>:<version>-<arch>, its digest compared with the one
# the build recorded; <image>:<version> joins them. <out-dir> receives image-digest.txt
# (<image>@<digest>) and sbom-<version>.spdx.json. `--insecure` is for a registry on the loopback
# interface. Needs skopeo, docker buildx and jq.
set -euo pipefail

if [[ $# -lt 4 || $# -gt 5 || (-n ${5:-} && $5 != --insecure) ]]; then
  echo "usage: push-release-images.sh <artifacts-dir> <image> <version> <out-dir> [--insecure]" >&2
  exit 2
fi
directory=$1
image=$2
version=$3
out=$4
copy_tls=()
inspect_tls=()
if [[ ${5:-} == --insecure ]]; then
  copy_tls=(--dest-tls-verify=false)
  inspect_tls=(--tls-verify=false)
fi
mkdir -p "$out"

for arch in amd64 arm64; do
  archive="$directory/release-images-$arch/clyote-image-$arch.tar"
  expected=$(cat "$directory/release-images-$arch/clyote-image-$arch.digest")
  reference="$image:$version-$arch"
  skopeo copy --all --preserve-digests "${copy_tls[@]}" "oci-archive:$archive" "docker://$reference"
  pushed="sha256:$(skopeo inspect --raw "${inspect_tls[@]}" "docker://$reference" | sha256sum | cut -d ' ' -f 1)"
  if [[ $pushed != "$expected" ]]; then
    echo "push-release-images: $reference has digest $pushed and the build recorded $expected" >&2
    exit 1
  fi
done

# The package page reads the description from the index, not from the images it names.
description="Extract, load, transform and enrich data from APIs, databases and files. One CLI, YAML files, an MCP server."
docker buildx imagetools create --tag "$image:$version" \
  --annotation "index:org.opencontainers.image.description=$description" \
  "$image:$version-amd64" "$image:$version-arm64"
digest=$(docker buildx imagetools inspect "$image:$version" --format '{{json .Manifest.Digest}}' | tr -d '"')
printf '%s' "$digest" | grep -Eq '^sha256:[0-9a-f]{64}$'
echo "$image@$digest" >"$out/image-digest.txt"
cat "$out/image-digest.txt"
docker buildx imagetools inspect "$image@$digest" --format '{{ json .SBOM }}' >"$out/sbom-$version.spdx.json"
jq -e 'length > 0' "$out/sbom-$version.spdx.json" >/dev/null
