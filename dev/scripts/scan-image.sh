#!/usr/bin/env bash
# Scans an image of the local Docker engine with grype, and fails on a vulnerability of severity
# high or above that has a fix. supply-chain.yml and compose.yml run it.
#
# Usage: dev/scripts/scan-image.sh IMAGE
set -euo pipefail

image=${1:?usage: dev/scripts/scan-image.sh IMAGE}
grype=anchore/grype:v0.124.0@sha256:4a04a5aa499cf7b31034a7a64adc098d642ab35b76535db878503dfacf8e9a77

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
docker save --output "$work/image.tar" "$image"
docker run --rm --volume "$work:/scan:ro" "$grype" \
  docker-archive:/scan/image.tar --only-fixed --fail-on high
