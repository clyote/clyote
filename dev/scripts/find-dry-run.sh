#!/usr/bin/env bash
# Print `run_id=<id>` of a successful manual run of release.yml on this commit that still holds every
# artifact a tag publishes, or `run_id=` when there is none (and always on anything but a tag push).
# A tag then publishes those files instead of building them; release.yml checks their attestation and
# digests first. The artifact names are the ones release.yml uploads.
#
# Environment: RELEASE_TAG, GITHUB_EVENT_NAME, GITHUB_REF_TYPE, GITHUB_REPOSITORY, GITHUB_SHA and
# GH_TOKEN (`actions: read`).
set -euo pipefail

run_id=
if [[ $GITHUB_EVENT_NAME == push && $GITHUB_REF_TYPE == tag ]]; then
  wanted=(
    "release-manifest-$RELEASE_TAG"
    release-packages-amd64 release-packages-arm64 release-packages-darwin-arm64
    release-images-amd64 release-images-arm64
    binary-size-amd64 binary-size-arm64
    memory-gate
  )
  runs=$(gh api "repos/$GITHUB_REPOSITORY/actions/workflows/release.yml/runs?head_sha=$GITHUB_SHA&event=workflow_dispatch&status=success&per_page=20" \
    --jq '.workflow_runs[].id')
  for id in $runs; do
    names=$(gh api --paginate "repos/$GITHUB_REPOSITORY/actions/runs/$id/artifacts?per_page=100" \
      --jq '.artifacts[] | select(.expired | not) | .name')
    missing=
    for name in "${wanted[@]}"; do
      grep -Fxq -- "$name" <<<"$names" || missing="$missing $name"
    done
    if [[ -z $missing ]]; then
      run_id=$id
      break
    fi
    echo "dry run $id of this commit lacks:$missing" >&2
  done
  if [[ -n $run_id ]]; then
    echo "publishing the artifacts of dry run $run_id of commit $GITHUB_SHA" >&2
  else
    echo "no dry run of commit $GITHUB_SHA to publish from: this run builds" >&2
  fi
fi
echo "run_id=$run_id"
