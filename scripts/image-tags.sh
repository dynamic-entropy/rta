#!/usr/bin/env bash
# Print the image references to publish for GITHUB_SHA and GITHUB_REF,
# one per line. The full commit sha is always included. master also gets
# the edge tag. A semver git tag vX.Y.Z (optional pre-release) is published
# under that name and does not move edge.
set -euo pipefail

# shellcheck source=scripts/image-lib.sh
source "$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/image-lib.sh"

sha=${GITHUB_SHA:?GITHUB_SHA is required}
ref=${GITHUB_REF:?GITHUB_REF is required}
extra=

if [[ ! $sha =~ ^[0-9a-f]{40}$ ]]; then
  echo "GITHUB_SHA must be 40 lowercase hex digits" >&2
  exit 1
fi

case "$ref" in
  refs/heads/master)
    extra=edge
    ;;
  refs/tags/*)
    extra=${ref#refs/tags/}
    if [[ ! $extra =~ $image_semver_re ]]; then
      echo "refusing non-semver tag: ${extra}" >&2
      exit 1
    fi
    ;;
  *)
    echo "refusing to publish from ${ref}" >&2
    exit 1
    ;;
esac

sha_ref="${image_repo}:${sha}"
extra_ref="${image_repo}:${extra}"
image_ref_ok "$sha_ref"
image_ref_ok "$extra_ref"
printf '%s\n%s\n' "$sha_ref" "$extra_ref"
