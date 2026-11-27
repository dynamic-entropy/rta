#!/usr/bin/env bash
# Print the image references baked by a publish, one per line.
# The full commit sha is always included. A semver git tag vX.Y.Z
# (optional pre-release) is included too. :edge is not: a separate job
# moves that tag, and only while this commit is still master's tip.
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

sha_ref="${image_repo}:${sha}"
image_ref_ok "$sha_ref" || exit 1

case "$ref" in
  refs/heads/master)
    printf '%s\n' "$sha_ref"
    ;;
  refs/tags/*)
    extra=${ref#refs/tags/}
    if [[ ! $extra =~ $image_semver_re ]]; then
      echo "refusing non-semver tag: ${extra}" >&2
      exit 1
    fi
    extra_ref="${image_repo}:${extra}"
    image_ref_ok "$extra_ref" || exit 1
    printf '%s\n%s\n' "$sha_ref" "$extra_ref"
    ;;
  *)
    echo "refusing to publish from ${ref}" >&2
    exit 1
    ;;
esac
