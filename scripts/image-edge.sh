#!/usr/bin/env bash
# Point :edge at ghcr.io/dynamic-entropy/rta:$GITHUB_SHA when that commit is
# still the tip of master. A late job for an older commit exits without
# moving the tag. MASTER_SHA overrides the live lookup, for tests.
set -euo pipefail

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
# shellcheck source=scripts/image-lib.sh
source "$root/scripts/image-lib.sh"

sha=${GITHUB_SHA:?GITHUB_SHA is required}
if [[ -z ${MASTER_SHA:-} ]]; then
  if [[ -z ${GH_TOKEN:-} ]]; then
    if [[ -n ${GITHUB_TOKEN:-} ]]; then
      export GH_TOKEN="$GITHUB_TOKEN"
    else
      echo "GH_TOKEN is required to read refs/heads/master" >&2
      exit 1
    fi
  fi
  MASTER_SHA=$(gh api repos/dynamic-entropy/rta/git/ref/heads/master --jq .object.sha)
fi

decision=$(GITHUB_SHA="$sha" MASTER_SHA="$MASTER_SHA" bash "$root/scripts/image-edge-plan.sh")
if [[ $decision == skip ]]; then
  printf 'master is %s, not %s; not moving edge\n' "$MASTER_SHA" "$sha"
  exit 0
fi
if [[ $decision != move ]]; then
  echo "unexpected edge decision: ${decision}" >&2
  exit 1
fi

src="${image_repo}:${sha}"
dst="${image_repo}:edge"
image_ref_ok "$src"
image_ref_ok "$dst"
exec docker buildx imagetools create --tag "$dst" "$src"
