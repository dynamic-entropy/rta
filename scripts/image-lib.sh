#!/usr/bin/env bash
# Shared tag rules for the image workflow. Source this file; do not execute it.

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo "source scripts/image-lib.sh; do not execute it" >&2
  exit 1
fi

image_repo=ghcr.io/dynamic-entropy/rta

# Semver with an optional dot-separated pre-release. Build metadata (+) is
# rejected: it is not a legal Docker tag character.
image_semver_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'

# True when ref is one full image reference this repo publishes.
image_ref_ok() {
  local ref=$1
  local tag
  [[ $ref == "${image_repo}:"* ]] || return 1
  tag=${ref#"${image_repo}:"}
  [[ $tag == edge ]] && return 0
  [[ $tag =~ ^[0-9a-f]{40}$ ]] && return 0
  [[ $tag =~ $image_semver_re ]] && return 0
  return 1
}
