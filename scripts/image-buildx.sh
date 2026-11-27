#!/usr/bin/env bash
# Build the multi-arch image with SBOM and provenance attestations.
#
#   image-buildx.sh index <oci-dir>
#   image-buildx.sh push <tags-file>
#
# VERSION is required and must match `make version`. PLATFORMS is fixed:
# a publish cannot narrow the set. push reads one image reference per line
# and rejects anything scripts/image-tags.sh would not emit.
set -euo pipefail

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
# shellcheck source=scripts/image-lib.sh
source "$root/scripts/image-lib.sh"

mode=${1:?mode is index or push}
dest=${2:?destination is required}
version=${VERSION:?VERSION is required}

case "$version" in
  ""|*[!A-Za-z0-9._+-]*)
    echo "invalid VERSION: ${version}" >&2
    exit 1
    ;;
esac

if [[ ${PLATFORMS:-linux/amd64,linux/arm64} != linux/amd64,linux/arm64 ]]; then
  echo "PLATFORMS must be linux/amd64,linux/arm64" >&2
  exit 1
fi

case "$dest" in
  /*) ;;
  *) dest=$PWD/$dest ;;
esac
dest=$(realpath -m -- "$dest")

tag_args=()
case "$mode" in
  index)
    case "$dest" in
      "$root"/bin/*) ;;
      *)
        echo "refusing to write the index outside bin/: ${dest}" >&2
        exit 1
        ;;
    esac
    ;;
  push)
    if [[ ! -s $dest ]]; then
      echo "tags file is missing or empty: ${dest}" >&2
      exit 1
    fi
    while IFS= read -r tag || [[ -n $tag ]]; do
      [[ -z $tag ]] && continue
      if ! image_ref_ok "$tag"; then
        echo "refusing tag: ${tag}" >&2
        exit 1
      fi
      tag_args+=(-t "$tag")
    done <"$dest"
    if [[ ${#tag_args[@]} -eq 0 ]]; then
      echo "tags file has no references: ${dest}" >&2
      exit 1
    fi
    ;;
  *)
    echo "unknown mode: ${mode}" >&2
    exit 1
    ;;
esac

builder_args=()
if [[ -n ${BUILDX_BUILDER:-} ]]; then
  builder_args+=("$BUILDX_BUILDER")
fi
driver=$(docker buildx inspect "${builder_args[@]}" | awk '/^Driver:/ { print $2; exit }')
if [[ $driver != docker-container ]]; then
  echo "multi-arch export needs a docker-container builder (current: ${driver:-unknown})." >&2
  echo "docker buildx create --name rta-multi --driver docker-container --use" >&2
  exit 1
fi

args=(
  docker buildx build
)
if [[ -n ${BUILDX_BUILDER:-} ]]; then
  args+=(--builder "$BUILDX_BUILDER")
fi
args+=(
  --file "$root/Dockerfile"
  --platform "linux/amd64,linux/arm64"
  --build-arg "VERSION=${version}"
  --label org.opencontainers.image.title=rta
  --label "org.opencontainers.image.source=https://github.com/dynamic-entropy/rta"
  --label org.opencontainers.image.licenses=Apache-2.0
  --label "org.opencontainers.image.version=${version}"
  --sbom=true
  --provenance=mode=max
)

if [[ -n ${GITHUB_SHA:-} ]]; then
  if [[ ! $GITHUB_SHA =~ ^[0-9a-f]{40}$ ]]; then
    echo "invalid GITHUB_SHA" >&2
    exit 1
  fi
  args+=(--label "org.opencontainers.image.revision=${GITHUB_SHA}")
fi

case "$mode" in
  index)
    rm -rf "$dest"
    args+=(--output "type=oci,dest=${dest}" "$root")
    ;;
  push)
    args+=("${tag_args[@]}" --push "$root")
    ;;
esac

exec "${args[@]}"
