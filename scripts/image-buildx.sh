#!/usr/bin/env bash
# Build the multi-arch image with an SBOM and mode=min provenance.
#
#   image-buildx.sh index <oci-tar>
#   image-buildx.sh push <tags-file>
#
# VERSION and SOURCE_DATE_EPOCH are required. PLATFORMS is fixed.
# push reads one image reference per line. If the commit-sha tag is already
# in the registry, this does not push a new index (that would move the tag).
# Other tags in the file, such as a semver release, are pointed at the
# existing image. :edge is rejected; scripts/image-edge.sh moves it.
#
# Provenance is mode=min. mode=max records a unique build invocation, so the
# index digest changes on every run even when the platform manifests do not.
set -euo pipefail

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
# shellcheck source=scripts/image-lib.sh
source "$root/scripts/image-lib.sh"

# Pinned scanner. stable-1 moved; the digest is that tag as resolved for this change.
sbom_generator=docker/buildkit-syft-scanner:stable-1@sha256:873a7458c3c8ac8e32c7b796c10e1600b07b963d2aa000a72a2d97aaaa2d6315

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
# Capture inspect fully. Piping it into awk that exits early delivers SIGPIPE
# and, with pipefail, fails the build before any image is produced.
inspect=$(docker buildx inspect "${builder_args[@]}")
driver=$(printf '%s\n' "$inspect" | awk '/^Driver:/ { print $2; exit }')
if [[ $driver != docker-container ]]; then
  echo "multi-arch export needs a docker-container builder (current: ${driver:-unknown})." >&2
  printf '%s\n' "$inspect" >&2
  exit 1
fi

args=(
  docker buildx build
)
if [[ -n ${BUILDX_BUILDER:-} ]]; then
  args+=(--builder "$BUILDX_BUILDER")
fi
epoch=${SOURCE_DATE_EPOCH:?SOURCE_DATE_EPOCH is required}
if [[ ! $epoch =~ ^[0-9]+$ ]]; then
  echo "invalid SOURCE_DATE_EPOCH: ${epoch}" >&2
  exit 1
fi

args+=(
  --file "$root/Dockerfile"
  --platform "linux/amd64,linux/arm64"
  --build-arg "VERSION=${version}"
  --build-arg "SOURCE_DATE_EPOCH=${epoch}"
  --label org.opencontainers.image.title=rta
  --label "org.opencontainers.image.source=https://github.com/dynamic-entropy/rta"
  --label org.opencontainers.image.licenses=Apache-2.0
  --label "org.opencontainers.image.version=${version}"
  --attest "type=sbom,generator=${sbom_generator}"
  --provenance=mode=min
)

if [[ -n ${GITHUB_SHA:-} ]]; then
  if [[ ! $GITHUB_SHA =~ ^[0-9a-f]{40}$ ]]; then
    echo "invalid GITHUB_SHA" >&2
    exit 1
  fi
  args+=(--label "org.opencontainers.image.revision=${GITHUB_SHA}")
fi

# True when ref is already a registry manifest. A missing manifest is false.
# Any other registry error aborts, so a blip cannot be mistaken for "unpublished"
# and cause a push that moves an existing tag.
image_already_published() {
  local ref=$1 err rc
  set +e
  err=$(docker buildx imagetools inspect "$ref" 2>&1 >/dev/null)
  rc=$?
  set -e
  if [[ $rc -eq 0 ]]; then
    return 0
  fi
  if grep -Eqi 'manifest unknown|name unknown|no such manifest|: not found' <<<"$err"; then
    return 1
  fi
  echo "cannot tell whether ${ref} is published: ${err}" >&2
  exit 1
}

case "$mode" in
  index)
    rm -rf "$dest"
    args+=(--output "type=oci,rewrite-timestamp=true,dest=${dest}" "$root")
    exec "${args[@]}"
    ;;
  push)
    sha_ref=
    for tag in "${tag_args[@]}"; do
      [[ $tag == -t ]] && continue
      name=${tag##*:}
      if [[ $name =~ ^[0-9a-f]{40}$ ]]; then
        sha_ref=$tag
      fi
    done
    if [[ -z $sha_ref ]]; then
      echo "missing commit sha tag" >&2
      exit 1
    fi
    present=no
    if image_already_published "$sha_ref"; then
      present=yes
    fi
    plan=$(SHA_PRESENT=$present bash "$root/scripts/image-publish-plan.sh" <"$dest")
    action=${plan%%$'\n'*}
    rest=${plan#*$'\n'}
    if [[ $rest == "$plan" ]]; then
      rest=
    fi
    case "$action" in
      alias)
        echo "${sha_ref} is already in the registry; not pushing a new index"
        if [[ -n $rest ]]; then
          while IFS= read -r tag; do
            [[ -z $tag ]] && continue
            if image_already_published "$tag"; then
              echo "${tag} already exists; leaving it"
            else
              docker buildx imagetools create --tag "$tag" "$sha_ref"
            fi
          done <<<"$rest"
        fi
        exit 0
        ;;
      push)
        names=
        while IFS= read -r tag; do
          [[ -z $tag ]] && continue
          names+="${names:+,}name=${tag}"
        done <<<"$rest"
        args+=(--output "type=registry,rewrite-timestamp=true,${names}" "$root")
        exec "${args[@]}"
        ;;
      *)
        echo "unexpected publish plan: ${action}" >&2
        exit 1
        ;;
    esac
    ;;
esac
