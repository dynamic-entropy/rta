#!/usr/bin/env bash
# Decide how to publish the tags on stdin.
#
# SHA_PRESENT=yes means ghcr.io/dynamic-entropy/rta:<commit> is already in
# the registry. Printing:
#
#   push
#   <every tag, sha first>
#
# builds and pushes a new index. Printing:
#
#   alias
#   <tags other than the commit sha>
#
# does not push. The caller may point those aliases at the existing image.
# :edge is rejected here; the edge job is the only thing that moves it.
set -euo pipefail

# shellcheck source=scripts/image-lib.sh
source "$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/image-lib.sh"

present=${SHA_PRESENT:?SHA_PRESENT is required}
case "$present" in
  yes|no) ;;
  *)
    echo "SHA_PRESENT must be yes or no" >&2
    exit 1
    ;;
esac

sha_ref=
others=()
while IFS= read -r tag || [[ -n $tag ]]; do
  [[ -z $tag ]] && continue
  if ! image_ref_ok "$tag"; then
    echo "refusing tag: ${tag}" >&2
    exit 1
  fi
  name=${tag##*:}
  if [[ $name == edge ]]; then
    echo "refusing to publish :edge from the image build" >&2
    exit 1
  fi
  if [[ $name =~ ^[0-9a-f]{40}$ ]]; then
    if [[ -n $sha_ref ]]; then
      echo "multiple commit sha tags" >&2
      exit 1
    fi
    sha_ref=$tag
  else
    others+=("$tag")
  fi
done

if [[ -z $sha_ref ]]; then
  echo "missing commit sha tag" >&2
  exit 1
fi

if [[ $present == no ]]; then
  printf 'push\n%s\n' "$sha_ref"
  if [[ ${#others[@]} -gt 0 ]]; then
    printf '%s\n' "${others[@]}"
  fi
else
  printf 'alias\n'
  if [[ ${#others[@]} -gt 0 ]]; then
    printf '%s\n' "${others[@]}"
  fi
fi
