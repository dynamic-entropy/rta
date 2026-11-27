#!/usr/bin/env bash
# Exercise scripts/image-tags.sh and the publish tag check. No docker.
set -euo pipefail

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
tags=$root/scripts/image-tags.sh
buildx=$root/scripts/image-buildx.sh
repo=ghcr.io/dynamic-entropy/rta
sha=0123456789abcdef0123456789abcdef01234567
fail=0
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

ok() {
  local name=$1 ref=$2 want=$3
  local got rc
  set +e
  got=$(GITHUB_SHA="$sha" GITHUB_REF="$ref" bash "$tags" 2>"$tmp/err")
  rc=$?
  set -e
  if [[ $rc -ne 0 || $got != "$want" ]]; then
    echo "FAIL $name (exit $rc)" >&2
    cat "$tmp/err" >&2
    printf 'got: %s\nwant: %s\n' "$got" "$want" >&2
    fail=1
  fi
}

bad() {
  local name=$1 ref=$2 use_sha=${3:-$sha}
  local rc
  set +e
  GITHUB_SHA="$use_sha" GITHUB_REF="$ref" bash "$tags" >"$tmp/out" 2>"$tmp/err"
  rc=$?
  set -e
  if [[ $rc -eq 0 || -s $tmp/out ]]; then
    echo "FAIL $name: expected a clean rejection, exit $rc" >&2
    cat "$tmp/out" "$tmp/err" >&2
    fail=1
  fi
}

ok master refs/heads/master "$(printf '%s:%s\n%s:edge' "$repo" "$sha" "$repo")"
ok release refs/tags/v1.2.3 "$(printf '%s:%s\n%s:v1.2.3' "$repo" "$sha" "$repo")"
ok prerelease refs/tags/v1.2.3-rc.1 "$(printf '%s:%s\n%s:v1.2.3-rc.1' "$repo" "$sha" "$repo")"
ok zero refs/tags/v0.0.0 "$(printf '%s:%s\n%s:v0.0.0' "$repo" "$sha" "$repo")"
ok alpha refs/tags/v10.20.30-alpha-1 "$(printf '%s:%s\n%s:v10.20.30-alpha-1' "$repo" "$sha" "$repo")"

bad short-tag refs/tags/v1.2
bad one-component refs/tags/v1
bad leading-zero refs/tags/v01.2.3
bad trailing-dot refs/tags/v1.2.3-rc.
bad empty-pre refs/tags/v1.2.3-
bad build-meta refs/tags/v1.2.3+meta
bad vanilla refs/tags/vanilla
bad main refs/heads/main
bad pull refs/pull/1/merge
bad empty-ref ""
bad upper-sha refs/heads/master "0123456789ABCDEF0123456789ABCDEF01234567"
bad short-sha refs/heads/master "0123456789abcdef"

# A tag the publisher would refuse never reaches docker.
printf 'not-a-reference\n' >"$tmp/bad-tags"
set +e
bash_out=$(VERSION=abc123 bash "$buildx" push "$tmp/bad-tags" 2>&1)
bash_rc=$?
set -e
if [[ $bash_rc -eq 0 || $bash_out != *"refusing tag"* ]]; then
  echo "FAIL push rejects a bad tag before docker" >&2
  printf 'exit %s\n%s\n' "$bash_rc" "$bash_out" >&2
  fail=1
fi

if [[ $fail -ne 0 ]]; then
  exit 1
fi
echo "image tag tests passed"
