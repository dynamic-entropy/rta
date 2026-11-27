#!/usr/bin/env bash
# Print "move" when GITHUB_SHA is still master's tip, otherwise "skip".
# MASTER_SHA is that tip. No registry calls.
set -euo pipefail

sha=${GITHUB_SHA:?GITHUB_SHA is required}
master=${MASTER_SHA:?MASTER_SHA is required}

if [[ ! $sha =~ ^[0-9a-f]{40}$ || ! $master =~ ^[0-9a-f]{40}$ ]]; then
  echo "GITHUB_SHA and MASTER_SHA must be 40 lowercase hex digits" >&2
  exit 1
fi

if [[ $sha == "$master" ]]; then
  printf 'move\n'
else
  printf 'skip\n'
fi
