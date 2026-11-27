#!/bin/sh
# Confirm the dev JetStream cluster has 3 peers and a meta leader.
# `make dev-smoke` runs this inside nats-box, where the nats CLI is installed.
set -eu

server="${NATS_URL:-nats://nats-1:4222}"
# The nats-box context is the RTA user. This report needs the system
# account, so these flags override that context. The password matches
# the bcrypt hash in deploy/dev/nats.conf.
user="${NATS_USER:-sys}"
password="${NATS_PASSWORD:-dev-sys-pass}"

i=0
while [ "$i" -lt 20 ]; do
  err=$(mktemp)
  if out=$(nats --server "$server" --user "$user" --password "$password" server report jetstream 2>"$err"); then
    if printf '%s\n' "$out" | grep -q "No cluster meta leader found"; then
      echo "jetstream meta leader missing; retrying" >&2
      rm -f "$err"
      i=$((i + 1))
      sleep 1
      continue
    fi
    # The RAFT meta group lists every peer. The leader row is marked yes.
    # Require each server name, not a line count: the summary and the
    # meta table both print names, so two peers can still produce three lines.
    leaders=$(printf '%s\n' "$out" | grep -c -E '[[:space:]]yes[[:space:]]' || true)
    if printf '%s\n' "$out" | grep -q "RAFT Meta Group Information" \
      && printf '%s\n' "$out" | grep -q "nats-1" \
      && printf '%s\n' "$out" | grep -q "nats-2" \
      && printf '%s\n' "$out" | grep -q "nats-3" \
      && [ "$leaders" -ge 1 ]; then
      printf '%s\n' "$out"
      rm -f "$err"
      exit 0
    fi
    echo "jetstream report did not show 3 peers with a meta leader; retrying" >&2
  else
    echo "nats server report jetstream failed:" >&2
    cat "$err" >&2
    if grep -q "system privileges" "$err"; then
      rm -f "$err"
      exit 1
    fi
  fi
  rm -f "$err"
  i=$((i + 1))
  sleep 1
done

echo "timed out waiting for a 3-peer JetStream meta group" >&2
exit 1
