#!/usr/bin/env bash
# Install redis-server on a GitHub Actions Ubuntu runner.
#
# Runner images ship third-party apt sources (e.g. packages.microsoft.com) that
# sometimes fail the index refresh (403, mirror sync). redis-server comes from
# the Ubuntu archive, so such a failure is tolerated with a warning; the
# install itself is what must succeed. Each round is retried with backoff, and
# the script fails loudly if redis-server still cannot be installed.
set -euo pipefail

attempts=3
for attempt in $(seq 1 "$attempts"); do
  if ! sudo DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 update; then
    echo "::warning::apt-get update reported errors (attempt $attempt/$attempts); continuing with the indexes it did fetch"
  fi
  if sudo DEBIAN_FRONTEND=noninteractive apt-get install -y redis-server; then
    break
  fi
  if [ "$attempt" -eq "$attempts" ]; then
    echo "::error::redis-server could not be installed after $attempts attempts"
    exit 1
  fi
  sleep $((attempt * 15))
done

# Fail here, not later in a test, if the binary is missing.
redis-server --version
