#!/usr/bin/env bash
# Runs the cluster test suite from a container on the docker host.
#
# The repository is mounted at its own host path, because compose resolves bind
# mounts on the host, and the runner uses the host network so it reaches the
# cluster's addresses (172.20.0.0/16) as the host does. Arguments go to pytest.
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
docker build -q -t flux-pg-cluster-test-runner -f "$repo/tests/runner/Dockerfile" "$repo" >/dev/null
exec docker run --rm --network host \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$repo:$repo" -w "$repo" \
  -e PYTHONDONTWRITEBYTECODE=1 -e UBUNTU_MIRROR \
  flux-pg-cluster-test-runner python -m pytest "$@"
