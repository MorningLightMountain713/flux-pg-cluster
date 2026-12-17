#!/usr/bin/env bash
# Pins requirements-runtime.in, with hashes, for the image's Python (Ubuntu 24.04: 3.12).
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
docker run --rm -v "$repo:/src" -w /src ghcr.io/astral-sh/uv:0.9-python3.12-bookworm-slim \
  uv pip compile requirements-runtime.in --generate-hashes --python-version 3.12 \
  --universal --no-header --output-file requirements-runtime.txt
sed -i '1i # Compiled from requirements-runtime.in by scripts/compile-requirements.sh; do not edit.' "$repo/requirements-runtime.txt"
