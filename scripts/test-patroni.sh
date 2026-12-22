#!/usr/bin/env bash
# Applies patches/patroni to the pinned Patroni release and runs Patroni's unit
# tests, the patches' own among them, and the fence driver's check.
# PATRONI_REPO names another clone to take the release from.
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
version="$(sed -n 's/^patroni.*==//p' "$repo/requirements-runtime.in")"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
git clone -q -c advice.detachedHead=false --depth 1 --branch "v$version" \
  "${PATRONI_REPO:-https://github.com/patroni/patroni.git}" "$work/patroni"
cd "$work/patroni"
git -c user.name=test -c user.email=test@localhost -c commit.gpgsign=false am -q "$repo"/patches/patroni/*.patch
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q -r requirements.txt 'psycopg[binary]' pytest flake8
"$work/venv/bin/flake8" --max-line-length 120 patroni tests "$repo/patroni-drivers"
"$work/venv/bin/python" -m pytest -q tests
PYTHONPATH="$work/patroni:$repo/patroni-drivers" "$work/venv/bin/python" "$repo/tests/runtime/check_flux_fence.py"
