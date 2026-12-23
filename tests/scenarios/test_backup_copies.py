"""Every member holds the primary's dumps, and a failover keeps the dump schedule.

Run with the backup agent enabled on every member and a short interval:
``--etcd-env BACKUP_ENABLED=true --etcd-env BACKUP_INTERVAL_SECONDS=120``.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import node_for_member
from tests.helpers.waiting import wait_until

DIR = "/var/lib/postgresql/backups"
INTERVAL = 120
CHECK = 60  # the agent looks every minute


def _dumps(cluster, node: str) -> dict[str, str]:
    """name -> sha256 of the member's finished dumps."""
    out = cluster._container(node).exec_run(
        ["sh", "-c", f"cd {DIR} 2>/dev/null && sha256sum pgdumpall-*.sql.gz 2>/dev/null"]).output.decode()
    return {name: digest for digest, name in (line.split() for line in out.splitlines() if line.strip())}


def _dump_time(name: str) -> datetime:
    return datetime.strptime(name, "pgdumpall-%Y%m%dT%H%M%SZ.sql.gz").replace(tzinfo=timezone.utc)


@pytest.mark.timeout(1800)
def test_every_member_holds_the_primarys_dumps(cluster):
    enabled = cluster._container("postgres-node1").exec_run(["printenv", "BACKUP_ENABLED"]).output.decode().strip()
    if enabled != "true":
        pytest.skip("run with --etcd-env BACKUP_ENABLED=true --etcd-env BACKUP_INTERVAL_SECONDS=120")
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != primary]

    newest = wait_until("the primary took no dump", lambda: max(_dumps(cluster, primary), default=None), timeout=300, every=5)
    digest = _dumps(cluster, primary)[newest]
    for n in replicas:
        wait_until(f"{n} holds no copy of {newest}", lambda n=n: _dumps(cluster, n).get(newest) == digest, timeout=300, every=5)

    # A failover: the new primary's next dump follows the schedule of the newest dump it holds.
    cluster._container(primary).stop(timeout=10)
    new_primary = node_for_member(wait_until(
        "no member took over", lambda: (lambda l: l if l and node_for_member(l) != primary else None)(cluster.get_leader()),
        timeout=180, every=5))
    promoted_at = time.time()
    held = max(_dumps(cluster, new_primary))
    due = _dump_time(held).timestamp() + INTERVAL
    following = wait_until("the new primary took no dump",
                           lambda: next((d for d in sorted(_dumps(cluster, new_primary)) if d > held), None), timeout=600, every=5)
    taken = _dump_time(following).timestamp()
    assert taken >= due - 5, f"the new primary dumped at {following}, before {held} was an interval old"
    assert taken <= max(due, promoted_at) + CHECK + 60, f"{following} came long after it was due"

    # The old primary returns as a replica and copies the newest dump.
    cluster._container(primary).start()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    newest = max(_dumps(cluster, new_primary))
    digest = _dumps(cluster, new_primary)[newest]
    wait_until(f"{primary} holds no copy of {newest}", lambda: _dumps(cluster, primary).get(newest) == digest, timeout=300, every=5)
