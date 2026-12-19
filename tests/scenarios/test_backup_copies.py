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


def _wait(what: str, timeout: float, check):
    deadline = time.time() + timeout
    while not (found := check()):
        assert time.time() < deadline, what
        time.sleep(5)
    return found


@pytest.mark.timeout(1800)
def test_every_member_holds_the_primarys_dumps(cluster):
    enabled = cluster._container("postgres-node1").exec_run(["printenv", "BACKUP_ENABLED"]).output.decode().strip()
    if enabled != "true":
        pytest.skip("run with --etcd-env BACKUP_ENABLED=true --etcd-env BACKUP_INTERVAL_SECONDS=120")
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != primary]

    newest = _wait("the primary took no dump", 300, lambda: max(_dumps(cluster, primary), default=None))
    digest = _dumps(cluster, primary)[newest]
    for n in replicas:
        _wait(f"{n} holds no copy of {newest}", 300, lambda n=n: _dumps(cluster, n).get(newest) == digest)

    # A failover: the new primary's next dump follows the schedule of the newest dump it holds.
    cluster._container(primary).stop(timeout=10)
    new_primary = node_for_member(_wait("no member took over", 180,
                                        lambda: (lambda l: l if l and node_for_member(l) != primary else None)(
                                            cluster.get_leader())))
    promoted_at = time.time()
    held = max(_dumps(cluster, new_primary))
    due = _dump_time(held).timestamp() + INTERVAL
    following = _wait("the new primary took no dump", 600,
                      lambda: next((d for d in sorted(_dumps(cluster, new_primary)) if d > held), None))
    taken = _dump_time(following).timestamp()
    assert taken >= due - 5, f"the new primary dumped at {following}, before {held} was an interval old"
    assert taken <= max(due, promoted_at) + CHECK + 60, f"{following} came long after it was due"

    # The old primary returns as a replica and copies the newest dump.
    cluster._container(primary).start()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    newest = max(_dumps(cluster, new_primary))
    digest = _dumps(cluster, new_primary)[newest]
    _wait(f"{primary} holds no copy of {newest}", 300, lambda: _dumps(cluster, primary).get(newest) == digest)
