"""Each member's WAL archive stays within WAL_ARCHIVE_MAX_BYTES under a long workload.

The cluster runs with a small cap; the leader writes several times that much
WAL, and every member's archive, which keeps the WAL it writes or receives,
must still fit within the cap and one more segment while holding the newest
segments.
"""
from __future__ import annotations

import json
import subprocess
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import node_for_member

CAP = 128 << 20
SEGMENT = 16 << 20
ARCHIVE = "/var/lib/postgresql/data/wal-archive"


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image):
    override = project_dir / ".pytest_cache" / "wal-archive-cap.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {
        name: {"environment": {"WAL_ARCHIVE_MAX_BYTES": str(CAP)}} for name in BASE_NODES
    }}))
    previous = compose_cmd[:]
    compose_cmd[:] = previous + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        yield
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


def _sh(cluster, node: str, script: str) -> str:
    return cluster._container(node).exec_run(["sh", "-c", script]).output.decode(errors="replace").strip()


def _lsn_bytes(lsn: str) -> int:
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


@pytest.mark.timeout(1800)
def test_every_archive_stays_within_its_cap(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    system_id = cluster.get_pg_system_id("postgres-node1")
    leader = node_for_member(cluster.get_leader())
    first, start_lsn = cluster.exec_sql("SELECT pg_walfile_name(pg_current_wal_lsn()), pg_current_wal_lsn()::text")[0]
    start = _lsn_bytes(start_lsn)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS archive_cap_probe (v int, pad text)")
    while _lsn_bytes(cluster.exec_sql("SELECT pg_current_wal_lsn()::text")[0][0]) - start < 4 * CAP:
        cluster.exec_sql("INSERT INTO archive_cap_probe SELECT g, repeat('x', 400) FROM generate_series(1, 200000) g")
        cluster.exec_sql("TRUNCATE archive_cap_probe")
    cluster.exec_sql("SELECT pg_switch_wal()")
    last = cluster.exec_sql("SELECT pg_walfile_name(pg_current_wal_lsn() - 1)")[0][0]
    # The leader archived the last full segment: archiving kept up to the end.
    deadline = time.time() + 120
    while _sh(cluster, leader, f"test -f {ARCHIVE}/{system_id}/{last} && echo yes") != "yes":
        assert time.time() < deadline, f"the leader never archived {last}"
        time.sleep(5)
    time.sleep(30)  # replicas archive what they receive
    for node in BASE_NODES:
        used = int(_sh(cluster, node, f"du -sb {ARCHIVE} | cut -f1") or 0)
        segments = int(_sh(cluster, node, f"ls {ARCHIVE}/{system_id} | grep -cE '^[0-9A-F]{{24}}$'") or 0)
        assert segments, f"{node} archived nothing"
        # The first segment, four caps of WAL ago, was archived and pruned.
        assert _sh(cluster, node, f"test -e {ARCHIVE}/{system_id}/{first} || echo gone") == "gone", \
            f"{node} still holds {first}"
        assert used <= CAP + SEGMENT, f"{node}'s archive holds {used} bytes, cap {CAP}"
