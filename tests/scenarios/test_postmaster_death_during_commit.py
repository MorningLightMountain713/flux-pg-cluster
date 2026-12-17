"""The postmaster dies while a backend waits for a synchronous commit.

Both replicas are paused, so a commit on the primary waits for a quorum
acknowledgement (wait event SyncRep). The postmaster is then killed and the
replicas resumed. The waiting backend must exit, so Patroni can start
PostgreSQL again on the same member and the cluster becomes healthy.
"""
from __future__ import annotations

import threading
import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import PG_PORT, node_for_member


def _sync_waiters(cluster, node: str) -> int:
    out = cluster._container(node).exec_run(
        ["psql", "-X", "-h", "/var/run/postgresql", "-At", "-c",
         "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'"], user="postgres")
    return int(out.output.decode().strip() or 0) if out.exit_code == 0 else 0


@pytest.mark.timeout(900)
def test_backend_waiting_for_synchronous_commit_exits_with_the_postmaster(cluster, faults, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != leader]
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS sync_commit_probe (v int)")

    def commit():
        try:
            conn = psycopg2.connect(host=BASE_NODES[leader].ip, port=PG_PORT, user="postgres",
                                    password=pg_password, dbname="postgres", sslmode="require", connect_timeout=10)
            with conn.cursor() as cur:
                cur.execute("INSERT INTO sync_commit_probe VALUES (1)")
                conn.commit()
        except psycopg2.Error:
            pass  # the postmaster dies under this commit

    paused = []
    try:
        for r in replicas:
            faults.pause(BASE_NODES[r].container_name)
            paused.append(r)
        writer = threading.Thread(target=commit, daemon=True)
        writer.start()
        deadline = time.time() + 30
        while _sync_waiters(cluster, leader) == 0:
            assert time.time() < deadline, "no backend ever waited for a synchronous commit"
            time.sleep(0.5)
        faults.kill_postmaster(BASE_NODES[leader].container_name)
        time.sleep(2)
    finally:
        for r in paused:
            faults.unpause(BASE_NODES[r].container_name)

    cluster.wait_for_healthy(expected_members=3, timeout=300)
    refused = cluster._container(leader).exec_run(
        ["grep", "-c", "pre-existing shared memory block", "/var/log/supervisor/patroni.err.log"])
    assert refused.output.decode().strip() in ("", "0"), \
        f"PostgreSQL could not start again {refused.output.decode().strip()} times: an old backend held its memory"
