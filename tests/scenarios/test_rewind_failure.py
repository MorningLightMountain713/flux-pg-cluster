"""A member whose pg_rewind cannot complete is cloned again from the leader.

The primary is partitioned, takes a write that waits for its quorum (so its
WAL runs past the point the others continue from), and is stopped once a new
leader has taken over. The WAL segment holding its latest checkpoint is then
removed, as a pg_rewind cut off part way leaves it, and the member is
started with the partition healed. It must come back as a replica of the same
cluster, cloned from the leader.

The old primary stops in one of two ways. ``fast``: a clean shutdown, so
pg_rewind runs and fails. ``immediate``: a crash, as its fence leaves it, so
its data needs crash recovery first, which PANICs without the removed segment;
that failure behind a leader on a newer timeline fails the rewind. Either way
Patroni removes the data and clones, well inside the agent's stuck window
(15 minutes), which stays the backstop.
"""
from __future__ import annotations

import threading
import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import PG_PORT, node_for_member

REJOIN_SECONDS = 600  # under the agent's 15-minute stuck window: Patroni's own clone


def _sh(cluster, node: str, script: str, user: str = "root") -> str:
    out = cluster._container(node).exec_run(["sh", "-c", script], user=user)
    return out.output.decode(errors="replace").strip()


@pytest.mark.timeout(REJOIN_SECONDS + 900)
@pytest.mark.parametrize("stop", ["fast", "immediate"])
def test_member_whose_rewind_fails_is_cloned_again(cluster, faults, pg_password, stop):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    system_id = cluster.get_pg_system_id("postgres-node1")
    old = node_for_member(cluster.get_leader())
    peers = [cfg.ip for name, cfg in BASE_NODES.items() if name != old]
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS rewind_probe (v int)")
    cluster.exec_sql("TRUNCATE rewind_probe")  # each stop mode runs on the same cluster

    def diverging_write():
        try:
            conn = psycopg2.connect(host=BASE_NODES[old].ip, port=PG_PORT, user="postgres", password=pg_password,
                                    dbname="postgres", sslmode="require", connect_timeout=10)
            with conn.cursor() as cur:
                cur.execute("INSERT INTO rewind_probe SELECT generate_series(1, 10000)")
                conn.commit()
        except psycopg2.Error:
            pass  # never acknowledged: the quorum is on the other side

    faults.partition(BASE_NODES[old].container_name, peers)
    try:
        threading.Thread(target=diverging_write, daemon=True).start()
        # The isolated member still answers the test with its own stale view,
        # so the new leader is read from the members it was cut off from.
        deadline = time.time() + 300
        new = None
        while new is None:
            new = next((n for n in BASE_NODES if n != old
                        and (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")), None)
            assert new is not None or time.time() < deadline, "no new leader while the primary was partitioned"
            time.sleep(2)
        with psycopg2.connect(host=BASE_NODES[new].ip, port=PG_PORT, user="postgres", password=pg_password,
                              dbname="postgres", sslmode="require", connect_timeout=10) as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO rewind_probe VALUES (-1)")  # the new leader's timeline moves on
        pg_ctl_stop = ("su postgres -c \"$(ls -d /usr/lib/postgresql/*/bin | tail -1)/pg_ctl stop -D $(" + DATA_DIR
                       + f") -m {stop}\" 2>/dev/null; true")
        if stop == "immediate":
            # Patroni frozen first, so it cannot shut PostgreSQL down cleanly; supervisord then kills it.
            faults.freeze_patroni(BASE_NODES[old].container_name)
            _sh(cluster, old, pg_ctl_stop + "; supervisorctl stop patroni")
        else:
            _sh(cluster, old, "supervisorctl stop patroni; sleep 2; " + pg_ctl_stop)
        state = _sh(cluster, old, f"D=$({DATA_DIR}); /usr/lib/postgresql/$(cat $D/PG_VERSION)/bin/pg_controldata $D"
                                  " | grep 'Database cluster state'")
        assert ("in production" in state) == (stop == "immediate"), f"stopped {stop}: {state}"
        control = _sh(cluster, old, f"D=$({DATA_DIR}); /usr/lib/postgresql/$(cat $D/PG_VERSION)/bin/pg_controldata $D")
        wal_file = next(line.split(":", 1)[1].strip() for line in control.splitlines()
                        if line.startswith("Latest checkpoint's REDO WAL file"))
        removed = _sh(cluster, old, f"D=$({DATA_DIR}); rm -v $D/pg_wal/{wal_file}")
        assert wal_file in removed, removed
    finally:
        faults.heal(BASE_NODES[old].container_name)
    _sh(cluster, old, "supervisorctl start patroni")

    cluster.wait_for_healthy(expected_members=3, timeout=REJOIN_SECONDS)
    assert cluster.get_pg_system_id(old) == system_id
    rewind = _sh(cluster, old, "grep -cE 'pg_rewind exit code=1|Failed to rewind|removing data directory|"
                               "Removing data directory' /var/log/supervisor/patroni.err.log")
    assert rewind not in ("", "0"), "the member rejoined without the rewind failing: the test proved nothing"
    if stop == "immediate":
        crash = _sh(cluster, old, "grep -c -e 'Crash recovery finished with code=-6' "
                                  "-e 'Crash recovery failed and the leader runs a newer timeline' "
                                  "/var/log/supervisor/patroni.err.log")
        assert crash not in ("", "0", "1"), "the crash recovery's PANIC did not fail the rewind: " + crash
    assert cluster.exec_sql("SELECT count(*) FROM rewind_probe WHERE v = -1") == [(1,)]
