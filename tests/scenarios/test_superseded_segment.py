"""A replica never replays a former primary's WAL past the timeline switch.

A killed primary that comes back writes on its old timeline past the point
where the next timeline began (crash recovery, a clean shutdown) and archives
that timeline's last segment whole. A replica that needs the segment before
the new timeline's file of it is archived must not take the old one, or it
replays a branch the cluster never followed.

Replica C is stopped and replica B cut off from A; a row is inserted on primary A, so
its commit is written on A but never acknowledged; A is killed and B, which
never received it, is promoted. A restarts and archives its old timeline's
last segment with the row in it. The new timeline's copy of that segment is
taken out of every archive, as before it is archived. Started again, C must
stream again as the replica it was, only behind: no rewind, and no row the
leader does not hold. (Replaying past the switch, it serves the row until
PostgreSQL finds the next record's prev-link wrong and Patroni rewinds it; the
row's table is never written again, so no full-page image hides it first.)
"""
from __future__ import annotations

import threading
import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import member_name, node_for_member

ARCHIVE = "/var/lib/postgresql/data/wal-archive"
SEGMENT = 16 << 20


def _sh(cluster, node: str, script: str) -> str:
    out = cluster._container(node).exec_run(["sh", "-c", script])
    return out.output.decode(errors="replace").strip()


def _lsn(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def _segment_name(timeline: int, lsn: int) -> str:
    segno = lsn // SEGMENT
    per_log = (1 << 32) // SEGMENT
    return f"{timeline:08X}{segno // per_log:08X}{segno % per_log:08X}"


def _count_on(node: str, password: str, table: str) -> int:
    with psycopg2.connect(host=BASE_NODES[node].ip, port=5432, dbname="postgres", user="postgres",
                          password=password, sslmode="require", connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {table}")
            return cur.fetchone()[0]


@pytest.mark.timeout(1800)
def test_replica_never_replays_a_former_primary_past_the_switch(cluster, faults, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    system_id = cluster.get_pg_system_id("postgres-node1")
    first = node_for_member(cluster.get_leader())
    successor, away = [n for n in BASE_NODES if n != first]
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS superseded_probe (v int)")
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS superseded_follow (v int)")
    deadline = time.time() + 120
    while member_name(BASE_NODES[successor].ip) not in cluster.synchronous_standbys():
        assert time.time() < deadline, f"{successor} was never named a synchronous standby"
        time.sleep(2)

    # C stops having received everything, the table included.
    written = _lsn(cluster.exec_sql("SELECT pg_current_wal_lsn()::text")[0][0])
    deadline = time.time() + 60
    while (((cluster.patroni_status(away) or {}).get("xlog") or {}).get("received_location") or 0) < written:
        assert time.time() < deadline, f"{away} never received {written:X}"
        time.sleep(1)
    _sh(cluster, away, "supervisorctl stop patroni")

    # The row's commit is written on A and waits for a standby that never answers.
    # B is cut off at the network: a paused container's sockets still take data.
    faults.partition(BASE_NODES[successor].container_name, [BASE_NODES[first].ip])
    def insert():
        try:
            # Not in a with block, which opens a transaction: the wait would be its COMMIT's.
            conn = psycopg2.connect(host=BASE_NODES[first].ip, port=5432, dbname="postgres", user="postgres",
                                    password=pg_password, sslmode="require", connect_timeout=5)
            conn.autocommit = True
            conn.cursor().execute("INSERT INTO superseded_probe VALUES (1)")
        except psycopg2.Error:
            pass  # A is killed while the commit waits: never acknowledged
    writer = threading.Thread(target=insert, daemon=True)
    writer.start()
    # A commit that waits for a standby is written and flushed on A.
    waiting = ["psql", "-XAt", "-h", "/var/run/postgresql", "-U", "postgres", "-c",
               "SELECT state, wait_event, left(query, 60) FROM pg_stat_activity WHERE query ILIKE 'insert into superseded%'"]
    deadline = time.time() + 30
    while "|SyncRep|" not in (seen := cluster._container(first).exec_run(waiting, user="postgres").output.decode()):
        assert writer.is_alive(), f"the insert did not wait for a standby ({seen!r}): the case proves nothing"
        assert time.time() < deadline, f"the insert never reached its commit on {first}: {seen!r}"
        time.sleep(0.5)
    cluster._container(first).kill()
    faults.heal(BASE_NODES[successor].container_name)

    deadline = time.time() + 300
    while cluster.get_leader() != member_name(BASE_NODES[successor].ip):
        assert time.time() < deadline, f"{successor} never became the primary"
        time.sleep(2)
    timeline = cluster.exec_sql("SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)")[0][0]
    history = cluster.exec_sql(f"SELECT pg_read_file('pg_wal/{timeline}.history')")[0][0]
    old_tli, switch = [(int(f[0]), _lsn(f[1])) for f in (l.split() for l in history.splitlines()) if len(f) >= 2][-1]
    superseded = _segment_name(old_tli, switch)
    newer = _segment_name(int(timeline, 16), switch)

    cluster.start_node(first)
    cluster.wait_for_healthy(expected_members=2, timeout=600)
    assert cluster.exec_sql("SELECT count(*) FROM superseded_probe") == [(0,)], "the leader holds the unacknowledged row"
    # Precondition: A archived its old timeline's last segment whole.
    deadline = time.time() + 120
    while _sh(cluster, first, f"test -f {ARCHIVE}/{system_id}/{superseded} && echo yes") != "yes":
        assert time.time() < deadline, f"{first} never archived {superseded}: the case proves nothing"
        time.sleep(5)
    # The new timeline's copy of the segment is not archived yet.
    for node in (first, successor):
        _sh(cluster, node, f"rm -f {ARCHIVE}/{system_id}/{newer}")

    log = "/var/log/supervisor/patroni.err.log"
    rewinds = int(_sh(cluster, away, f"grep -c 'running pg_rewind from' {log} || true") or 0)
    _sh(cluster, away, "supervisorctl start patroni")
    deadline = time.time() + 300
    while (cluster.patroni_status(away) or {}).get("replication_state") != "streaming":
        assert time.time() < deadline, f"{away} did not stream within 300 s"
        time.sleep(5)
    # C follows the leader again ...
    cluster.exec_sql("INSERT INTO superseded_follow SELECT 0 FROM generate_series(1, 10)")
    deadline = time.time() + 120
    while True:
        try:
            followed = _count_on(away, pg_password, "superseded_follow")
        except psycopg2.Error:
            followed = None
        if followed == 10:
            break
        assert time.time() < deadline, f"{away} never replayed the leader's rows ({followed} of 10)"
        time.sleep(3)
    # ... as the replica it was: nothing replayed past the switch, nothing rewound.
    held = _count_on(away, pg_password, "superseded_probe")
    assert held == 0, f"{away} holds the unacknowledged row: it replayed {superseded} from {first}'s archive"
    prev_link = _sh(cluster, away, f"grep -c 'incorrect prev-link' {log} || true")
    assert prev_link in ("", "0"), f"{away} replayed WAL past the switch ({superseded}) and found the prev-link wrong"
    after = int(_sh(cluster, away, f"grep -c 'running pg_rewind from' {log} || true") or 0)
    assert after == rewinds, f"{away}, only behind, was rewound: it replayed {superseded} past the switch"
    assert cluster.get_pg_system_id(away) == system_id
