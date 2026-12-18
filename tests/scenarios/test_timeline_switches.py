"""A replica away through two promotions streams again when it returns.

A walsender serves the end of a historic timeline from the segment of the
next timeline, one timeline ahead only; with WAL archiving on, a promotion
renames the old timeline's last segment to ``.partial``. If two promotions
fall in one WAL segment, a replica still on the first timeline asks for a
file no member holds. Every promotion therefore starts a new segment, so no
two timeline switches share one.

One replica is stopped; the primary is killed twice with no writes in
between, so without that rule both failovers' switches fall in the segment
the stopped replica stopped in. (A switchover cannot show it: with archiving
on, a primary's clean shutdown switches segment.) Started again, the replica
must stream from the leader within a few minutes, far inside the agent's
15-minute re-clone.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import member_name, node_for_member

SEGMENT_BITS = 24  # 16 MB WAL segments


def _sh(cluster, node: str, script: str) -> str:
    out = cluster._container(node).exec_run(["sh", "-c", script])
    return out.output.decode(errors="replace").strip()


def _lsn(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def _fail_over_to(cluster, killed: str, successor: str) -> None:
    """Kill ``killed``, the primary, once ``successor`` may take over; wait until
    it leads, then start ``killed`` again as a replica."""
    candidate = member_name(BASE_NODES[successor].ip)
    # Under quorum commit Patroni promotes only a member /sync names.
    deadline = time.time() + 300
    while candidate not in cluster.synchronous_standbys():
        assert time.time() < deadline, f"{successor} was never named a synchronous standby"
        time.sleep(2)
    cluster._container(killed).kill()  # SIGKILL: a clean shutdown would switch segment
    deadline = time.time() + 300
    while cluster.get_leader() != candidate:
        assert time.time() < deadline, f"{successor} never became the primary"
        time.sleep(2)
    cluster.start_node(killed)
    cluster.wait_for_healthy(expected_members=2, timeout=300)


def _switch_points(cluster) -> list[tuple[int, int]]:
    """(timeline, switch LSN) of every timeline before the leader's."""
    # The insert timeline: pg_control's lags a promotion until the next checkpoint.
    timeline = cluster.exec_sql("SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)")[0][0]
    if timeline == "00000001":
        return []
    history = cluster.exec_sql(f"SELECT pg_read_file('pg_wal/{timeline}.history')")[0][0]
    points = []
    for line in history.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[0].isdigit():
            points.append((int(fields[0]), _lsn(fields[1])))
    return points


@pytest.mark.timeout(1800)
def test_replica_away_through_two_promotions_streams_again(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    system_id = cluster.get_pg_system_id("postgres-node1")
    first = node_for_member(cluster.get_leader())
    second, away = [n for n in BASE_NODES if n != first]
    before = len(_switch_points(cluster))

    # The replica stops having received everything the primary wrote.
    cluster.exec_sql("CHECKPOINT")
    deadline = time.time() + 60
    while True:
        written = _lsn(cluster.exec_sql("SELECT pg_current_wal_lsn()::text")[0][0])
        received = ((cluster.patroni_status(away) or {}).get("xlog") or {}).get("received_location") or 0
        if received >= written:
            break
        assert time.time() < deadline, f"{away} never received {written:X} (at {received:X})"
        time.sleep(1)
    _sh(cluster, away, "supervisorctl stop patroni")
    assert cluster.patroni_status(away) is None, f"{away}'s Patroni still answers"

    _fail_over_to(cluster, first, second)
    _fail_over_to(cluster, second, first)

    points = _switch_points(cluster)[before:]
    assert len(points) == 2, f"expected two new timeline switches, got {points}"
    # Precondition: the replica stopped in the segment of the first switch,
    # so it needs the end of that timeline from a segment both switches
    # would share without the rule.
    assert received >> SEGMENT_BITS == points[0][1] >> SEGMENT_BITS, (
        f"{away} stopped at {received:X}, outside the first switch's segment {points}: the case proves nothing")
    segments = [lsn >> SEGMENT_BITS for _, lsn in points]

    _sh(cluster, away, "supervisorctl start patroni")
    started = time.time()
    deadline = started + 300
    while (cluster.patroni_status(away) or {}).get("replication_state") != "streaming":
        if time.time() > deadline:
            refused = _sh(cluster, away, "grep -c 'has already been removed' /var/log/supervisor/patroni.err.log")
            pytest.fail(f"{away} did not stream within 300 s; switch segments {segments}, "
                        f"'already been removed' refusals: {refused}")
        time.sleep(5)
    assert segments[0] != segments[1], f"both switches fell in segment {segments[0]:X}"
    assert cluster.get_pg_system_id(away) == system_id
    assert "REPLICA RECLONE" not in _sh(cluster, away, "cat /var/log/supervisor/updater.out.log")
    cluster.wait_for_healthy(expected_members=3, timeout=300)
