"""A primary far from the others hands over to a near member, once, and not away from its clients.

Two members are 20 ms apart and the primary 165 and 180 ms from them. While
clients connect beside the primary it must stay. Once the only clients come in
through a near member's proxy, it must hand over to one of the near pair, lose
no acknowledged write, make commits faster, and stay there.

Run with --timers production and
--etcd-env PRIMARY_PLACEMENT_WORSE_FOR_SECONDS=60 --etcd-env PRIMARY_PLACEMENT_SECONDS_BETWEEN_HANDOVERS=60
(the interval so short that only the rule itself can keep it from moving on).
With --etcd-env PRIMARY_PLACEMENT=off as well, the primary must stay where it is.
"""
from __future__ import annotations

import re
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import member_name, node_for_member
from tests.helpers.topology import shape_topology, TOPOLOGIES

# Nine measurements, one per RECONCILE_INTERVAL_SECONDS (5), then the hold, then slack for slow cycles.
SETTLE_SECONDS = 45 + 60 + 75
HANDED_OVER = "elsewhere; handing over\n"
# Filling the WAL segment first, a piece per round trip over the long links.
FILL_SECONDS = 600


@pytest.fixture(autouse=True)
def _only_with_a_short_hold(request):
    if not any(e.startswith("PRIMARY_PLACEMENT_WORSE_FOR_SECONDS=") for e in request.config.getoption("--etcd-env")):
        pytest.skip("needs --etcd-env PRIMARY_PLACEMENT_WORSE_FOR_SECONDS=60")


def _sh(cluster, node: str, script: str, **kwargs):
    return cluster._container(node).exec_run(["bash", "-c", script], **kwargs)


def _out(cluster, node: str, script: str) -> str:
    return _sh(cluster, node, script).output.decode()


def _sql(cluster, node: str, sql: str) -> str:
    """Run SQL on a member's PostgreSQL over its socket, which admits only the postgres user."""
    done = cluster._container(node).exec_run(["psql", "-h", "/var/run/postgresql", "-U", "postgres", "-X", "-v", "ON_ERROR_STOP=1",
                                              "-At", "-c", sql], user="postgres")
    assert done.exit_code == 0, done.output.decode()
    return done.output.decode()


def _clients(cluster, node: str) -> str:
    return _sql(cluster, node, "select string_agg(host(client_addr), ',') from pg_stat_activity where query like '%pg_sleep(3000)%' "
                               "and pid <> pg_backend_pid()").strip()


def _hand_overs(cluster) -> int:
    return sum(_out(cluster, n, "cat /var/log/supervisor/updater.*.log").count(HANDED_OVER) for n in BASE_NODES)


def _commit_ms(cluster, node: str) -> float:
    """The median commit on the primary, from beside it over its socket."""
    _sql(cluster, node, "create table if not exists placement_latency (at timestamptz default now())")
    out = _out(cluster, node, "(echo '\\timing on'; for i in $(seq 11); do echo 'insert into placement_latency default values;'; done) "
                              "> /tmp/c.sql; chmod a+r /tmp/c.sql; su postgres -c 'psql -h /var/run/postgresql -X -q -f /tmp/c.sql'")
    times = sorted(float(t) for t in re.findall(r"Time: ([0-9.]+) ms", out))
    assert len(times) >= 11, out
    return times[len(times) // 2]


def _off(request) -> bool:
    return "PRIMARY_PLACEMENT=off" in request.config.getoption("--etcd-env")


@pytest.mark.timeout(1800)
def test_off_keeps_a_far_primary(request, cluster, faults):
    if not _off(request):
        pytest.skip("needs --etcd-env PRIMARY_PLACEMENT=off")
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    far = node_for_member(cluster.get_leader())
    near = [n for n in BASE_NODES if n != far]
    try:
        shape_topology(faults, {"a": near[0], "b": near[1], "c": far}, TOPOLOGIES["near-and-overseas"])
        assert _commit_ms(cluster, far) > 100, "the primary is not far from the others: the case proves nothing"
        time.sleep(2 * SETTLE_SECONDS + 60)
        assert cluster.get_leader() == member_name(BASE_NODES[far].ip), "the primary handed over with PRIMARY_PLACEMENT=off"
        assert _hand_overs(cluster) == 0
    finally:
        for name in BASE_NODES:
            faults.heal(BASE_NODES[name].container_name)


@pytest.mark.timeout(2700)
def test_a_far_primary_hands_over_once_and_not_away_from_its_clients(request, cluster, faults, pg_password):
    if _off(request):
        pytest.skip("PRIMARY_PLACEMENT=off")
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    far = node_for_member(cluster.get_leader())
    near = [n for n in BASE_NODES if n != far]
    password = f"export PGPASSWORD='{pg_password}'; "
    try:
        shape_topology(faults, {"a": near[0], "b": near[1], "c": far}, TOPOLOGIES["near-and-overseas"])

        # Clients beside the primary: an app's connection on this host.
        _sh(cluster, far, password + "exec psql -h 127.0.0.1 -U postgres -c 'select pg_sleep(3000)' -c x", detach=True)
        time.sleep(SETTLE_SECONDS)
        assert _clients(cluster, far) == "127.0.0.1", "the client beside the primary is not connected: the case proves nothing"
        assert cluster.get_leader() == member_name(BASE_NODES[far].ip), "the primary moved away from its clients"
        assert _hand_overs(cluster) == 0
        before = _commit_ms(cluster, far)

        # Its clients gone, a writer and an idle connection come in through a near member's proxy.
        _sql(cluster, far, "select pg_terminate_backend(pid) from pg_stat_activity where query like '%pg_sleep(3000)%' "
                           "and pid <> pg_backend_pid()")
        _sql(cluster, far, "create table placement (n int primary key)")
        proxied = password + "export PGHOST=127.0.0.1 PGPORT=5433 PGUSER=postgres PGCONNECT_TIMEOUT=5; "
        _sh(cluster, near[0], proxied + "while true; do psql -c 'select pg_sleep(3000)'; sleep 1; done", detach=True)
        _sh(cluster, near[0], proxied + "for i in $(seq 100000); do [ -e /tmp/stop ] && break; "
            "timeout 20 psql -X -q -v ON_ERROR_STOP=1 -c \"insert into placement values ($i)\" && echo \"$i $(date +%s.%N)\" "
            ">> /tmp/acked; done", detach=True)
        deadline = time.monotonic() + SETTLE_SECONDS + 60 + FILL_SECONDS
        while cluster.get_leader() == member_name(BASE_NODES[far].ip):
            assert time.monotonic() < deadline, "the far primary did not hand over"
            time.sleep(3)
        cluster.wait_for_healthy(expected_members=3, timeout=300)
        first = node_for_member(cluster.get_leader())
        assert first in near, f"handed over to {first}"
        after = _commit_ms(cluster, first)

        # Not back, and not on to the other near member.
        time.sleep(SETTLE_SECONDS + 60)
        assert cluster.get_leader() == member_name(BASE_NODES[first].ip), "the primary moved again"
        assert _hand_overs(cluster) == 1

        _sh(cluster, near[0], "touch /tmp/stop; sleep 25")
        acked = [line.split() for line in _out(cluster, near[0], "cat /tmp/acked").splitlines()]
        rows = set(_sql(cluster, first, "select n from placement").split())
        lost = [n for n, _ in acked if n not in rows]
        times = [float(t) for _, t in acked]
        gap = max(b - a for a, b in zip(times, times[1:]))
        print(f"placement: commit p50 {before:.1f} -> {after:.1f} ms, longest gap between acknowledged writes {gap:.1f} s, "
              f"{len(acked)} acknowledged, {len(lost)} lost")
        assert len(acked) > 50 and not lost, f"{len(acked)} acknowledged, lost {lost[:10]}"
        assert gap < 25, f"{gap:.0f} s without an acknowledged write"
        assert after < before - 100, f"a commit took {before:.0f} ms before and {after:.0f} ms after"
    finally:
        for name in BASE_NODES:
            _sh(cluster, name, "touch /tmp/stop")
            faults.heal(BASE_NODES[name].container_name)
