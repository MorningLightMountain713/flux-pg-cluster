"""Measured failover: RTO and RPO for each fault, with a workload running throughout.

Each test injects one fault while two writers insert a numbered row every 100 ms
(through the proxy, and directly to the first writable member), then heals the
cluster and reads the rows back. RTO is a writer's longest gap between
acknowledged writes; RPO is its acknowledged writes missing afterwards. Every
run is written to test-results/ with the timeline of every member's role.

RTO is bounded by the Patroni timers in force: the leader key expires after
``ttl``, a replica notices within ``loop_wait``, the proxy within its 3 s poll.
Unless replication is asynchronous (``--replication off``) no acknowledged write
may be lost.
"""
from __future__ import annotations

import re
import time
from datetime import datetime

import pytest

from tests.helpers.cluster import BASE_NODES, peer_ips
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import MeasuredRun, node_for_member

CLIENT_SLACK = 15  # reconnect, proxy poll and connect timeouts
PROMOTION_BOUND = 5  # PostgreSQL's promotion, from the request to accepting connections
GONE_PEER_SECONDS = 5  # how long a member's WAL lookup waits for a member whose address no longer answers


@pytest.fixture
def timers(cluster):
    """The Patroni timers the members run, read from a member's environment."""
    env = dict(item.split("=", 1) for item in cluster._container("postgres-node1").attrs["Config"]["Env"])
    return {"ttl": int(env["PATRONI_TTL"]), "loop_wait": int(env["PATRONI_LOOP_WAIT"])}


@pytest.fixture
def synchronous(request):
    """Whether replication is synchronous (quorum or on): no acknowledged write may be lost."""
    from tests.conftest import replication_mode
    return replication_mode(request.config) != "off"


def _failover_bound(timers) -> float:
    return timers["ttl"] + 2 * timers["loop_wait"] + CLIENT_SLACK


def _promotion_seconds(cluster, node: str) -> float:
    """How long the latest promotion on ``node`` took, from PostgreSQL's log."""
    log = cluster._container(node).exec_run(["sh", "-c", "cat /var/log/supervisor/patroni.err.log"]).output.decode(errors="replace")
    stamp = r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) UTC"
    requested = re.findall(stamp + r" \[\d+\] LOG:  received promote request", log)
    ready = re.findall(stamp + r" \[\d+\] LOG:  database system is ready to accept connections", log)
    assert requested, f"{node} logged no promotion"
    start = datetime.strptime(requested[-1], "%Y-%m-%d %H:%M:%S.%f")
    after = [datetime.strptime(t, "%Y-%m-%d %H:%M:%S.%f") for t in ready]
    after = [t for t in after if t >= start]
    assert after, f"{node} never accepted connections after its promotion"
    return (after[0] - start).total_seconds()


def _check_promotion(cluster, run) -> None:
    node = node_for_member(cluster.get_leader())
    seconds = _promotion_seconds(cluster, node)
    run.extra["promotion_seconds"] = seconds
    assert seconds <= PROMOTION_BOUND, f"{node} took {seconds}s to promote"


def _check_rpo(run: MeasuredRun, synchronous: bool) -> None:
    if synchronous:
        for result in run.results.values():
            assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


def _restore(cluster, faults, node: str) -> None:
    container = BASE_NODES[node].container_name
    if cluster._container(node).status != "running":
        faults.start(container)
    cluster.wait_for_healthy(expected_members=3, timeout=480)


def test_kill_primary(cluster, faults, pg_password, timers, synchronous):
    """§7 #1: the primary's container is killed outright."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    with MeasuredRun(cluster, pg_password, "kill-primary") as run:
        run.settle(10)
        t_fault = run.timeline.mark("fault", action="docker kill", member=leader)
        faults.kill(BASE_NODES[node].container_name)
        run.wait_for_writes_after(t_fault, timeout=300)
        run.timeline.mark("writes resumed")
        run.settle(10)
    _restore(cluster, faults, node)
    for result in run.results.values():
        assert result.rto_seconds <= _failover_bound(timers), f"{result.writer} RTO {result.rto_seconds}s"
    _check_promotion(cluster, run)
    _check_rpo(run, synchronous)


def test_primary_stopped_and_gone(cluster, faults, pg_password, timers, synchronous):
    """The primary's Patroni is stopped, which stops PostgreSQL and gives the leader key back, and its container is
    gone the moment after, as when its node is taken down: another member takes over at once, while the old
    primary's address no longer answers. Its promotion asks the members for WAL three times in a row."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    with MeasuredRun(cluster, pg_password, "primary-stopped-and-gone") as run:
        run.settle(10)
        t_fault = run.timeline.mark("fault", action="supervisorctl stop patroni; docker kill", member=leader)
        assert cluster._container(node).exec_run(["supervisorctl", "stop", "patroni"]).exit_code == 0
        faults.kill(BASE_NODES[node].container_name)
        run.wait_for_writes_after(t_fault, timeout=300)
        run.timeline.mark("writes resumed")
        run.settle(10)
    _restore(cluster, faults, node)
    # No leader key to wait out: two cycles, and one WAL lookup that waits for the address that is gone.
    bound = 2 * timers["loop_wait"] + GONE_PEER_SECONDS + CLIENT_SLACK
    for result in run.results.values():
        assert result.rto_seconds <= bound, f"{result.writer} RTO {result.rto_seconds}s, bound {bound}s"
    _check_promotion(cluster, run)
    _check_rpo(run, synchronous)


def test_postmaster_crash(cluster, faults, pg_password, timers, synchronous):
    """§7 #2: PostgreSQL dies on the primary and Patroni keeps running."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    with MeasuredRun(cluster, pg_password, "postmaster-crash") as run:
        run.settle(10)
        t_fault = run.timeline.mark("fault", action="kill -9 postmaster", member=leader)
        faults.kill_postmaster(BASE_NODES[node].container_name)
        run.wait_for_writes_after(t_fault, timeout=600)
        run.timeline.mark("writes resumed")
        run.settle(10)
        run.extra["leader_after"] = cluster.get_leader()
    _restore(cluster, faults, node)
    _check_rpo(run, synchronous)


def _start_timeout(cluster, node: str) -> int:
    env = dict(item.split("=", 1) for item in cluster._container(node).attrs["Config"]["Env"])
    return int(env["PATRONI_PRIMARY_START_TIMEOUT"])


def test_primary_that_cannot_restart_fails_over(cluster, faults, pg_password, timers, synchronous):
    """§7 #2b: PostgreSQL dies on the primary and cannot start again (its control
    file unreadable): Patroni gives up the leader lock as the start fails, so
    another member takes over without waiting for primary_start_timeout."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    control = f"$({DATA_DIR})/global/pg_control"
    try:
        with MeasuredRun(cluster, pg_password, "unstartable-primary") as run:
            run.settle(10)
            t_fault = run.timeline.mark("fault", action="pg_control unreadable, kill -9 postmaster", member=leader)
            cluster._container(node).exec_run(["sh", "-c", f"chmod 000 {control}"])
            faults.kill_postmaster(BASE_NODES[node].container_name)
            run.wait_for_writes_after(t_fault, timeout=600)
            run.timeline.mark("writes resumed")
            run.settle(10)
            run.extra["leader_after"] = cluster.get_leader()
    finally:
        cluster._container(node).exec_run(["sh", "-c", f"chmod 600 {control}"])
    _restore(cluster, faults, node)
    assert run.extra["leader_after"] not in (None, leader), "no other member took over"
    for result in run.results.values():
        assert result.rto_seconds <= _failover_bound(timers), f"{result.writer} RTO {result.rto_seconds}s"
    _check_rpo(run, synchronous)


def test_primary_stuck_in_crash_recovery_fails_over_after_primary_start_timeout(cluster, faults, pg_password,
                                                                                 timers, synchronous):
    """§7 #2c: PostgreSQL dies on the primary and its crash recovery does not
    finish (the startup process is stopped): Patroni waits primary_start_timeout,
    then another member takes over."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    start_timeout = _start_timeout(cluster, node)
    stopped = ""
    try:
        with MeasuredRun(cluster, pg_password, f"recovery-stuck-primary-{start_timeout}s") as run:
            run.extra["primary_start_timeout"] = start_timeout
            run.settle(10)
            t_fault = run.timeline.mark("fault", action="kill -9 postmaster, stop the startup process", member=leader)
            stopped = faults.crash_with_stuck_recovery(BASE_NODES[node].container_name)
            run.timeline.mark("startup process stopped", pid=stopped)
            run.wait_for_writes_after(t_fault, timeout=start_timeout + 600)
            run.timeline.mark("writes resumed")
            run.settle(10)
            run.extra["leader_after"] = cluster.get_leader()
    finally:
        if stopped:
            faults.resume(BASE_NODES[node].container_name, stopped)
    _restore(cluster, faults, node)
    assert run.extra["leader_after"] not in (None, leader), "no other member took over"
    for result in run.results.values():
        assert result.rto_seconds >= start_timeout, f"{result.writer} RTO {result.rto_seconds}s: no wait"
        bound = start_timeout + 2 * timers["loop_wait"] + PROMOTION_BOUND + CLIENT_SLACK
        assert result.rto_seconds <= bound, f"{result.writer} RTO {result.rto_seconds}s, bound {bound}s"
    _check_rpo(run, synchronous)


def test_switchover(cluster, pg_password, synchronous):
    """§7 #9: a planned switchover to a named replica."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    # With synchronous replication Patroni switches over only to a synchronous standby.
    standbys = cluster.synchronous_standbys()
    assert not synchronous or standbys, "synchronous replication reports no synchronous standby"
    candidate = standbys[0] if synchronous else next(m for m in cluster.get_running_members() if m != leader)
    with MeasuredRun(cluster, pg_password, "switchover") as run:
        run.settle(10)
        t_fault = run.timeline.mark("switchover", leader=leader, candidate=candidate)
        output = cluster._container(node_for_member(leader)).exec_run(
            ["patronictl", "-c", "/etc/patroni/patroni.yml", "switchover",
             "--leader", leader, "--candidate", candidate, "--force"],
            user="postgres",
        )
        run.extra["patronictl"] = output.output.decode(errors="replace")[-2000:]
        run.wait_for_writes_after(t_fault, timeout=120)
        run.timeline.mark("writes resumed")
        run.settle(10)
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    assert cluster.get_leader() == candidate
    # Every acknowledged write survives a planned switchover, in either replication mode.
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


def test_partition_primary(cluster, faults, pg_password, timers, synchronous):
    """§7 #3: the primary loses its peers while clients can still reach it."""
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    leader = cluster.get_leader()
    node = node_for_member(leader)
    container = BASE_NODES[node].container_name
    # Clients try the partitioned primary first: the worst case, a client that
    # still reaches the isolated member.
    with MeasuredRun(cluster, pg_password, "partition-primary", first=BASE_NODES[node].ip) as run:
        run.settle(10)
        t_fault = run.timeline.mark("fault", action="partition from peers", member=leader)
        faults.partition(container, peer_ips(node))
        try:
            demoted = None
            deadline = time.time() + 300
            while time.time() < deadline and demoted is None:
                demoted = run.timeline.first(member=leader, after=t_fault, role="replica")
                time.sleep(1)
            run.extra["old_primary_demoted_after"] = demoted and round(demoted["t"] - t_fault, 3)
            run.wait_for_writes_after(t_fault, timeout=300)
            run.settle(20)
        finally:
            t_heal = run.timeline.mark("healed")
            faults.heal(container)
        run.wait_for_writes_after(t_heal, timeout=300)
        run.settle(20)
    _check_promotion(cluster, run)
    _restore(cluster, faults, node)
    _check_rpo(run, synchronous)
    # The partitioned primary takes no write it cannot confirm, so the outage
    # is the failover's: measured until writes resume, before the heal.
    for result in run.results.values():
        assert result.rto_seconds <= _failover_bound(timers), f"{result.writer} RTO {result.rto_seconds}s"
