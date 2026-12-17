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

import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member

CLIENT_SLACK = 15  # reconnect, proxy poll and connect timeouts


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


def _peers(node: str) -> list[str]:
    return [cfg.ip for name, cfg in BASE_NODES.items() if name != node]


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
        faults.partition(container, _peers(node))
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
    _restore(cluster, faults, node)
    _check_rpo(run, synchronous)
