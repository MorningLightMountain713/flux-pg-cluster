"""§7 #4: losing one replica, then a second, in a cluster of three and of five.

Five members are three placed by compose and two spawned as FluxOS would add
them (the Flux API lists all five). Under the measured workload one replica
is killed, then a second; the write outage after each loss is recorded. No
acknowledged write may be lost in either size; with five members etcd keeps a
majority after both losses, so writes must continue. With three, the second
loss leaves etcd without a majority and the result records what follows.

Production timers; run with ``--timers production``.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.measure import MeasuredRun, member_name, node_for_member

HOLD_SECONDS = 120


@pytest.mark.timeout(3600)
@pytest.mark.parametrize("size", [3, 5])
def test_losing_two_replicas(cluster, faults, mock_api, pg_password, size):
    extra = list(EXTRA_NODES)[: size - len(BASE_NODES)]
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    killed: list[str] = []
    try:
        if extra:
            mock_api.set_nodes([cfg.ip for cfg in BASE_NODES.values()] + [EXTRA_NODES[n].ip for n in extra])
            for name in extra:
                cluster.spawn_fresh_node(name)
            cluster.wait_for_healthy(expected_members=size, timeout=900)
        leader = node_for_member(cluster.get_leader())
        victims = [n for n in BASE_NODES if n != leader][:2]
        with MeasuredRun(cluster, pg_password, f"member-loss-{size}") as run:
            run.extra["members"] = size
            run.settle(30)
            for i, victim in enumerate(victims, 1):
                t = run.timeline.mark("fault", action="docker kill", member=member_name(BASE_NODES[victim].ip), loss=i)
                faults.kill(BASE_NODES[victim].container_name)
                killed.append(victim)
                run.settle(HOLD_SECONDS)
                run.extra[f"leader_after_loss_{i}"] = cluster.get_leader()
                run.extra[f"writes_since_loss_{i}"] = {
                    w: sum(1 for op in writer.ops if op.ok and op.sent >= t) for w, writer in run.workload.writers.items()}
            for victim in killed:
                faults.start(BASE_NODES[victim].container_name)
            t_back = run.timeline.mark("replicas restarted")
            cluster.wait_for_healthy(expected_members=size, timeout=900)
            run.wait_for_writes_after(t_back, timeout=600)
            run.settle(10)
    finally:
        for victim in killed:
            if cluster._container(victim).status != "running":
                faults.start(BASE_NODES[victim].container_name)
        for name in extra:
            cluster.remove_fresh_node(name)
        if extra:
            mock_api.set_nodes([cfg.ip for cfg in BASE_NODES.values()])

    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    if size == 5:
        for writer, n in run.extra["writes_since_loss_2"].items():
            assert n > 0, f"{writer} wrote nothing after the second loss in a five-member cluster"
