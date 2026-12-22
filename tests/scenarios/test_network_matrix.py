"""§7 #8: the cluster across shaped links between members.

Every link between members gets the cell's round-trip time (half on each side,
with 10 % jitter) and loss (applied on each side, so a round trip sees about
twice the cell's figure). The client's own path is not shaped. Each cell runs:

1. Steady state for ``STEADY_SECONDS`` with the workload running: leader
   changes seen by Patroni and by etcd, and write latency (p50/p99).
2. The primary killed under the same links: failover RTO and lost writes.

Runs only with ``--network-matrix``; ``--timers`` and ``--synchronous`` select
the configuration under test, so the same cells compare timer sets and
replication modes.
"""
from __future__ import annotations

import itertools

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link
from tests.helpers.measure import MeasuredRun, node_for_member

RTT_MS = [1, 20, 50, 100, 200, 300]
LOSS_PCT = [0, 0.5, 1, 2, 5]
STEADY_SECONDS = 120

# Links longer than etcd's default election timeout is meant for.
FAR_RTT_MS = [400, 500, 700]
FAR_LOSS_PCT = [0, 2, 5]

CELLS = [pytest.param(rtt, loss, id=f"rtt{rtt}ms-loss{loss}pct")
         for rtt, loss in [*itertools.product(RTT_MS, LOSS_PCT), *itertools.product(FAR_RTT_MS, FAR_LOSS_PCT)]]


@pytest.fixture(autouse=True)
def _only_with_option(request):
    if not request.config.getoption("--network-matrix"):
        pytest.skip("network matrix runs only with --network-matrix")


def _shape_all(faults, link: Link) -> None:
    for name, cfg in BASE_NODES.items():
        faults.shape(cfg.container_name, [peer.ip for other, peer in BASE_NODES.items() if other != name], link)


def _etcd_leader_changes(cluster) -> dict[str, int | None]:
    return {name: cluster.etcd_leader_changes(name) for name in BASE_NODES}


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("rtt_ms,loss_pct", CELLS)
def test_network_cell(cluster, faults, pg_password, rtt_ms, loss_pct, request):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    link = Link(delay_ms=rtt_ms / 2, jitter_ms=rtt_ms / 20, loss_pct=loss_pct)
    from tests.conftest import replication_mode
    cell = f"rtt{rtt_ms}ms-loss{loss_pct}pct-{request.config.getoption('--timers')}-{replication_mode(request.config)}"
    killed = None
    try:
        _shape_all(faults, link)
        etcd_before = _etcd_leader_changes(cluster)
        with MeasuredRun(cluster, pg_password, f"network-steady-{cell}") as steady:
            steady.timeline.mark("shaped", rtt_ms=rtt_ms, loss_pct=loss_pct)
            steady.settle(STEADY_SECONDS)
            steady.extra["etcd_leader_changes"] = {
                name: (after - etcd_before[name]) if after is not None and etcd_before[name] is not None else None
                for name, after in _etcd_leader_changes(cluster).items()
            }
            steady.extra["patroni_primary_changes"] = sum(
                1 for event in steady.timeline.events if event.get("kind") == "member" and event.get("role") == "primary"
            ) - 1

        leader = cluster.get_leader()
        killed = node_for_member(leader)
        with MeasuredRun(cluster, pg_password, f"network-failover-{cell}") as failover:
            failover.settle(10)
            t_fault = failover.timeline.mark("fault", action="docker kill", member=leader)
            faults.kill(BASE_NODES[killed].container_name)
            failover.wait_for_writes_after(t_fault, timeout=600)
            failover.timeline.mark("writes resumed")
            failover.settle(10)
    finally:
        _heal_all_running(cluster, faults)
        if killed is not None:
            faults.start(BASE_NODES[killed].container_name)
            faults.heal(BASE_NODES[killed].container_name)
        cluster.wait_for_healthy(expected_members=3, timeout=600)


def _heal_all_running(cluster, faults) -> None:
    for name, cfg in BASE_NODES.items():
        if cluster._container(name).status == "running":
            faults.heal(cfg.container_name)
