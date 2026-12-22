"""§7 #8, uneven links: members at different distances, as Flux places them.

Each topology gives every pair of members its own round-trip time and loss
(half the delay and the full loss on each side, 10 % jitter); the client's path
is not shaped. The topology's roles are laid over the members around the
current primary: in "primary-near" the primary is one of the close pair, in
"primary-far" it is the distant member. Each case runs a steady state (leader
changes, write latency, which member is the synchronous standby), then kills
the primary and records the failover: RTO, lost writes, and which member took
over.

Runs only with ``--network-matrix``. Each case first measures commit latency
on unshaped links (the box's own commit cost), then requires the shaped steady
commit latency to sit closer to the nearest replica's round trip than to the
next replica's.
"""
from __future__ import annotations

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link
from tests.helpers.measure import MeasuredRun, member_name, node_for_member

STEADY_SECONDS = 90
BASELINE_SECONDS = 30

# Pair RTT (ms) and loss (%) for roles a, b, c: a and b are "near" each other.
TOPOLOGIES = {
    "two-near-one-far": {("a", "b"): (15, 0), ("a", "c"): (110, 0), ("b", "c"): (110, 0)},
    "triangle": {("a", "b"): (20, 0), ("a", "c"): (80, 0), ("b", "c"): (150, 0)},
    "far-and-lossy": {("a", "b"): (15, 0), ("a", "c"): (150, 2), ("b", "c"): (150, 2)},
    "near-and-overseas": {("a", "b"): (20, 0), ("a", "c"): (165, 1), ("b", "c"): (180, 1)},
    "intercontinental": {("a", "b"): (90, 0), ("a", "c"): (180, 0), ("b", "c"): (250, 0)},
}
CASES = [pytest.param(t, where, id=f"{t}-primary-{where}") for t in TOPOLOGIES for where in ("near", "far")]


@pytest.fixture(autouse=True)
def _only_with_option(request):
    if not request.config.getoption("--network-matrix"):
        pytest.skip("network topologies run only with --network-matrix")


def _roles(primary_node: str, where: str) -> dict[str, str]:
    others = [n for n in BASE_NODES if n != primary_node]
    if where == "near":
        return {"a": primary_node, "b": others[0], "c": others[1]}
    return {"a": others[0], "b": others[1], "c": primary_node}


def _shape(faults, roles: dict[str, str], topology) -> dict:
    links: dict[str, dict[str, Link]] = {node: {} for node in roles.values()}
    described = {}
    for (x, y), (rtt, loss) in topology.items():
        nx, ny = roles[x], roles[y]
        link = Link(delay_ms=rtt / 2, jitter_ms=rtt / 20, loss_pct=loss)
        links[nx][BASE_NODES[ny].ip] = link
        links[ny][BASE_NODES[nx].ip] = link
        described[f"{nx}<->{ny}"] = {"rtt_ms": rtt, "loss_pct": loss}
    for node, peers in links.items():
        faults.shape_links(BASE_NODES[node].container_name, peers)
    return described


def _replica_rtts(primary_role: str, topology) -> dict[str, int]:
    """Each replica role's RTT to the primary's role."""
    return {(y if x == primary_role else x): rtt
            for (x, y), (rtt, _) in topology.items() if primary_role in (x, y)}


def _nearest(primary_role: str, topology) -> set[str]:
    """The replica roles with the lowest RTT to the primary's role."""
    rtts = _replica_rtts(primary_role, topology)
    best = min(rtts.values())
    return {r for r, rtt in rtts.items() if rtt == best}


def _commit_bound(baseline_p50: float, primary_role: str, topology) -> float:
    """Highest steady commit p50 that still follows the nearest replica.

    Halfway between the nearest and the next replica's RTT, above the unshaped
    baseline; with every replica equally far, 1.5 x that RTT.
    """
    rtts = sorted(set(_replica_rtts(primary_role, topology).values()))
    added = (rtts[0] + rtts[1]) / 2 if len(rtts) > 1 else rtts[0] * 1.5
    return baseline_p50 + added


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("topology_name,where", CASES)
def test_topology(cluster, faults, pg_password, topology_name, where):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    roles = _roles(primary, where)
    killed = None
    with MeasuredRun(cluster, pg_password, f"topology-{topology_name}-primary-{where}-baseline") as baseline:
        baseline.settle(BASELINE_SECONDS)
    try:
        links = _shape(faults, roles, TOPOLOGIES[topology_name])
        with MeasuredRun(cluster, pg_password, f"topology-{topology_name}-primary-{where}-steady") as steady:
            steady.extra.update(links=links, roles={r: member_name(BASE_NODES[n].ip) for r, n in roles.items()})
            steady.settle(STEADY_SECONDS)
            standby = cluster.synchronous_standbys()
            steady.extra["sync_standby"] = standby
            primary_role = "a" if where == "near" else "c"
            nearest = {member_name(BASE_NODES[roles[r]].ip) for r in _nearest(primary_role, TOPOLOGIES[topology_name])}
            steady.extra["nearest"] = sorted(nearest)
            steady.extra["patroni_primary_changes"] = sum(
                1 for e in steady.timeline.events if e.get("kind") == "member" and e.get("role") == "primary") - 1

        # A commit waits for the nearest replica: one round trip to it, not to
        # a farther one.
        baseline_p50 = baseline.results["direct"].latency_p50_ms
        p50 = steady.results["direct"].latency_p50_ms
        bound = _commit_bound(baseline_p50, primary_role, TOPOLOGIES[topology_name])
        assert p50 <= bound, (
            f"commit p50 {p50} ms over {bound} ms: baseline {baseline_p50} ms, "
            f"replica RTTs {_replica_rtts(primary_role, TOPOLOGIES[topology_name])}")

        leader = cluster.get_leader()
        killed = node_for_member(leader)
        with MeasuredRun(cluster, pg_password, f"topology-{topology_name}-primary-{where}-failover") as failover:
            failover.extra.update(links=links, killed=leader, sync_standby_before=cluster.synchronous_standbys())
            failover.settle(10)
            t_fault = failover.timeline.mark("fault", action="docker kill", member=leader)
            faults.kill(BASE_NODES[killed].container_name)
            failover.wait_for_writes_after(t_fault, timeout=600)
            failover.extra["new_primary"] = cluster.get_leader()
            failover.settle(10)
        for result in failover.results.values():
            assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    finally:
        for name, cfg in BASE_NODES.items():
            if cluster._container(name).status == "running":
                faults.heal(cfg.container_name)
        if killed is not None:
            faults.start(BASE_NODES[killed].container_name)
            faults.heal(BASE_NODES[killed].container_name)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
