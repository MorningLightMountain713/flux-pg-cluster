"""One link between two members is cut and the third still reaches both: the primary stays.

A member whose link to the member leading etcd is cut has an etcd without a
leader for as long as the cut lasts: the third member still hears the leader and
refuses to elect another. Its Patroni must use another member's etcd, or a healthy
primary stops because of one link. The link to the member that does not lead etcd
is cut as well: that etcd keeps its leader, and nothing may change either.

Each cut outlasts the leader key's TTL twice, so a primary that merely survives
until its next update is found out.

After a replica was replaced the only etcd left to the primary may be the new
member's, whose address its running Patroni must have learned.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.measure import MeasuredRun, member_name, node_for_member

CUT_SECONDS = 75
# A commit waits for one of two replicas; Patroni drops the one that is cut off within a few cycles.
LONGEST_GAP = 15
NEW = "test-node4"


def _etcd_status(cluster, node: str) -> tuple[int, int]:
    """(this member's ID, the leader it knows, 0 for none) as the member's own etcd answers."""
    status = json.loads(cluster.etcd_cmd(node, "endpoint", "status", "-w", "json"))[0]["Status"]
    return status["header"]["member_id"], status.get("leader", 0)


def _etcd_leader(cluster, members=BASE_NODES) -> str:
    ids = {n: _etcd_status(cluster, n) for n in members}
    leaders = {leader for _, leader in ids.values()}
    assert len(leaders) == 1, f"the members name different etcd leaders: {ids}"
    return next(n for n, (me, _) in ids.items() if me in leaders)


def _patroni_pid(cluster, node: str) -> str:
    pid = cluster._container(node).exec_run(["pgrep", "-o", "-f", "--", "-m patroni "]).output.decode().strip()
    assert pid.isdigit(), f"no Patroni runs on {node}: {pid}"
    return pid


def _patroni_etcd_hosts(cluster, node: str) -> list[str]:
    yml = cluster._container(node).exec_run(["cat", "/etc/patroni/patroni.yml"]).output.decode()
    return next(line for line in yml.splitlines() if line.strip().startswith("hosts:")).split(":", 1)[1].strip().split(",")


def _cut_one_link(cluster, faults, pg_password, name: str, primary: str, away: str, etcd_leader: str, members=BASE_NODES) -> None:
    """Cut the link between the primary and ``away`` for CUT_SECONDS: the primary stays, and writes go on."""
    primary_member = member_name(BASE_NODES[primary].ip)
    with MeasuredRun(cluster, pg_password, name, first=BASE_NODES[primary].ip) as run:
        run.settle(10)
        t_cut = run.timeline.mark("link cut", primary=primary, away=away, etcd_leader=etcd_leader)
        # From the far end: a partition drops both directions.
        faults.partition(members[away].container_name, [BASE_NODES[primary].ip])
        try:
            seen = []
            while time.time() < t_cut + CUT_SECONDS:
                seen.append(_etcd_status(cluster, primary)[1])
                time.sleep(5)
            run.extra["etcd_leader_seen_by_primary"] = seen
            me, leads = _etcd_status(cluster, etcd_leader)
        finally:
            t_heal = run.timeline.mark("healed")
            faults.heal(members[away].container_name)
        run.wait_for_writes_after(t_heal, timeout=300)
        run.settle(20)
        run.extra["leader_after"] = cluster.get_leader()
    cluster.wait_for_healthy(expected_members=3, timeout=300)

    # Preconditions: the member kept leading etcd, and the cut took the primary's etcd its leader exactly when it should.
    assert me == leads, f"{etcd_leader} lost etcd's leadership during the cut: the case proves nothing"
    without = sum(leader == 0 for leader in seen)
    if away == etcd_leader:
        assert without >= len(seen) - 2, f"the primary's etcd had a leader during the cut ({seen}): the case proves nothing"
    else:
        assert without == 0, f"the primary's etcd lost its leader ({seen})"

    demoted = run.timeline.first(member=primary_member, after=t_cut, role="replica")
    assert demoted is None, f"{primary} stopped being the primary {demoted['t'] - t_cut:.1f} s after the cut"
    assert run.extra["leader_after"] == primary_member
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
        assert result.rto_seconds <= LONGEST_GAP, f"{result.writer} could not write for {result.rto_seconds} s"


@pytest.mark.timeout(1200)
@pytest.mark.parametrize("cut", ["etcd-leader", "other-replica"])
def test_primary_keeps_running_when_one_link_is_cut(cluster, faults, pg_password, cut):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    # The agent keeps etcd's leader off the primary.
    deadline = time.time() + 120
    while (etcd_leader := _etcd_leader(cluster)) == primary:
        assert time.time() < deadline, "etcd's leader stayed on the primary"
        time.sleep(3)
    third = next(n for n in BASE_NODES if n not in (primary, etcd_leader))
    _cut_one_link(cluster, faults, pg_password, f"one-link-{cut}", primary,
                  etcd_leader if cut == "etcd-leader" else third, etcd_leader)


@pytest.mark.timeout(2400)
def test_primary_keeps_running_on_a_replacements_etcd(cluster, faults, mock_api, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    victim, stays = [n for n in BASE_NODES if n != primary]
    members = {n: cfg for n, cfg in BASE_NODES.items() if n != victim} | {NEW: EXTRA_NODES[NEW]}
    started = _patroni_pid(cluster, primary)
    try:
        mock_api.set_nodes([cfg.ip for cfg in members.values()])
        cluster.kill_node(victim)
        cluster.spawn_fresh_node(NEW)
        deadline = time.time() + 900
        while True:
            listed = cluster.etcd_cmd(primary, "member", "list")
            if member_name(BASE_NODES[victim].ip) not in listed and member_name(EXTRA_NODES[NEW].ip) in listed \
                    and all(line.endswith(", false") for line in listed.splitlines()):
                break
            assert time.time() < deadline, f"etcd membership did not move to the new member:\n{listed}"
            time.sleep(10)
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        want = {f"{cfg.ip}:2379" for n, cfg in members.items() if n != primary} | {"127.0.0.1:2379"}
        deadline = time.time() + 120
        while (hosts := set(_patroni_etcd_hosts(cluster, primary))) != want:
            assert time.time() < deadline, f"the agent gave Patroni {hosts}, not {want}"
            time.sleep(3)
        # The new member's etcd must be the only one left to the primary.
        deadline = time.time() + 120
        while (leads := _etcd_leader(cluster, members)) != stays:
            assert time.time() < deadline, f"{stays} never led etcd"
            cluster.etcd_cmd(leads, "move-leader", f"{_etcd_status(cluster, stays)[0]:x}")
            time.sleep(3)
        _cut_one_link(cluster, faults, pg_password, "one-link-after-replacement", primary, stays, stays, members)
        assert _patroni_pid(cluster, primary) == started, \
            "the primary's Patroni was restarted: the case proves nothing about a running one"
    finally:
        cluster.remove_fresh_node(NEW)
        mock_api.set_nodes([cfg.ip for cfg in BASE_NODES.values()])
