"""An ordinary update of a running app, as FluxOS makes it, under writes.

Each member gets a new container about 30 seconds after the one before, whatever state that one is in. The lane runs
production's timers and members that ask FluxOS for their address and their app, as on a node.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import APP_NAME, BASE_NODES, EXTRA_NODES
from tests.helpers.dcs import etcd_cluster_id
from tests.helpers.flux_update import flux_update, new_container
from tests.helpers.lifecycle import cluster_with
from tests.helpers.measure import MeasuredRun, node_for_member

# A failover's bound at these timers: the leader key's ttl, and a promotion.
LONGEST_PAUSE = 45


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image):
    with cluster_with(project_dir, compose_cmd):
        yield


@pytest.mark.timeout(2400)
@pytest.mark.parametrize("loses", [(), ("etcd",)], ids=["etcd_mounted", "etcd_not_mounted"])
@pytest.mark.parametrize("primary", ["last", "first"])
def test_an_update_loses_nothing_and_pauses_no_longer_than_a_failover(cluster, project_dir, compose_cmd, pg_password, loses, primary):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    if not cluster._container("postgres-node1").exec_run(["sh", "-c", 'test -n "$MEMBER_ADDRESS"']).exit_code:
        pytest.fail("the members were given their addresses: run this lane with --found-by hostinfo")
    system_id, before = cluster.wait_for_pg_system_id("postgres-node1"), etcd_cluster_id(cluster, "postgres-node1")
    assert before is not None, "a healthy member's etcd does not answer"
    leader = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != leader]
    with MeasuredRun(cluster, pg_password, f"flux-update-{'bare' if loses else 'mounted'}-{primary}") as run:
        run.settle(5)
        flux_update(project_dir, compose_cmd, [leader, *replicas] if primary == "first" else [*replicas, leader], loses=loses,
                    recreated=lambda name: run.timeline.mark("recreated", member=name))
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=60)
    for name, node in BASE_NODES.items():
        assert cluster.wait_for_pg_system_id(name) == system_id
        said = cluster._container(name).exec_run(["sh", "-c", ". /etc/cluster_env; echo $APP_NAME $MEMBER_ADDRESS"]).output.decode().split()
        assert said == [APP_NAME, node.ip]
    assert etcd_cluster_id(cluster, "postgres-node1") == before, "etcd lost its quorum for good and was formed anew"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
        assert result.rto_seconds <= LONGEST_PAUSE, f"{result.writer} paused {result.rto_seconds} s"


def _replicas_a_commit_waits_for(cluster, node: str) -> int | None:
    out = cluster._container(node).exec_run(["curl", "-sk", "-m", "3", "https://127.0.0.1:8008/config"]).output
    try:
        return json.loads(out)["synchronous_node_count"]
    except (ValueError, KeyError):
        return None


@pytest.mark.timeout(2400)
def test_a_member_replaced_before_is_not_counted_in_a_later_update(cluster, mock_api, project_dir, compose_cmd):
    """The members remember the address of every one there ever was. One that has just started has not seen who is
    present: with the replaced one it counts four, of which a commit would wait for two replicas."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = node_for_member(cluster.get_leader())
    gone, stays = [n for n in BASE_NODES if n != leader]
    new = "test-node4"
    try:
        mock_api.set_nodes([cfg.ip for n, cfg in BASE_NODES.items() if n != gone] + [EXTRA_NODES[new].ip])
        cluster.kill_node(gone)
        cluster.spawn_fresh_node(new)
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        deadline = time.time() + 300
        while BASE_NODES[gone].ip in cluster.etcd_cmd(leader, "member", "list") or _replicas_a_commit_waits_for(cluster, leader) != 1:
            assert time.time() < deadline, "the cluster did not settle on its three members"
            time.sleep(5)
        remembered = cluster._container(stays).exec_run(["sh", "-c", "cat /var/lib/postgresql/data/*/.flux-agent/cluster.json"]).output.decode()
        assert BASE_NODES[gone].ip in remembered, "nobody remembers the replaced member: the case proves nothing"

        new_container(project_dir, compose_cmd, stays)
        seen: dict[int | None, int] = {}
        until = time.time() + 150  # its start, and two of its agent's cycles
        while time.time() < until:
            count = _replicas_a_commit_waits_for(cluster, leader)
            seen[count] = seen.get(count, 0) + 1
            time.sleep(1)
        cluster.wait_for_healthy(expected_members=3, timeout=300)
        assert set(seen) - {None} == {1}, f"replicas a commit waited for, by the seconds it did: {seen}"
    finally:
        cluster.cleanup_dynamic()
        mock_api.reset()
        cluster.start_node(gone)
