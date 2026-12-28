"""A container that is told to stop has 10 seconds, on Flux as with Docker's default, before it is killed."""
from __future__ import annotations

import re
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.flux_update import new_container
from tests.helpers.measure import member_name, node_for_member

GIVEN = 10
KILLED = 137


def _stop(cluster, name: str) -> tuple[float, int]:
    """How long the container took to end, and its exit status."""
    container = cluster._container(name)
    began = time.time()
    container.stop(timeout=GIVEN)
    took = time.time() - began
    container.reload()
    return took, container.attrs["State"]["ExitCode"]


@pytest.mark.timeout(1200)
def test_a_primary_told_to_stop_hands_over_before_its_lease_ends(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    ttl = int(cluster._container(primary).exec_run(["printenv", "PATRONI_TTL"]).output or 30)
    others = [n for n in BASE_NODES if n != primary]
    began = time.time()
    took, status = _stop(cluster, primary)
    while not (new := next((n for n in others if cluster.runs_as_primary(n)), None)):
        assert time.time() - began < ttl + 60, "nobody took over"
        time.sleep(0.5)
    taken_over = time.time() - began
    said = cluster._container(primary).logs(tail=60).decode(errors="replace")
    stopped = re.findall(r"stopped: ([a-z-]+) ", said)
    print(f"ended after {took:.1f} s, status {status}; {new} leads after {taken_over:.1f} s; stopped in the order {stopped}")
    cluster.start_node(primary)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert status != KILLED, f"killed after {took:.1f} s"
    assert stopped[0] == "patroni" and stopped[-1] == "etcd", f"stopped in the order {stopped}"
    assert taken_over < ttl, f"{member_name(BASE_NODES[new].ip)} led after {taken_over:.1f} s: the leader key was left to its lease"


@pytest.mark.timeout(1200)
def test_a_container_that_has_only_started_ends_when_it_is_told_to(cluster, project_dir, compose_cmd):
    """FluxOS starts each new container a second time."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    replica = next(n for n in BASE_NODES if n != node_for_member(cluster.get_leader()))
    new_container(project_dir, compose_cmd, replica)
    time.sleep(1)
    said = cluster._container(replica).logs().decode(errors="replace")
    took, status = _stop(cluster, replica)
    cluster.start_node(replica)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    print(f"ended after {took:.1f} s, status {status}")
    assert "INITIALIZATION COMPLETE" not in said, "init had ended: the case proves nothing"
    assert status != KILLED and took < GIVEN / 2, f"ended after {took:.1f} s, status {status}"
