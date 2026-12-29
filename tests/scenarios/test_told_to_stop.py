"""A container that is told to stop has 10 seconds, on Flux as with Docker's default, before it is killed."""
from __future__ import annotations

import re
import threading
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.failsafe import ETCD_PORTS, _cut
from tests.helpers.flux_update import new_container
from tests.helpers.measure import member_name, node_for_member

GIVEN = 10
KILLED = 137
OUTLASTS_ETCD = 18  # seconds: etcd ends 10 s after it is told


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
@pytest.mark.parametrize("told", ["the container", "every process"])
def test_a_primary_whose_stop_is_slow_is_followed_as_soon_as_it_has_stopped(cluster, told):
    """The shutdown checkpoint is held back until the next renewal of the leader key is long overdue. A member asked
    then to keep out of the leader race would do so for the ttl, with the key given back meanwhile.

    Every process is told at once where a machine goes down: systemd ends a container's whole scope, and FluxOS stops
    the container a moment later. The member's own etcd is gone by the time the leader key is given back."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    container = cluster._container(primary)
    ttl, loop_wait, retry_timeout = (int(container.exec_run(["printenv", f"PATRONI_{name}"]).output) for name in ("TTL", "LOOP_WAIT", "RETRY_TIMEOUT"))
    held = OUTLASTS_ETCD if told == "every process" else loop_wait + retry_timeout / 4 + 2
    others = [n for n in BASE_NODES if n != primary]
    pid = container.exec_run(["pgrep", "-u", "postgres", "-f", "^postgres: .*checkpointer"]).output.decode().strip()
    assert pid.isdigit(), f"the checkpointer: {pid!r}"
    container.exec_run(["sh", "-c", f"trap '' TERM; kill -STOP {pid}; sleep {held}; kill -CONT {pid}"], detach=True)
    began = time.time()
    if told == "every process":
        container.exec_run(["sh", "-c", "kill -TERM -1; kill -TERM 1"], user="root")
        time.sleep(1)
    container.stop(timeout=60)
    took = time.time() - began
    while not (new := next((n for n in others if cluster.runs_as_primary(n)), None)):
        assert time.time() - began < held + ttl + 60, "nobody took over"
        time.sleep(0.5)
    taken_over = time.time() - began
    print(f"{told} told, checkpoint held {held:.1f} s; ended after {took:.1f} s; {new} leads after {taken_over:.1f} s")
    cluster.start_node(primary)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert took > held, "the stop was not slow: the case proves nothing"
    assert taken_over < held + ttl / 2, f"{member_name(BASE_NODES[new].ip)} led after {taken_over:.1f} s: it waited for a primary that had stopped"


@pytest.mark.timeout(1200)
@pytest.mark.parametrize("ends_by", ["a stop", "a switchover"])
def test_members_that_kept_out_for_a_primary_take_over_as_soon_as_it_is_done(cluster, faults, ends_by):
    """etcd fails the primary for as long as it takes until the members have promised to keep out of the leader race, and
    comes back. The primary ends soon after, well inside the ttl for which they promised."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = cluster.get_leader()
    primary = node_for_member(leader)
    container = cluster._container(primary)
    others = [n for n in BASE_NODES if n != primary]
    ttl = int(container.exec_run(["printenv", "PATRONI_TTL"]).output)

    def promised() -> list[str]:
        return [n for n in others if (cluster.patroni_status(n) or {}).get("failsafe_mode_is_active")]

    faults._in_netns(container.name, _cut([BASE_NODES[n].ip for n in others], ETCD_PORTS))
    try:
        cut = time.time()
        while len(promised()) < 2:
            assert time.time() - cut < ttl, "the members were not asked"
            time.sleep(0.5)
        since = time.time()
    finally:
        faults._in_netns(container.name, "iptables -F INPUT\niptables -F OUTPUT")
    time.sleep(7)  # the leader key is renewed again
    assert cluster.runs_as_primary(primary) and len(promised()) == 2, "the case is not set up"
    began = time.time()
    if ends_by == "a stop":
        ending = threading.Thread(target=container.stop, kwargs={"timeout": GIVEN})
    else:
        ending = threading.Thread(target=container.exec_run, args=(
            ["patronictl", "-c", "/etc/patroni/patroni.yml", "switchover", "--leader", leader, "--candidate",
             cluster.synchronous_standbys()[0], "--force"],), kwargs={"user": "postgres"})
    ending.start()
    while not (new := next((n for n in others if cluster.runs_as_primary(n)), None)):
        assert time.time() - began < 2 * ttl + 60, "nobody took over"
        time.sleep(0.5)
    taken_over = time.time() - began
    print(f"{ends_by}, {began - since:.1f} s after the promises: {new} leads after {taken_over:.1f} s")
    ending.join()
    if ends_by == "a stop":
        cluster.start_node(primary)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert taken_over < ttl / 2, f"{new} led after {taken_over:.1f} s: it waited its promise out"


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
