"""Members whose etcd directory is no mount: it is empty in every new container.

FluxOS gives the members of an app a changed spec about 30 seconds apart, whatever state the one before is in. Each
member then comes back without etcd's state and joins as a learner, which has no vote until it is promoted.
"""
from __future__ import annotations

import json
import re
import subprocess
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from tests.helpers.cluster import BASE_NODES, PROJECT
from tests.helpers.layout import NO_CLUSTER
from tests.helpers.lifecycle import cluster_with
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.helpers.waiting import wait_until

# The interval of a deployment. The suite's own is five seconds, in which a learner hardly stays one.
SPEC = {"RECONCILE_INTERVAL_SECONDS": "60"}
CERTS = "/etc/ssl/cluster"
MEMBERS = (f"curl -sk --http1.1 -m 3 --cert {CERTS}/etcd/peer.crt --key {CERTS}/etcd/peer.key https://127.0.0.1:2380/members")
STATUS = (f"etcdctl --endpoints=https://127.0.0.1:2379 --cacert={CERTS}/ca/ca.crt --cert={CERTS}/etcd/client.crt "
          f"--key={CERTS}/etcd/client.key endpoint status -w json 2>/dev/null")
NODES = {cfg.ip: name for name, cfg in BASE_NODES.items()}


@pytest.fixture
def running(cluster, project_dir, compose_cmd, built_image):
    with cluster_with(project_dir, compose_cmd, "etcd-not-on-a-volume", {name: {"environment": SPEC} for name in BASE_NODES}):
        cluster.wait_for_healthy(expected_members=3, timeout=480)
        cluster.exec_sql("CREATE TABLE kept (v text)")
        cluster.exec_sql("INSERT INTO kept VALUES ('kept')")
        yield cluster


@pytest.fixture
def recreate(running, project_dir, compose_cmd):
    """recreate(name): a new container for this member, PostgreSQL's data kept and etcd's directory empty. The old one is
    killed, or with ``stopped`` stopped first, as FluxOS does."""
    def one(name: str, *, stopped: bool = False) -> None:
        if stopped:
            subprocess.run(["docker", "stop", "-t", "20", BASE_NODES[name].container_name], check=True, capture_output=True)
        subprocess.run(["docker", "rm", "-f", BASE_NODES[name].container_name], check=True, capture_output=True)
        subprocess.run(["docker", "volume", "rm", f"{PROJECT}_etcd_data{name[-1]}"], check=True, capture_output=True)
        subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", name], cwd=project_dir, check=True, capture_output=True)
    return one


def _members(cluster, name: str) -> dict[str, tuple[int, bool]]:
    """The members as this one's own etcd has them, with a quorum or without: each one's ID and whether it is a
    learner. Known by their addresses, since a member that has just joined is listed without a name."""
    out = cluster._container(name).exec_run(["sh", "-c", MEMBERS]).output
    try:
        listed = json.loads(out)
    except ValueError:
        return {}
    return {NODES[urlsplit(m["peerURLs"][0]).hostname]: (m["id"], bool(m.get("isLearner"))) for m in listed}


def _etcd_cluster(cluster, name: str) -> int | None:
    """The identity of the etcd cluster this member's etcd is of, or None while it does not answer."""
    try:
        answer = json.loads(cluster._container(name).exec_run(["sh", "-c", STATUS]).output)
    except ValueError:
        return None
    return answer[0]["Status"]["header"]["cluster_id"] if answer else None


def _in_one_etcd(cluster, name: str, other: str) -> bool:
    """Whether both run the same etcd cluster and the other one counts this member as a voter."""
    theirs = _etcd_cluster(cluster, other)
    return theirs is not None and _etcd_cluster(cluster, name) == theirs and _members(cluster, other).get(name, (0, True))[1] is False


def _assert_whole(cluster, system_id: str) -> None:
    """The rows and the database of before on every member, and every member known to each as present."""
    assert cluster.exec_sql("SELECT v FROM kept") == [("kept",)]
    assert {n: cluster.wait_for_pg_system_id(n) for n in BASE_NODES} == {n: system_id for n in BASE_NODES}
    present = "ETCD_VOTERS=" + ",".join(sorted(cfg.ip for cfg in BASE_NODES.values()))
    wait_until("not every member records all three as present", lambda: all(
        cluster._container(n).exec_run(["grep", "-qx", present, "/etc/cluster_env"]).exit_code == 0 for n in BASE_NODES), timeout=150)


def _patroni_waited(cluster, name: str) -> float:
    """Seconds from this container's first start to the moment its member went on to run Patroni."""
    container = cluster._container(name)
    first = re.search(r"^(\S+ \S+): version: ", container.logs().decode(errors="replace"), re.MULTILINE)
    went_on = re.findall(r"^PATRONI STARTING: (.+)$", container.exec_run(["cat", "/var/log/supervisor/patroni.out.log"]).output.decode(), re.MULTILINE)
    assert first and went_on, f"{name} did not come to start Patroni"
    begun = datetime.strptime(first[1], "%Y-%m-%d %H:%M:%S")
    return (datetime.strptime(" ".join(went_on[0].replace("UTC ", "").split()), "%a %b %d %H:%M:%S %Y") - begun).total_seconds()


def _replicas_first(cluster) -> list[str]:
    primary = node_for_member(cluster.get_leader())
    return [n for n in BASE_NODES if n != primary] + [primary]


def _rejoined(cluster, recreate, name: str, voter: str, *, votes: bool) -> None:
    """Recreate a member and wait until a voter lists it anew, by another ID than before: until it joins, the entry
    of its last container is still there. With ``votes``, until it was promoted too."""
    before = _members(cluster, voter)[name][0]
    recreate(name)

    def listed() -> bool:
        member_id, learns = _members(cluster, voter).get(name, (before, True))
        return member_id != before and not (votes and learns)
    wait_until(f"{name} did not join anew", listed, timeout=240, every=0.1)


def _goes_before_the_vote(cluster, recreate, learner: str, voter: str, goes: str) -> bool:
    """Take a voter down as soon as the recreated member has joined. Whether that one still had no vote then, as the
    voter that is left has it: its own etcd may have received nothing yet."""
    _rejoined(cluster, recreate, learner, voter, votes=False)
    subprocess.run(["docker", "kill", BASE_NODES[goes].container_name], check=True, capture_output=True)
    time.sleep(3)  # a promotion under way is applied or lost
    return _members(cluster, voter)[learner][1]


@pytest.mark.timeout(3000)
@pytest.mark.parametrize("promoted", [0, 1], ids=["the_first_still_a_learner", "the_first_promoted"])
def test_members_recreated_before_the_others_were_promoted_come_back(running, recreate, promoted):
    """Every member that votes loses its state while another is a learner. What is left never has a quorum again.
    A member asks for its vote as soon as it joins: where it had it before the next one was down, the cluster heals
    and the update starts again."""
    cluster = running
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    for _ in range(6):
        first, second, last = _replicas_first(cluster)
        if promoted:
            _rejoined(cluster, recreate, first, last, votes=True)
            learner, voter, goes = second, first, last
        else:
            learner, voter, goes = first, last, second
        reached = _goes_before_the_vote(cluster, recreate, learner, voter, goes)
        if reached:
            break
        recreate(goes)
        cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert reached, "each time the member had its vote before the next one was down: the case proves nothing"
    for name in ([last] if promoted else [second, last]):
        recreate(name)

    cluster.wait_for_healthy(expected_members=3, timeout=900)
    _assert_whole(cluster, system_id)


@pytest.mark.timeout(2400)
def test_an_update_that_recreates_a_member_every_30_seconds_keeps_etcd(running, recreate, pg_password):
    """Each member votes again before the next one goes, so etcd is never without a quorum for good. FluxOS starts a
    new container a second time about 11 seconds in. A member waits one ttl before it runs Patroni, for what its last
    one may have promised: from the container's first start, whatever the second one and the start-up take of it."""
    cluster = running
    before = _etcd_cluster(cluster, "postgres-node1")
    assert before is not None, "a healthy member's etcd does not answer"
    with MeasuredRun(cluster, pg_password, "etcd-not-on-a-volume") as run:
        run.settle(5)
        for turn in (1, 2):
            for name in _replicas_first(cluster):
                due = time.time() + 30
                recreate(name, stopped=True)
                run.timeline.mark("recreated", member=name, turn=turn)
                time.sleep(11)
                subprocess.run(["docker", "restart", "-t", "5", BASE_NODES[name].container_name], check=True, capture_output=True)
                time.sleep(max(0.0, due - time.time()))
            cluster.wait_for_healthy(expected_members=3, timeout=900)
            assert _etcd_cluster(cluster, "postgres-node1") == before, f"etcd lost its quorum for good and was formed anew in turn {turn}"
            ttl = int(cluster._container("postgres-node1").exec_run(["printenv", "PATRONI_TTL"]).output)
            waited = {name: _patroni_waited(cluster, name) for name in BASE_NODES}
            run.timeline.mark("waited before Patroni", ttl=ttl, **waited)
            assert all(ttl - 1 <= s <= ttl + 4 for s in waited.values()), f"seconds from a container's start to Patroni, at a ttl of {ttl}: {waited}"
        run.wait_for_writes_after(time.time(), timeout=60)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


def _volume(script: str, *volumes: str) -> None:
    mounts = [arg for i, name in enumerate(volumes) for arg in ("-v", f"{name}:/v{i}")]
    subprocess.run(["docker", "run", "--rm", *mounts, "alpine:3", "sh", "-ec", script], check=True, capture_output=True)


@pytest.mark.timeout(2400)
def test_a_member_whose_etcd_directory_is_from_before_the_rebuild_comes_back(running, project_dir, compose_cmd, request):
    """A mount taken out of the spec and put back later shows the directory as it was. etcd was formed anew in
    between: the state in it is of a cluster that is gone, under the name this member still has."""
    cluster = running
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    member = _replicas_first(cluster)[0]
    container, volume, old = BASE_NODES[member].container_name, f"{PROJECT}_etcd_data{member[-1]}", f"{PROJECT}_etcd_before"
    request.addfinalizer(lambda: subprocess.run(["docker", "volume", "rm", "-f", old], check=False, capture_output=True))
    before = _etcd_cluster(cluster, member)
    assert before is not None, "a healthy member's etcd does not answer"
    subprocess.run(["docker", "stop", "-t", "20", container], check=True, capture_output=True)
    _volume("cp -a /v0/. /v1/", volume, old)
    subprocess.run(["docker", "start", container], check=True, capture_output=True)
    cluster.wait_for_healthy(expected_members=3, timeout=480)

    cluster.lose_etcd(list(BASE_NODES))
    cluster.wait_for_healthy(expected_members=3, timeout=900)
    assert _etcd_cluster(cluster, member) not in (None, before), "etcd was not formed anew: the case proves nothing"

    subprocess.run(["docker", "rm", "-f", container], check=True, capture_output=True)
    _volume("find /v0 -mindepth 1 -delete; cp -a /v1/. /v0/; test -d /v0/member", volume, old)
    subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", member], cwd=project_dir, check=True, capture_output=True)
    others = [n for n in BASE_NODES if n != member]
    wait_until("the member does not vote in the cluster the others run",
               lambda: _in_one_etcd(cluster, member, others[0]),
               timeout=420, every=5)
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    _assert_whole(cluster, system_id)


@pytest.mark.timeout(2400)
@pytest.mark.parametrize("marks", [True, False], ids=["marked", "left_by_an_earlier_image"])
def test_an_old_etcd_directory_on_every_member_does_not_undo_acknowledged_writes(running, recreate, project_dir, compose_cmd, pg_password,
                                                                                request, marks):
    """etcd's mount goes out of the spec and comes back, each time in an update that recreates the members one after
    another. The directories are those of before: together they have a quorum, and name a leader and synchronous
    standbys of then. The update takes both standbys down before the primary, which acknowledges writes alone meanwhile.
    The leader of then goes second: it waits with its old lease when the last member completes the old quorum.

    An earlier image marks neither etcd's directory nor PostgreSQL's volume: without the marks, the update is the one
    that brings both the mount and the first image that would have left them."""
    cluster = running
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    old = {name: f"{PROJECT}_etcd_before{name[-1]}" for name in BASE_NODES}
    request.addfinalizer(lambda: subprocess.run(["docker", "volume", "rm", "-f", *old.values()], check=False, capture_output=True))
    leader_of_then = cluster.get_leader()
    # Copied from members at rest, as a container that is removed leaves its directory: the primary's last.
    order = _replicas_first(cluster)
    for name in order:
        subprocess.run(["docker", "stop", "-t", "30", BASE_NODES[name].container_name], check=True, capture_output=True)
        _volume("cp -a /v0/. /v1/", f"{PROJECT}_etcd_data{name[-1]}", old[name])
    subprocess.run(["docker", "start", *(BASE_NODES[n].container_name for n in order)], check=True, capture_output=True)
    cluster.wait_for_healthy(expected_members=3, timeout=480)

    # Out: every member recreated with an empty directory, and another primary than then.
    for name in _replicas_first(cluster):
        recreate(name)
        cluster.wait_for_healthy(expected_members=3, timeout=480)
    if cluster.get_leader() == leader_of_then:
        recreate(node_for_member(leader_of_then))
        cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert cluster.get_leader() != leader_of_then, "the primary is the one of then: the case proves nothing"

    primary, then = node_for_member(cluster.get_leader()), node_for_member(leader_of_then)
    other = next(n for n in BASE_NODES if n not in (primary, then))
    with MeasuredRun(cluster, pg_password, f"old-etcd-directories-{'marked' if marks else 'unmarked'}", first=BASE_NODES[primary].ip) as run:
        run.settle(10)
        for name in (other, then, primary):
            container, volume = BASE_NODES[name].container_name, f"{PROJECT}_etcd_data{name[-1]}"
            subprocess.run(["docker", "stop", "-t", "20", container], check=True, capture_output=True)
            subprocess.run(["docker", "rm", "-f", container], check=True, capture_output=True)
            _volume("find /v0 -mindepth 1 -delete; cp -a /v1/. /v0/; test -d /v0/member", volume, old[name])
            if not marks:
                _volume("rm /v0/.flux-etcd-mark.json /v1/.flux-etcd-mark.json", volume, f"{PROJECT}_postgres_data{name[-1]}")
            subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", name], cwd=project_dir, check=True, capture_output=True)
            run.timeline.mark("back on its old directory", member=name)
            run.settle(20)
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=120)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost {len(result.lost)} acknowledged writes: {result.lost[:20]}"
    for name in BASE_NODES:
        assert "etcd's directory is from earlier" in cluster._container(name).exec_run(
            ["sh", "-c", "cat /var/log/supervisor/etcd.*.log"]).output.decode(errors="replace"), f"{name} started on its old directory"
    _assert_whole(cluster, system_id)


NOT_MOUNTED = "etcd's directory /var/lib/etcd is not a mount"


def _without_etcd_mount(project_dir) -> Path:
    """An override that takes etcd's mount out of every member's spec."""
    path = project_dir / ".pytest_cache" / "no-etcd-mount.yml"
    path.write_text("services:\n" + "".join(
        f"  {name}:\n    volumes: !override\n      - postgres_data{name[-1]}:/var/lib/postgresql/data\n"
        f"      - ssl_certs{name[-1]}:/etc/ssl/cluster\n" for name in BASE_NODES))
    return path


@pytest.mark.timeout(2400)
def test_an_existing_cluster_runs_without_the_mount_and_no_new_cluster_is_created(running, project_dir, compose_cmd):
    cluster = running
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    bare = compose_cmd + ["-f", str(_without_etcd_mount(project_dir))]

    def compose(cmd: list[str], *args: str) -> None:
        subprocess.run(cmd + list(args), cwd=project_dir, check=True, capture_output=True)

    def said(name: str) -> str:
        return cluster._container(name).logs().decode(errors="replace")

    member = _replicas_first(cluster)[0]
    assert NOT_MOUNTED not in said(member), "a member with the mount warns of its absence"
    compose(bare, "up", "-d", "--no-deps", "--no-build", "--force-recreate", member)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert NOT_MOUNTED in said(member), "nothing tells the owner"
    _assert_whole(cluster, system_id)

    # The same spec as a new app: the volumes are empty, and no identity is expected.
    # Compose removes the volumes of the spec it is given, so etcd's go with the spec that names them.
    mounted = _without_pin(compose_cmd, project_dir)
    compose(mounted, "down", "-v", "--remove-orphans")
    compose(_without_pin(bare, project_dir), "up", "-d", "--no-build")
    reason = ["sh", "-c", f"grep -h \"creation blocked: {NOT_MOUNTED}\" /var/log/supervisor/etcd.err.log"]
    wait_until("no member says why no cluster is created",
               lambda: any(cluster._container(n).exec_run(reason).exit_code == 0 for n in BASE_NODES), timeout=300)
    for name in BASE_NODES:
        assert cluster._container(name).exec_run(["sh", "-ec", NO_CLUSTER]).exit_code == 0, f"{name} created a cluster"

    compose(mounted, "up", "-d", "--no-build")
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert cluster.wait_for_pg_system_id("postgres-node1") != system_id


def _without_pin(cmd: list[str], project_dir) -> list[str]:
    """The compose command without the identity the harness's own creation pinned."""
    pin, out, i = str(project_dir / ".pytest_cache" / "cluster-pin.json"), [], 0
    while i < len(cmd):
        if cmd[i:i + 2] == ["-f", pin]:
            i += 2
            continue
        out.append(cmd[i])
        i += 1
    return out
