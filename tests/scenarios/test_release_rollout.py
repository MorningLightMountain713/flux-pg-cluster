"""A release reaches a running cluster one member at a time, as FluxOS delivers it.

Apps name moving tags (``latest``, ``latest-pg15``); when a tag is pointed at a
new version, FluxOS redeploys each holder in turn and holds the next one until
the previous reports healthy. This test starts a cluster on the image a deployment
runs today (``--rollout-from-image``), with that image's own settings (no
``POSTGRES_MAJOR`` in the spec), then recreates each member on the image under
test with the workload running. ``wait`` is what FluxOS waits for before the
next member goes: ``healthy`` (the app's description carries ``waitHealthy:true``,
so FluxOS waits for Docker to report the member healthy) or ``started`` (no
token: the next member goes as soon as the previous container runs). Each
rollout starts as a migration does, by switching the running cluster to
quorum commit through its own Patroni.

Every member keeps its data and identity, etcd keeps its members, no
acknowledged write is lost, and once every member runs the new image the etcd
cluster runs the new etcd version.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import time

import docker
import pytest

from tests.helpers.access import ANYBODY, REPLICATION_BY_CERTIFICATE, wait_for_rules
from tests.helpers.cluster import BASE_NODES, ClusterManager, MOCK_API_URL, NODE_IMAGE
from tests.helpers.evidence import save_member_logs
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.helpers.mock_api import MockApiClient
from tests.helpers.timeline import RESULTS_DIR


@pytest.fixture(scope="module")
def rollout_images(request, docker_client, built_image):
    source = request.config.getoption("--rollout-from-image")
    if not source:
        pytest.skip("provide --rollout-from-image with the image a deployment runs today")
    old, new = docker_client.images.get(source), docker_client.images.get(NODE_IMAGE)
    assert old.id != new.id
    return old.id, new.id


# Every case starts from a fresh cluster on the old image, so these fixtures
# are per test rather than per module.
@pytest.fixture
def running_cluster(project_dir, compose_cmd, rollout_images, built_image):
    previous = compose_cmd[:]
    pin = project_dir / ".pytest_cache" / "cluster-pin.json"
    base = previous[:-2] if previous[-2:] == ["-f", str(pin)] else previous
    override = project_dir / ".pytest_cache" / "rollout-images.json"
    override.parent.mkdir(exist_ok=True)
    # The old image's own POSTGRES_MAJOR applies, as in a deployed spec.
    override.write_text(json.dumps({"services": {
        name: {"image": rollout_images[0], "environment": {"POSTGRES_MAJOR": ""}} for name in BASE_NODES
    }}))
    compose_cmd[:] = base + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        yield override
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


@pytest.fixture
def cluster(running_cluster, docker_client):
    manager = ClusterManager(docker_client)
    manager.wait_for_healthy(timeout=480)
    yield manager
    manager.cleanup_dynamic()


@pytest.fixture
def mock_api(running_cluster):
    api = MockApiClient(MOCK_API_URL)
    deadline = time.time() + 60
    while not api.health():
        if time.time() > deadline:
            raise TimeoutError("the mock Flux API did not start")
        time.sleep(1)
    return api


REJOIN_SECONDS = 15 * 60 + 600  # the agent's stuck window, then a clone


def _wait_docker_healthy(container, timeout: float) -> float:
    deadline = time.time() + timeout
    while time.time() < deadline:
        container.reload()
        health = container.attrs["State"].get("Health", {}).get("Status")
        if health == "healthy":
            return time.time()
        time.sleep(1)
    raise TimeoutError(f"{container.name} not healthy within {timeout}s: {container.attrs['State'].get('Health')}")


@pytest.mark.timeout(3600 + REJOIN_SECONDS)
@pytest.mark.parametrize("wait", ["healthy", "started"])
@pytest.mark.parametrize("order", ["replicas-first", "primary-first"])
def test_rollout_onto_release(request, cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password, order, wait):
    # A recreated container takes its logs with it: each member is stopped as
    # FluxOS stops it (Docker's 10 s, then SIGKILL), its logs, shutdown
    # included, saved, then it is recreated; kept when the case fails or with
    # --keep-logs.
    replaced = RESULTS_DIR / f"replaced-{request.node.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    passed = False
    try:
        _rollout(cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password, order, wait, replaced)
        passed = True
    finally:
        if passed and not request.config.getoption("--keep-logs"):
            shutil.rmtree(replaced, ignore_errors=True)


def _rollout(cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password, order, wait, replaced):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    # The migration's first step: quorum commit before the tag moves.
    cluster.switch_to_quorum_commit()
    system_id = cluster.get_pg_system_id("postgres-node1")
    members = cluster.etcd_cmd("postgres-node1", "member", "list")
    primary = node_for_member(cluster.get_leader())
    replicas = [name for name in BASE_NODES if name != primary]
    sequence = replicas + [primary] if order == "replicas-first" else [primary] + replicas

    config = json.loads(running_cluster.read_text())
    with MeasuredRun(cluster, pg_password, f"rollout-{order}-{wait}") as run:
        run.settle(10)
        for name in sequence:
            config["services"][name]["image"] = rollout_images[1]
            running_cluster.write_text(json.dumps(config))
            t_down = run.timeline.mark("redeploy", member=name)
            old = cluster._container(name)
            old.stop(timeout=10)
            old.reload()
            run.timeline.mark("stopped", member=name, exit_code=old.attrs["State"]["ExitCode"],
                              seconds=round(time.time() - t_down, 1))
            save_member_logs(old, replaced / name)
            subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                           cwd=project_dir, check=True, capture_output=True)
            if wait == "healthy":
                t_healthy = _wait_docker_healthy(cluster._container(name), timeout=900)
                run.timeline.mark("healthy", member=name, seconds=round(t_healthy - t_down, 1))
        for name in sequence:
            # A replica a fast rollout leaves stranded on another branch rejoins through the agent's stuck rule.
            _wait_docker_healthy(cluster._container(name), timeout=REJOIN_SECONDS)
            assert cluster.wait_for_pg_system_id(name) == system_id
        run.wait_for_writes_after(time.time(), timeout=600)
        run.settle(20)
        versions = {name: cluster._container(name).exec_run(["etcd", "--version"]).output.decode().split("\n")[0] for name in BASE_NODES}
        run.extra["etcd_versions"] = versions
        run.extra["etcd_cluster_version"] = cluster.etcd_cmd("postgres-node1", "endpoint", "status", "-w", "json")

    assert cluster.etcd_cmd("postgres-node1", "member", "list") == members
    assert all("3.6." in v for v in versions.values()), versions
    release = (project_dir / "VERSION").read_bytes().strip()
    for name in BASE_NODES:
        agent = cluster._container(name).exec_run(["/app/flux-agent", "version"])
        assert agent.exit_code == 0 and agent.output.strip() == release, f"{name} runs agent {agent.output!r}"
    assert '"version":"3.6.' in run.extra["etcd_cluster_version"].replace(" ", "")
    # An existing cluster keeps every login it takes. Its members show their certificate, and its own roles' passwords are SCRAM.
    wait_for_rules(cluster, "a cluster from production's image", lambda rules: ANYBODY in rules and REPLICATION_BY_CERTIFICATE in rules)
    stored = dict(cluster.exec_sql("SELECT rolname, left(rolpassword, 5) FROM pg_authid WHERE rolname IN ('postgres', 'replicator')"))
    assert stored == {"postgres": "SCRAM", "replicator": "SCRAM"}, stored
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


@pytest.mark.timeout(3600)
def test_quorum_commit_before_the_release_keeps_writes_the_primary_acknowledged_alone(
        request, cluster, faults, project_dir, compose_cmd, running_cluster, rollout_images, pg_password):
    """The migration's first step (quorum commit, set through the running cluster's own Patroni) keeps every
    acknowledged write through a rollout that replaces a primary its replicas have fallen behind: the primary is cut
    from both replicas with the workload running, then replaced first, as FluxOS may replace it."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.switch_to_quorum_commit()
    primary = node_for_member(cluster.get_leader())
    replicas = [name for name in BASE_NODES if name != primary]
    config = json.loads(running_cluster.read_text())
    replaced = RESULTS_DIR / f"replaced-{request.node.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    with MeasuredRun(cluster, pg_password, "quorum-before-release") as run:
        run.settle(10)
        run.timeline.mark("primary cut from its replicas", member=primary)
        faults.partition(BASE_NODES[primary].container_name, [BASE_NODES[name].ip for name in replicas])
        run.settle(15)
        # The cut goes with the container: its network namespace is not reused.
        config["services"][primary]["image"] = rollout_images[1]
        running_cluster.write_text(json.dumps(config))
        run.timeline.mark("redeploy", member=primary)
        old = cluster._container(primary)
        old.stop(timeout=10)
        save_member_logs(old, replaced / primary)
        subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", primary],
                       cwd=project_dir, check=True, capture_output=True)
        _wait_docker_healthy(cluster._container(primary), timeout=900)
        run.wait_for_writes_after(time.time(), timeout=600)
        run.settle(20)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    if not request.config.getoption("--keep-logs"):
        shutil.rmtree(replaced, ignore_errors=True)


ROOT = "/var/lib/postgresql/data"


def _sh(cluster, node: str, script: str) -> str:
    """The script's output; empty while the member's container is not running."""
    try:
        return cluster._container(node).exec_run(["sh", "-c", script]).output.decode(errors="replace").strip()
    except docker.errors.APIError:
        return ""


@pytest.mark.timeout(3600)
def test_rollout_converts_the_layout(request, cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password):
    """Production's clusters hold their data at the volume's root. Once every
    member runs the release, each moves into pg<major>/ in turn (one killed in
    the middle of its turn and started again), every member archives, and no
    acknowledged write is lost."""
    replaced = RESULTS_DIR / f"replaced-{request.node.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    _rollout(cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password,
             "replicas-first", "healthy", replaced)
    major = _sh(cluster, "postgres-node1", f"cat {ROOT}/PG_VERSION {ROOT}/pg*/PG_VERSION 2>/dev/null | head -1")
    assert major.isdigit(), major

    killed = None
    with MeasuredRun(cluster, pg_password, "layout-conversion") as run:
        run.settle(10)
        deadline = time.time() + 1500
        while True:
            if killed is None:
                for n in BASE_NODES:
                    log = _sh(cluster, n, "cat /var/log/supervisor/updater.out.log")
                    if "LAYOUT CONVERSION" in log and "conversion lease released" not in log:
                        killed = n
                        run.timeline.mark("killed while converting", member=n, moved="layout: moved" in log)
                        cluster._container(n).kill()
                        time.sleep(3)
                        cluster._container(n).start()
                        break
            at_root = [n for n in BASE_NODES if _sh(cluster, n, f"test -f {ROOT}/PG_VERSION && echo root") == "root"]
            if not at_root:
                break
            assert time.time() < deadline, f"{at_root} still hold their data at the root"
            time.sleep(1 if killed is None else 5)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(20)
    assert killed is not None, "no member was seen converting: the case proves nothing"
    # A member starts its conversion only while its data is at the root.
    for n in BASE_NODES:
        assert "LAYOUT CONVERSION" in _sh(cluster, n, "cat /var/log/supervisor/updater.out.log"), \
            f"{n} never converted: the case proves nothing for it"
    _assert_converted(cluster, run, major, cluster.wait_for_pg_system_id("postgres-node1"))


def _wait_until_none_at_root(cluster, timeout: int) -> None:
    deadline = time.time() + timeout
    while at_root := [n for n in BASE_NODES if _sh(cluster, n, f"test -f {ROOT}/PG_VERSION && echo root") == "root"]:
        assert time.time() < deadline, f"{at_root} still hold their data at the root"
        time.sleep(5)


def _assert_converted(cluster, run, major: str, system_id: str) -> None:
    """Every member runs from pg<major>/ as the same cluster, archives, and no
    acknowledged write was lost."""
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    cluster.exec_sql("SELECT pg_switch_wal()")
    for n in BASE_NODES:
        assert _sh(cluster, n, f"test -f {ROOT}/pg{major}/PG_VERSION && echo yes") == "yes", f"{n} is not in pg{major}/"
        assert cluster.wait_for_pg_system_id(n) == system_id, f"{n} changed identity"
        assert _sh(cluster, n, "runuser -u postgres -- psql -XAt -h /var/run/postgresql -c 'SHOW archive_mode'") == "always", n
    deadline = time.time() + 180
    while not all(_sh(cluster, n, f"ls {ROOT}/wal-archive/*/ 2>/dev/null | grep -c '^[0-9A-F]\\{{24\\}}$'") not in ("", "0")
                  for n in BASE_NODES):
        assert time.time() < deadline, "a converted member archives nothing"
        time.sleep(10)


# What a member stopped between two renames of its move leaves on its volume:
# the journal naming the target, and the entries before the stop (the agent
# renames them in byte order) already inside it.
HALF_MOVE = f"""
cd {ROOT}
test -f PG_VERSION
major=$(cat PG_VERSION)
echo "pg$major" > .flux-layout-move
mkdir "pg$major"
chown --reference=. "pg$major"
chmod 700 "pg$major"
ls -A | grep -vx -e .flux-layout-move -e "pg$major" | LC_ALL=C sort > /tmp/entries
total=$(wc -l < /tmp/entries)
head -n $((total / 2)) /tmp/entries | while IFS= read -r entry; do mv -- "$entry" "pg$major/"; done
echo "moved $((total / 2)) of $total entries"
"""


@pytest.mark.timeout(3600)
def test_rollout_finishes_an_interrupted_move(request, cluster, docker_client, project_dir, compose_cmd, running_cluster,
                                               rollout_images, pg_password):
    """A member stopped part-way through moving into pg<major>/ finishes the
    move when it next starts, and rejoins as the same cluster."""
    replaced = RESULTS_DIR / f"replaced-{request.node.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    _rollout(cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password,
             "replicas-first", "healthy", replaced)
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    major = _sh(cluster, "postgres-node1", f"cat {ROOT}/PG_VERSION {ROOT}/pg*/PG_VERSION 2>/dev/null | head -1")
    assert major.isdigit(), major

    with MeasuredRun(cluster, pg_password, "interrupted-move") as run:
        run.settle(5)
        # A replica that has not begun its own conversion: while it is down the
        # cluster is not healthy, so no other member begins one.
        target = None
        deadline = time.time() + 300
        while target is None:
            for n in BASE_NODES:
                info = cluster.patroni_status(n) or {}
                if (info.get("role") == "replica"
                        and _sh(cluster, n, f"test -f {ROOT}/PG_VERSION && echo root") == "root"
                        and "LAYOUT CONVERSION" not in _sh(cluster, n, "cat /var/log/supervisor/updater.out.log")):
                    target = n
                    break
            else:
                assert time.time() < deadline, "no replica was left at the root: the case proves nothing"
                time.sleep(1)
        container = cluster._container(target)
        container.stop(timeout=10)
        run.timeline.mark("stopped before converting", member=target)
        moved = docker_client.containers.run(
            container.image, entrypoint=["sh", "-ec", HALF_MOVE], user="root",
            volumes_from=[container.id], remove=True, network_mode="none",
        ).decode(errors="replace").strip()
        run.timeline.mark("half moved", member=target, detail=moved)
        container.start()
        try:
            _wait_docker_healthy(container, timeout=600)
        except TimeoutError:
            pytest.fail(f"{target} did not start from its half-moved volume: {moved}")
        _wait_until_none_at_root(cluster, 1500)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(20)
    logs = container.logs().decode(errors="replace")
    assert f"finished moving the cluster into {ROOT}/pg{major}" in logs, f"{target} did not finish its move: {moved}"
    # Its agent may have begun a conversion as the container stopped (a cycle can start between the check above
    # and the stop); only a move by the agent itself would leave the case proving nothing.
    assert "layout: moved PostgreSQL" not in _sh(cluster, target, "cat /var/log/supervisor/updater.out.log"), \
        f"{target} was moved by its agent, not by its start: the case proves nothing"
    assert _sh(cluster, target, f"test -e {ROOT}/.flux-layout-move && echo left") == "", f"{target} kept its journal"
    _assert_converted(cluster, run, major, system_id)


def _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, name: str, image: str) -> None:
    config = json.loads(running_cluster.read_text())
    config["services"][name]["image"] = image
    running_cluster.write_text(json.dumps(config))
    run.timeline.mark("redeploy", member=name, image=image[:19])
    cluster._container(name).stop(timeout=10)
    subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                   cwd=project_dir, check=True, capture_output=True)


def _pg_tree(cluster, docker_client, name: str) -> str:
    """The member's data directory, listed from its volumes whether or not
    the member runs: every name two levels down."""
    container = cluster._container(name)
    return docker_client.containers.run(
        "alpine", ["sh", "-c", f"cd {ROOT} && find . -maxdepth 2 | LC_ALL=C sort"],
        volumes_from=[container.id], remove=True, network_mode="none",
    ).decode(errors="replace")


@pytest.mark.timeout(5400)
def test_rollback_after_conversion_keeps_the_data(request, cluster, docker_client, project_dir, compose_cmd,
                                                   running_cluster, rollout_images, pg_password):
    """An image released before the conversion, deployed onto a converted
    member, never runs PostgreSQL on anything but the cluster's data and leaves
    pg<major>/ as it was; the release deployed again takes the member back
    from its own data. Rolling back every member stops the cluster and loses
    no acknowledged write."""
    replaced = RESULTS_DIR / f"replaced-{request.node.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    _rollout(cluster, project_dir, compose_cmd, running_cluster, rollout_images, pg_password,
             "replicas-first", "healthy", replaced)
    _wait_until_none_at_root(cluster, 1500)
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    major = _sh(cluster, "postgres-node1", f"cat {ROOT}/pg*/PG_VERSION 2>/dev/null | head -1")
    assert major.isdigit(), major
    old_image, new_image = rollout_images

    def identities() -> dict:
        return {n: cluster.get_pg_system_id(n) for n in BASE_NODES
                if cluster._container(n).attrs["State"]["Running"]}

    with MeasuredRun(cluster, pg_password, "rollback-one") as run:
        run.settle(10)
        replica = next(n for n in BASE_NODES if node_for_member(cluster.get_leader()) != n)
        _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, replica, old_image)
        deadline = time.time() + 300
        while time.time() < deadline:
            container = cluster._container(replica)
            container.reload()
            run.timeline.mark("rolled-back member", member=replica, state=container.attrs["State"]["Status"],
                              restarts=container.attrs["RestartCount"])
            got = identities()
            assert all(v in (None, system_id) for v in got.values()), f"a member runs another cluster: {got}"
            time.sleep(15)
        cluster._container(replica).stop(timeout=10)
        save_member_logs(cluster._container(replica), replaced / f"{replica}-on-the-earlier-image")
        before = _pg_tree(cluster, docker_client, replica)
        run.extra["rolled_back_tree"] = before
        assert f"./pg{major}/PG_VERSION" in before, before
        assert "\n./PG_VERSION\n" not in f"\n{before}", f"{replica} created a cluster at the root:\n{before}"
        _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, replica, new_image)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(20)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    assert cluster.wait_for_pg_system_id(replica) == system_id

    with MeasuredRun(cluster, pg_password, "rollback-all") as run:
        run.settle(10)
        for n in BASE_NODES:
            _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, n, old_image)
        deadline = time.time() + 300
        while time.time() < deadline:
            got = identities()
            assert all(v in (None, system_id) for v in got.values()), f"a member runs another cluster: {got}"
            time.sleep(15)
        for n in BASE_NODES:
            cluster._container(n).stop(timeout=10)
            tree = _pg_tree(cluster, docker_client, n)
            run.extra[f"tree_{n}"] = tree
            assert f"./pg{major}/PG_VERSION" in tree and "\n./PG_VERSION\n" not in f"\n{tree}", f"{n}:\n{tree}"
        for n in BASE_NODES:
            _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, n, new_image)
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=600)
        run.settle(20)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    assert identities() == {n: system_id for n in BASE_NODES}


@pytest.mark.timeout(3600)
def test_rollback_before_every_member_runs_the_release(cluster, project_dir, compose_cmd, running_cluster,
                                                       rollout_images, pg_password):
    """Until every member runs the release (the commit point: etcd's cluster
    version and the layout conversion both wait for it), the earlier image
    deployed back onto the members that took the release rejoins from their
    own data, the cluster serving throughout, no acknowledged write lost."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.switch_to_quorum_commit()
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    old_image, new_image = rollout_images
    primary = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != primary]
    with MeasuredRun(cluster, pg_password, "rollback-before-the-commit-point") as run:
        run.settle(10)
        for n in replicas:
            _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, n, new_image)
            cluster.wait_for_healthy(expected_members=3, timeout=900)
        for n in replicas:
            assert _sh(cluster, n, f"test -f {ROOT}/PG_VERSION && echo root") == "root", \
                f"{n} left the root layout while a member still runs the earlier image"
        for n in replicas:
            _redeploy(cluster, project_dir, compose_cmd, running_cluster, run, n, old_image)
            cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(20)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    assert {n: cluster.wait_for_pg_system_id(n) for n in BASE_NODES} == {n: system_id for n in BASE_NODES}
