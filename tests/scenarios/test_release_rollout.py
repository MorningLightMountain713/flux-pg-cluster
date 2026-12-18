"""A release reaches a running cluster one member at a time, as FluxOS delivers it.

Apps name moving tags (``latest``, ``latest-pg15``); when a tag is pointed at a
new version, FluxOS redeploys each holder in turn and holds the next one until
the previous reports healthy. This test starts a cluster on the image a deployment
runs today (``--rollout-from-image``), with that image's own settings (no
``POSTGRES_MAJOR`` in the spec), then recreates each member on the image under
test with the workload running. ``wait`` is what FluxOS waits for before the
next member goes: ``healthy`` (the app's description carries ``waitHealthy:true``,
so FluxOS waits for Docker to report the member healthy) or ``started`` (no
token: the next member goes as soon as the previous container runs).

Every member keeps its data and identity, etcd keeps its members, no
acknowledged write is lost, and once every member runs the new image the etcd
cluster runs the new etcd version.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import time

import pytest

from tests.helpers.cluster import BASE_NODES, ClusterManager, MOCK_API_URL, NODE_IMAGE, ip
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


def _wait_docker_healthy(container, timeout: float) -> float:
    deadline = time.time() + timeout
    while time.time() < deadline:
        container.reload()
        health = container.attrs["State"].get("Health", {}).get("Status")
        if health == "healthy":
            return time.time()
        time.sleep(1)
    raise TimeoutError(f"{container.name} not healthy within {timeout}s: {container.attrs['State'].get('Health')}")


@pytest.mark.timeout(3600)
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
            _wait_docker_healthy(cluster._container(name), timeout=900)
            assert cluster.get_pg_system_id(name) == system_id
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
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
