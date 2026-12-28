from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import docker
import pytest
import urllib3

from tests.helpers.cluster import ClusterManager, MOCK_API_URL, NODE_IMAGE, PROJECT
from tests.helpers.faults import Faults, build_tools_image
from tests.helpers.former_names import former_names_overlay
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.mock_api import MockApiClient

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    if "unit" in item.path.parts:
        return  # no members, and maybe no Docker
    keep = item.config.getoption("--keep-logs")
    if not ((report.when == "call" and (report.failed or keep)) or (report.when == "setup" and report.failed)):
        return
    # A failed setup (a cluster that never became healthy) has no cluster
    # fixture: its members are found by name all the same.
    manager = item.funcargs.get("cluster") or ClusterManager(docker.from_env())
    # Preserve the evidence before fixtures remove disposable containers:
    # every member's whole docker log, supervisor logs and PostgreSQL log
    # directory under test-results/{failure,logs}-<test>/<member>/, and on a
    # failure their tails in the report.
    from tests.helpers.evidence import save_member_logs
    from tests.helpers.timeline import RESULTS_DIR
    kind = "failure" if report.failed else "logs"
    target = RESULTS_DIR / f"{kind}-{item.name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    for name in manager._all_node_names():
        try:
            save_member_logs(manager._container(name), target / name)
        except Exception as exc:
            report.sections.append((name + " logs unavailable", str(exc)))
    if not report.failed:
        return
    for name in manager._all_node_names():
        try:
            result = manager._container(name).exec_run([
                "sh", "-c",
                "tail -n 18 /var/log/supervisor/etcd.out.log; "
                "tail -n 18 /var/log/supervisor/updater.out.log; "
                "tail -n 18 /var/log/supervisor/patroni.err.log",
            ])
            report.sections.append((name + " agent diagnostics", result.output.decode(errors="replace")))
        except Exception as exc:
            report.sections.append((name + " diagnostics unavailable", str(exc)))


def pytest_configure(config):
    # Read at import by the major upgrade tests, which collection imports after this.
    os.environ["TEST_UPGRADE_TARGET"] = config.getoption("--upgrade-target")


def pytest_addoption(parser):
    parser.addoption("--skip-image-build", action="store_true", help="Reuse images already built from the current runtime source")
    parser.addoption("--postgres-major", choices=("14", "15", "16", "17", "18", "19"), default="18", help="PostgreSQL major the test cluster is created at (14 only for an image that runs it, e.g. --cluster-image or --rollout-from-image)")
    parser.addoption("--timers", choices=("test", "production"), default="test", help="The timers, Patroni's and the agent's: the suite's fast ones, or a production deployment's")
    parser.addoption("--found-by", choices=("spec", "hostinfo"), default="spec",
                     help="Where a member's address and app name come from: given to it, or asked of FluxOS's hostinfo, as on a node")
    parser.addoption("--failsafe-outages", default="5",
                     help="One-sided etcd outages per cluster in test_failsafe_evidence")
    parser.addoption("--upgrade-target", choices=("15", "16", "17", "18", "19"), default="18",
                     help="PostgreSQL major the major upgrade tests upgrade to")
    parser.addoption("--network-matrix", action="store_true", help="Run the shaped-link matrix (tests/scenarios/test_network_matrix.py)")
    parser.addoption("--etcd-env", action="append", default=[], metavar="NAME=VALUE",
                     help="A setting for every member, above all an ETCD_* one, e.g. ETCD_QUOTA_BACKEND_BYTES=67108864 (repeatable)")
    parser.addoption("--elle-seconds", default="300", help="How long test_consistency injects faults")
    parser.addoption("--replication", choices=("quorum", "on", "off"), default=None,
                     help="PATRONI_SYNCHRONOUS_MODE for the cluster (the image's default is quorum)")
    parser.addoption("--synchronous", action="store_true", help="Shorthand for --replication on")
    parser.addoption("--cluster-image", help="Run every member on this image, with its own POSTGRES_MAJOR (e.g. the image production runs today)")
    parser.addoption("--rollout-from-image", help="Image a deployment runs today, rolled onto the image under test (test_release_rollout)")
    parser.addoption("--keep-logs", action="store_true", help="Save every member's logs after each test, passed or failed, as test-results/logs-<test>-<time>/")
    parser.addoption("--legacy-from-image", help="Pre-safety auto-bootstrap image for the optional legacy-volume rollout tests")
    parser.addoption("--former-names", action="store_true", help="Give the cluster its settings under the names earlier images read, as a spec written for one of those does")


def replication_mode(config) -> str:
    """The cluster's PATRONI_SYNCHRONOUS_MODE under these options."""
    if config.getoption("--synchronous"):
        return "on"
    return config.getoption("--replication") or "quorum"


@pytest.fixture(scope="session")
def docker_client():
    return docker.from_env()


@pytest.fixture(scope="session")
def project_dir() -> Path:
    return Path(__file__).parent.parent.resolve()


@pytest.fixture(scope="session")
def compose_cmd(request) -> list[str]:
    command = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.test.yml"]
    os.environ["TEST_POSTGRES_MAJOR"] = request.config.getoption("--postgres-major")
    if request.config.getoption("--timers") == "production":
        command += ["-f", "tests/compose/timers-production.yml"]
    if request.config.getoption("--found-by") == "hostinfo":
        command += ["-f", "tests/compose/found-by-hostinfo.yml"]
    mode = replication_mode(request.config)
    if mode != "quorum":
        overlay = Path(__file__).parent.parent / ".pytest_cache" / "replication.json"
        overlay.parent.mkdir(exist_ok=True)
        overlay.write_text(json.dumps({"services": {
            f"postgres-node{i}": {"environment": {"PATRONI_SYNCHRONOUS_MODE": mode}} for i in range(1, 4)
        }}))
        command += ["-f", str(overlay)]
    cluster_image = request.config.getoption("--cluster-image")
    if cluster_image:
        overlay = Path(__file__).parent.parent / ".pytest_cache" / "cluster-image.json"
        overlay.parent.mkdir(exist_ok=True)
        overlay.write_text(json.dumps({"services": {
            f"postgres-node{i}": {"image": cluster_image, "environment": {"POSTGRES_MAJOR": ""}} for i in range(1, 4)
        }}))
        command += ["-f", str(overlay)]
    etcd_env = dict(item.split("=", 1) for item in request.config.getoption("--etcd-env"))
    if etcd_env:
        overlay = Path(__file__).parent.parent / ".pytest_cache" / "etcd-env.json"
        overlay.parent.mkdir(exist_ok=True)
        overlay.write_text(json.dumps({"services": {
            f"postgres-node{i}": {"environment": etcd_env} for i in range(1, 4)
        }}))
        command += ["-f", str(overlay)]
    # A cluster that starts on an image production runs gets its settings as production's specs name them.
    if any(request.config.getoption(o) for o in ("--rollout-from-image", "--legacy-from-image", "--cluster-image", "--former-names")):
        command += ["-f", str(former_names_overlay(Path(__file__).parent.parent, command))]
    return command


@pytest.fixture(scope="session")
def pg_password(project_dir: Path) -> str:
    env_file = project_dir / ".env"
    for line in env_file.read_text().splitlines():
        if line.startswith("POSTGRES_SUPERUSER_PASSWORD="):
            return line.split("=", 1)[1].strip()
    raise RuntimeError("POSTGRES_SUPERUSER_PASSWORD not found in .env")


@pytest.fixture(scope="session")
def built_image(project_dir: Path, compose_cmd: list[str], request):
    if not request.config.getoption("--skip-image-build") and not request.config.getoption("--cluster-image"):
        subprocess.run(compose_cmd + ["build"], cwd=project_dir, check=True)
    return True


@pytest.fixture(scope="module")
def rollout_images(request, docker_client, built_image):
    source = request.config.getoption("--rollout-from-image")
    if not source:
        pytest.skip("provide --rollout-from-image with the image a deployment runs today")
    old, new = docker_client.images.get(source), docker_client.images.get(NODE_IMAGE)
    assert old.id != new.id
    return old.id, new.id


@pytest.fixture(scope="module")
def running_cluster(project_dir: Path, compose_cmd: list[str], built_image):
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
    time.sleep(10)  # Wait for Docker to fully release networks/volumes before starting
    start_new_cluster(project_dir, compose_cmd)
    yield
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
    time.sleep(10)  # Wait for Docker to fully clean up before next module starts


@pytest.fixture(scope="module")
def cluster(running_cluster, docker_client):
    manager = ClusterManager(docker_client)
    manager.wait_for_healthy(timeout=480)
    yield manager
    manager.cleanup_dynamic()


@pytest.fixture(scope="module")
def mock_api(running_cluster):
    return MockApiClient(MOCK_API_URL)


@pytest.fixture(scope="session")
def faults(docker_client):
    build_tools_image()
    return Faults(docker_client)


@pytest.fixture(scope="function", autouse=True)
def reset_mock_api(mock_api: MockApiClient, docker_client):
    """A case that brings its own cluster up takes it down again, the mock API with it: the next one starts as new."""
    if docker_client.containers.list(filters={"name": f"^{PROJECT}-mock-api$", "status": "running"}):
        mock_api.reset()
    yield
