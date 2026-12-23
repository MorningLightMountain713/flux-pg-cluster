"""An in-place major upgrade of a cluster as production holds it today.

The cluster starts on ``--rollout-from-image`` (production's image), whose
data sits at the volume's mount root. Each member is then recreated on the
image under test with ``POSTGRES_MAJOR`` set to the target, in one step. The
members move their data into the versioned layout one at a time, and only then
does the cluster upgrade; the checks are test_major_upgrade's.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES, MOCK_API_URL, NODE_IMAGE, ip
from tests.helpers.lifecycle import cluster_with
from tests.helpers.mock_api import MockApiClient
from tests.helpers.upgrade import run_major_upgrade, TARGET


@pytest.fixture(scope="module")
def production_image(request, built_image):
    image = request.config.getoption("--rollout-from-image")
    if not image:
        pytest.skip("provide --rollout-from-image with the image a deployment runs today")
    return image


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, production_image, built_image):
    spec = {name: {"image": production_image, "environment": {"POSTGRES_MAJOR": ""}} for name in BASE_NODES}
    with cluster_with(project_dir, compose_cmd, "production-image", spec, replaces_pin=True):
        yield


@pytest.fixture(scope="module")
def mock_api(running_cluster):
    api = MockApiClient(MOCK_API_URL)
    deadline = time.time() + 60
    while not api.health():
        if time.time() > deadline:
            raise TimeoutError("the mock Flux API did not start")
        time.sleep(1)
    return api


@pytest.mark.timeout(3600)
def test_root_layout_cluster_upgrades_in_place(cluster, project_dir, compose_cmd, pg_password, request):
    source = request.config.getoption("--postgres-major")
    assert int(source) < int(TARGET), f"run with the production image's major, below {TARGET}"
    root = cluster._container("postgres-node1").exec_run(["test", "-f", "/var/lib/postgresql/data/PG_VERSION"])
    assert root.exit_code == 0, "production's image keeps its data at the mount root"
    run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source, image=NODE_IMAGE)
