"""Empty replacements learn an initialized database without a deployment ENV pin."""

import json
import subprocess
import time

import pytest
import psycopg2

from tests.helpers.layout import NO_CLUSTER
from tests.helpers.cluster import BASE_NODES, NODE_IMAGE, ip
from tests.helpers.faults import Link
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import member_name
from tests.helpers.waiting import wait_until


FAR = Link(delay_ms=200, jitter_ms=20)


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image, request):
    previous = compose_cmd[:]
    legacy = request.config.getoption("--legacy-from-image")
    if legacy:
        # Exercise the old deployment contract: a pre-safety auto-initialized cluster,
        # persisted PGDATA/etcd, and no new identity environment variable.
        override = project_dir / ".pytest_cache" / "replacement-legacy.json"
        override.parent.mkdir(exist_ok=True)
        override.write_text(json.dumps({"services": {
            name: {"image": legacy, "environment": {
                "EXPECTED_POSTGRES_SYSTEM_ID": "",
                "AUTO_BOOTSTRAP_IF_FRESH": "true",
                "ALLOW_NEW_CLUSTER_BOOTSTRAP": "false",
            }} for name in BASE_NODES
        }}))
        compose_cmd[:] = previous + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        if legacy:
            subprocess.run(compose_cmd + ["up", "-d", "--no-build"], cwd=project_dir, check=True)
        else:
            start_new_cluster(project_dir, compose_cmd)
        yield
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


def replacement_rows(password):
    with psycopg2.connect(host=ip(13), port=5432, dbname="postgres", user="postgres", password=password, sslmode="require", connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT value FROM unpinned_replacement_sentinel")
            return cur.fetchall()


def test_unpinned_replacement_clones_existing_data_and_remembers_identity(cluster, faults, mock_api, pg_password):
    original_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE unpinned_replacement_sentinel (value text)")
    cluster.exec_sql("INSERT INTO unpinned_replacement_sentinel VALUES ('preserved')")
    leader = cluster.get_leader()
    victim = next(name for name, node in BASE_NODES.items() if member_name(node.ip) != leader)
    cluster.kill_node(victim)
    # Leave the failed node advertised to exercise a stale discovery entry.
    mock_api.set_nodes([node.ip for node in BASE_NODES.values()] + [ip(13)])
    cluster.spawn_fresh_node("test-node4", unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",), image_ref=NODE_IMAGE)
    # It is far from the others: 400 ms there and back, several times for every request to an etcd.
    others = [node for name, node in BASE_NODES.items() if name != victim]
    faults.shape(cluster._container("test-node4").name, [node.ip for node in others], FAR)
    for node in others:
        faults.shape(node.container_name, [ip(13)], FAR)
    try:
        learned = wait_until(
            "an unreachable advertised peer or the distance blocked identity learning",
            lambda: (lambda r: r.output if r.exit_code == 0 else b"")(
                cluster._container("test-node4").exec_run(["cat", "/var/lib/etcd/.flux-pg-identity.json"])), timeout=120)
    finally:
        for name in [cluster._container("test-node4").name, *(node.container_name for node in others)]:
            faults.heal(name)
    assert json.loads(learned)["system_id"] == original_id
    # etcd's strict reconfiguration check waits for the failed voter to be
    # removed before adding a learner. Model Flux's subsequent placement view.
    mock_api.set_nodes([node.ip for name, node in BASE_NODES.items() if name != victim] + [ip(13)])
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    container = cluster._container("test-node4")
    assert not any(item.startswith("EXPECTED_POSTGRES_SYSTEM_ID=") for item in container.attrs["Config"]["Env"])
    assert cluster.get_pg_system_id("test-node4") == original_id
    assert replacement_rows(pg_password) == [("preserved",)]
    result = container.exec_run(["cat", "/var/lib/etcd/.flux-pg-identity.json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["system_id"] == original_id
    cluster.kill_node("test-node4")
    cluster.start_node("test-node4")
    cluster.wait_for_healthy(expected_members=3, timeout=240)
    assert cluster.get_pg_system_id("test-node4") == original_id
    assert replacement_rows(pg_password) == [("preserved",)]
    mock_api.set_nodes([node.ip for node in BASE_NODES.values()] + [ip(13)])
    cluster.start_node(victim)
    cluster.wait_for_healthy(expected_members=4, timeout=180)


def test_unpinned_empty_nodes_do_not_initialize_after_total_outage(cluster, mock_api):
    original_id = cluster.get_pg_system_id("postgres-node1")
    cluster.cleanup_dynamic()
    mock_api.reset()
    cluster.wait_for_healthy(timeout=180)
    try:
        for name in BASE_NODES:
            cluster.kill_node(name)
        mock_api.set_nodes([ip(13), ip(14)])
        for name in ("test-node4", "test-node5"):
            # The deprecated switch authorizes nothing.
            cluster.spawn_fresh_node(name, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",), image_ref=NODE_IMAGE,
                                     env_overrides={"ALLOW_ANY_NODE_BOOTSTRAP": "true"})
        time.sleep(75)
        for name in ("test-node4", "test-node5"):
            result = cluster._container(name).exec_run(["sh", "-ec", NO_CLUSTER + "; test ! -e /var/lib/etcd/.flux-pg-identity.json"])
            assert result.exit_code == 0, result.output
    finally:
        cluster.cleanup_dynamic()
        mock_api.reset()
        for name in BASE_NODES:
            cluster.start_node(name)
    cluster.wait_for_healthy(timeout=300)
    assert cluster.get_pg_system_id("postgres-node1") == original_id


def test_legacy_volume_rollout_needs_no_identity_env(cluster, project_dir, compose_cmd, request):
    if not request.config.getoption("--legacy-from-image"):
        pytest.skip("provide the actual legacy image to exercise the legacy rollout")
    original_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE legacy_rollout_sentinel (value text)")
    cluster.exec_sql("INSERT INTO legacy_rollout_sentinel VALUES ('existing-data')")
    deadline = time.time() + 90
    while time.time() < deadline:
        original_members = cluster.etcd_cmd("postgres-node1", "member", "list")
        if len(original_members.splitlines()) == 3:
            break
        time.sleep(3)
    else:
        raise AssertionError("legacy cluster did not remove the stopped test replacement")
    leader = cluster.get_leader()
    primary = next(name for name, node in BASE_NODES.items() if "node-" + node.ip.replace(".", "-") == leader)
    order = [name for name in BASE_NODES if name != primary] + [primary]
    override = project_dir / ".pytest_cache" / "replacement-legacy.json"
    deployment = json.loads(override.read_text())
    for name in order:
        deployment["services"][name]["image"] = NODE_IMAGE
        assert deployment["services"][name]["environment"]["EXPECTED_POSTGRES_SYSTEM_ID"] == ""
        override.write_text(json.dumps(deployment))
        subprocess.run(compose_cmd + ["up", "-d", "--no-build", "--no-deps", "--force-recreate", name], cwd=project_dir, check=True)
        cluster.wait_for_healthy(timeout=300)
        assert cluster.get_pg_system_id(name) == original_id
        assert cluster.exec_sql("SELECT value FROM legacy_rollout_sentinel") == [("existing-data",)]
        assert cluster.etcd_cmd("postgres-node1", "member", "list") == original_members
