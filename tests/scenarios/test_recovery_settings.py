"""The settings that decide whether a cluster may rebuild itself, and from whom: on, off, and what each prevents."""
from __future__ import annotations

import json
import subprocess
import time

import psycopg2
import pytest
import requests

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES, PROJECT
from tests.helpers.layout import NO_CLUSTER
from tests.helpers.lifecycle import start_new_cluster

NEW, NEW_TOO = "test-node4", "test-node5"


@pytest.fixture
def deploy(cluster, project_dir, compose_cmd, mock_api):
    """deploy(env, per_node): a new cluster with these settings; deploy.redeploy(names, env) recreates members with more."""
    previous = compose_cmd[:]
    override = project_dir / ".pytest_cache" / "recovery-settings.json"
    override.parent.mkdir(exist_ok=True)
    spec = {"services": {name: {"environment": {}} for name in BASE_NODES}}

    def down():
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)

    class Deploy:
        def __call__(self, env: dict, per_node: dict | None = None):
            for name in BASE_NODES:
                spec["services"][name]["environment"] = env | (per_node or {}).get(name, {})
            override.write_text(json.dumps(spec))
            down()
            time.sleep(5)
            compose_cmd[:] = previous + ["-f", str(override)]
            start_new_cluster(project_dir, compose_cmd)
            deadline = time.time() + 60
            while not mock_api.health():
                assert time.time() < deadline, "the mock Flux API did not start"
                time.sleep(1)
            cluster.wait_for_healthy(expected_members=3, timeout=480)
            return cluster

        def redeploy(self, names, env: dict):
            for name in names:
                spec["services"][name]["environment"] |= env
            override.write_text(json.dumps(spec))
            subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", *names], cwd=project_dir, check=True)

        def lose_etcd(self):
            """Every member's etcd state gone, PostgreSQL's data kept."""
            subprocess.run(compose_cmd + ["down"], cwd=project_dir, check=True)
            subprocess.run(["docker", "volume", "rm", *(f"{PROJECT}_etcd_data{i}" for i in (1, 2, 3))], check=True)
            subprocess.run(compose_cmd + ["up", "-d", "--no-build"], cwd=project_dir, check=True)

    yield Deploy()
    for name in EXTRA_NODES:
        cluster.remove_fresh_node(name)
    # The cluster stays for the next test's setup, which resets the mock API, and for the module's own teardown.
    compose_cmd[:] = previous


def _leads(cluster) -> list[str]:
    return [n for n in BASE_NODES if (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")]


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("allowed", ["true", "false"])
def test_dead_cluster_recovery_rebuilds_a_lost_etcd_or_leaves_it(deploy, allowed):
    cluster = deploy({"DEAD_CLUSTER_RECOVERY": allowed})
    system_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE recovery_sentinel (v text)")
    cluster.exec_sql("INSERT INTO recovery_sentinel VALUES ('kept')")
    deploy.lose_etcd()
    if allowed == "true":
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        assert cluster.exec_sql("SELECT v FROM recovery_sentinel") == [("kept",)]
        assert all(cluster.wait_for_pg_system_id(n) == system_id for n in BASE_NODES)
        return
    until = time.time() + 300  # with recovery allowed it is back well within this
    while time.time() < until:
        assert not _leads(cluster), "a member leads although DEAD_CLUSTER_RECOVERY=false"
        time.sleep(10)
    for name in BASE_NODES:
        control = cluster._container(name).exec_run(["sh", "-c", "$(ls -d /usr/lib/postgresql/*/bin | tail -n 1)/pg_controldata "
                                                     "$(dirname $(ls -d /var/lib/postgresql/data/pg*/global /var/lib/postgresql/data/global 2>/dev/null | head -1))"])
        assert system_id in control.output.decode(), f"{name} no longer holds the database: {control.output.decode()[:300]}"


@pytest.mark.timeout(1800)
def test_seed_addresses_let_a_replacement_in_whose_flux_view_is_empty(deploy, mock_api):
    """And PROXY_ENABLED=false opens no proxy port on the member that sets it."""
    cluster = deploy({}, {"postgres-node3": {"PROXY_ENABLED": "false"}})
    with pytest.raises(psycopg2.OperationalError, match="refused"):
        psycopg2.connect(host=BASE_NODES["postgres-node3"].ip, port=5433, user="postgres", dbname="postgres", connect_timeout=5)
    system_id = cluster.get_pg_system_id("postgres-node1")
    leader = cluster.get_leader()
    victim = next(n for n in ("postgres-node3", "postgres-node2") if "node-" + BASE_NODES[n].ip.replace(".", "-") != leader)
    stays = [n for n in BASE_NODES if n != victim]
    cluster.kill_node(victim)
    mock_api.set_nodes([BASE_NODES[n].ip for n in stays] + [EXTRA_NODES[NEW].ip])
    # The new member's own view of the app names only itself.
    requests.put(f"{mock_api.base_url}/admin/client-nodes/{EXTRA_NODES[NEW].ip}",
                 json={"nodes": [{"ip": EXTRA_NODES[NEW].ip}]}, timeout=10).raise_for_status()

    cluster.spawn_fresh_node(NEW, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",))
    time.sleep(120)
    alone = cluster._container(NEW).exec_run(["sh", "-ec", NO_CLUSTER])
    assert alone.exit_code == 0, "without seeds the member found the cluster: the case proves nothing about them"
    cluster.remove_fresh_node(NEW)

    cluster.spawn_fresh_node(NEW, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",),
                             env_overrides={"CLUSTER_SEED_IPS": ",".join(BASE_NODES[n].ip for n in stays)})
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    assert cluster.wait_for_pg_system_id(NEW) == system_id


@pytest.mark.timeout(1800)
def test_retired_addresses_in_the_spec_bring_a_cluster_back_from_one_member(deploy, mock_api):
    """RETIRED_CLUSTER_IPS as an owner sets it: in the spec, which recreates the surviving member."""
    cluster = deploy({})
    system_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE recovery_sentinel (v text)")
    cluster.exec_sql("INSERT INTO recovery_sentinel VALUES ('kept')")
    leader = cluster.get_leader()
    survivor = next(n for n, cfg in BASE_NODES.items() if "node-" + cfg.ip.replace(".", "-") == leader)
    lost = [n for n in BASE_NODES if n != survivor]
    for name in lost:
        cluster.kill_node(name)
    new = [EXTRA_NODES[n].ip for n in (NEW, NEW_TOO)]
    mock_api.set_nodes([BASE_NODES[survivor].ip, *new])
    for name in (NEW, NEW_TOO):
        cluster.spawn_fresh_node(name, base_env_from=survivor)
    time.sleep(120)
    assert not _leads(cluster), "the survivor took over before the lost members were retired"

    retired = {"RETIRED_CLUSTER_IPS": ",".join(BASE_NODES[n].ip for n in lost)}
    deploy.redeploy([survivor], retired)
    for name in (NEW, NEW_TOO):
        cluster.spawn_fresh_node(name, base_env_from=survivor, env_overrides=retired)
    cluster.wait_for_healthy(expected_members=3, timeout=900)
    assert cluster.exec_sql("SELECT v FROM recovery_sentinel") == [("kept",)]
    assert all(cluster.wait_for_pg_system_id(n) == system_id for n in (survivor, NEW, NEW_TOO))
