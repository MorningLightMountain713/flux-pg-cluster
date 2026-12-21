"""A move to a new deployment: a target app copies the source and follows it.

The compose cluster is the source. Three more members form the target app
(its own name, etcd and locations), deployed with MOVE_FROM naming the source:
one of them copies the source's primary, the others clone from it, and every
row the source commits reaches the target, while the source keeps serving.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.measure import node_for_member

TARGET_APP = "pg-target"
TARGET_NODES = ["test-node4", "test-node5", "test-node6"]
FOLLOW_SECONDS = 900


def _env(cluster, node: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in cluster._container(node).attrs["Config"]["Env"] if "=" in item)


def _local_sql(cluster, node: str, query: str) -> str:
    out = cluster._container(node).exec_run(["psql", "-X", "-At", "-U", "postgres", "-c", query], user="postgres")
    return out.output.decode(errors="replace").strip() if out.exit_code == 0 else ""


def deploy_target(cluster, mock_api) -> str:
    """Deploy the target app's three members, moving from the compose cluster; returns the source's app name."""
    env = _env(cluster, "postgres-node1")
    source_app = env.get("APP_NAME", "postgres-cluster")
    ports = ",".join(env.get(k, d) for k, d in (("HOST_POSTGRES_PORT", "5432"), ("HOST_PATRONI_API_PORT", "8008"),
                                                 ("HOST_ETCD_CLIENT_PORT", "2379")))
    mock_api.set_app_nodes(TARGET_APP, [EXTRA_NODES[n].ip for n in TARGET_NODES])
    for n in TARGET_NODES:
        cluster.spawn_fresh_node(n, env_overrides={"APP_NAME": TARGET_APP, "MOVE_FROM": source_app,
                                                   "MOVE_FROM_PORTS": ports})
    return source_app


@pytest.mark.timeout(FOLLOW_SECONDS + 900)
def test_a_target_copies_the_source_and_follows_it(cluster, mock_api, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_probe (v int)")
    cluster.exec_sql("INSERT INTO move_probe SELECT generate_series(1, 1000)")
    try:
        deploy_target(cluster, mock_api)
        deadline = time.time() + FOLLOW_SECONDS
        roles: dict[str, str] = {}
        while time.time() < deadline:
            roles = {n: (cluster.patroni_status(n) or {}).get("role", "") for n in TARGET_NODES}
            streaming = {n: (cluster.patroni_status(n) or {}).get("state", "") for n in TARGET_NODES}
            if sorted(roles.values()) == ["replica", "replica", "standby_leader"] and \
                    all(s in ("streaming", "running") for s in streaming.values()):
                break
            time.sleep(5)
        assert sorted(roles.values()) == ["replica", "replica", "standby_leader"], f"target roles {roles}"

        cluster.exec_sql("INSERT INTO move_probe SELECT generate_series(1001, 2000)")
        want = cluster.exec_sql("SELECT count(*), sum(v) FROM move_probe")[0]
        deadline = time.time() + 120
        got: dict[str, str] = {}
        while time.time() < deadline:
            got = {n: _local_sql(cluster, n, "SELECT count(*) || ',' || sum(v) FROM move_probe") for n in TARGET_NODES}
            if all(v == f"{want[0]},{want[1]}" for v in got.values()):
                break
            time.sleep(3)
        assert all(v == f"{want[0]},{want[1]}" for v in got.values()), f"source {want}, target {got}"

        copies = sum(int(cluster._container(n).exec_run(
            ["sh", "-c", "grep -c 'MOVE: copying' /var/log/supervisor/patroni.*.log | awk -F: '{s+=$2} END {print s+0}'"]
        ).output.decode().strip() or 0) for n in TARGET_NODES)
        assert copies == 1, f"{copies} members copied the source; exactly one must"
        assert cluster.wait_for_healthy(expected_members=3, timeout=60), "the source stopped serving"
        assert node_for_member(cluster.get_leader()) in BASE_NODES
    finally:
        for n in TARGET_NODES:
            cluster.remove_fresh_node(n)
