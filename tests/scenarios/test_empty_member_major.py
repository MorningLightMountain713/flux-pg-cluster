"""An empty member runs the PostgreSQL major its cluster's data is at, whatever the image would create a cluster at.

A cluster keeps its major when the image's default moves on, and its spec need not name one: only the members' data
says which it is. The lane runs the cluster at a major other than the image's default.
"""
from __future__ import annotations

from tests.helpers.cluster import BASE_NODES, ip
from tests.helpers.measure import member_name

IMAGE_DEFAULT = "18"


def test_an_empty_member_joins_a_cluster_below_the_images_default(cluster, mock_api, request):
    major = request.config.getoption("--postgres-major")
    assert major != IMAGE_DEFAULT, "at the image's default the case proves nothing"
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    system_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE empty_member_major (v int)")
    cluster.exec_sql("INSERT INTO empty_member_major VALUES (1)")
    leader = cluster.get_leader()
    victim = next(name for name, node in BASE_NODES.items() if member_name(node.ip) != leader)
    cluster.kill_node(victim)
    try:
        mock_api.set_nodes([node.ip for name, node in BASE_NODES.items() if name != victim] + [ip(13)])
        cluster.spawn_fresh_node("test-node4", unset_env=("EXPECTED_POSTGRES_SYSTEM_ID", "POSTGRES_MAJOR"))
        cluster.wait_for_healthy(expected_members=3, timeout=300)
        assert cluster.get_pg_system_id("test-node4") == system_id
        out = cluster._container("test-node4").exec_run(
            ["psql", "-X", "-At", "-U", "postgres", "-c",
             "SELECT current_setting('server_version_num')::int / 10000 || ',' || (SELECT count(*) FROM empty_member_major)"],
            user="postgres")
        assert out.output.decode().strip() == f"{major},1", out.output
    finally:
        cluster.cleanup_dynamic()
        mock_api.reset()
        cluster.start_node(victim)
