"""A cluster forms in containers whose /etc/hosts and /etc/resolv.conf only root may read.

Docker writes both files for a container, and on some hosts their mode leaves
the container's other users without them: a process that is not root then
resolves no name, `localhost` included. PostgreSQL, Patroni and Patroni's start
run as postgres. Each member here gets both files in that state.
"""
from __future__ import annotations

import pytest

from tests.helpers.cluster import BASE_NODES, ClusterManager
from tests.helpers.lifecycle import cluster_with


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image):
    cache = project_dir / ".pytest_cache"
    cache.mkdir(exist_ok=True)
    hosts, resolv = cache / "hosts-root-only", cache / "resolv-root-only"
    hosts.write_text("127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n")
    resolv.write_text("nameserver 127.0.0.11\n")
    for path in (hosts, resolv):
        path.chmod(0o640)
    mounts = [f"{hosts}:/etc/hosts:ro", f"{resolv}:/etc/resolv.conf:ro"]
    with cluster_with(project_dir, compose_cmd, "unreadable-hosts", {name: {"volumes": mounts} for name in BASE_NODES}):
        yield


@pytest.mark.timeout(1500)
def test_a_cluster_forms_where_only_root_may_read_the_hosts_file(running_cluster, docker_client):
    for cfg in BASE_NODES.values():
        member = docker_client.containers.get(cfg.container_name)
        for path in ("/etc/hosts", "/etc/resolv.conf"):
            assert member.exec_run(["test", "-r", path], user="postgres").exit_code != 0, \
                f"postgres can read {path} in {cfg.container_name}: the case proves nothing"
            assert member.exec_run(["test", "-r", path], user="root").exit_code == 0
    ClusterManager(docker_client).wait_for_healthy(expected_members=3, timeout=600)
