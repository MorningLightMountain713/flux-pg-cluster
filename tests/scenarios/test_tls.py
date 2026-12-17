"""With SSL_ENABLED, members replicate over TLS and verify each other.

Every replica's stream reaches the primary over TLS, and a replication login
without TLS is refused.
"""
from __future__ import annotations

import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import PG_PORT, node_for_member


def _replication_tls(cluster, node: str) -> list[tuple[str, bool]]:
    out = cluster._container(node).exec_run(
        ["psql", "-X", "-h", "/var/run/postgresql", "-At", "-F,", "-c",
         "SELECT r.application_name, s.ssl FROM pg_stat_replication r JOIN pg_stat_ssl s ON s.pid = r.pid"],
        user="postgres")
    assert out.exit_code == 0, out.output
    rows = [line.split(",") for line in out.output.decode().split()]
    return [(name, flag == "t") for name, flag in rows]


@pytest.mark.timeout(900)
def test_replication_runs_over_tls(cluster, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    deadline, streams = time.time() + 120, []
    while time.time() < deadline:
        streams = _replication_tls(cluster, primary)
        if len(streams) == len(BASE_NODES) - 1:
            break
        time.sleep(2)
    assert len(streams) == len(BASE_NODES) - 1, streams
    assert all(tls for _, tls in streams), f"replication without TLS: {streams}"


def test_replication_login_without_tls_is_refused(cluster, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    node = node_for_member(cluster.get_leader())
    password = cluster._container(node).exec_run(
        ["sh", "-c", '. /etc/cluster_env; printf %s "$POSTGRES_REPLICATION_PASSWORD"']).output.decode()
    login = dict(host=BASE_NODES[node].ip, port=PG_PORT, user="replicator", password=password,
                 dbname="replication", replication="physical", connect_timeout=10)
    with pytest.raises(psycopg2.OperationalError, match="no pg_hba.conf entry"):
        psycopg2.connect(sslmode="disable", **login)
    psycopg2.connect(sslmode="require", **login).close()
