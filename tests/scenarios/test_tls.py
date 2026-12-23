"""With SSL_ENABLED, members replicate over TLS and verify each other.

Every replica's stream reaches the primary over TLS. A replication login is
taken over TLS with the cluster's client certificate, and refused without
either, whatever the password.
"""
from __future__ import annotations

import time

import psycopg2
import pytest

from tests.helpers.access import REPLICATION_BY_CERTIFICATE, wait_for_rules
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


def test_replication_login_needs_tls_and_the_clusters_certificate(cluster, pg_password, tmp_path):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    wait_for_rules(cluster, "replication asks for the certificate", lambda rules: REPLICATION_BY_CERTIFICATE in rules)
    time.sleep(12)  # Patroni's next cycle writes the rules and PostgreSQL reloads
    node = node_for_member(cluster.get_leader())
    container = cluster._container(node)
    password = container.exec_run(
        ["sh", "-c", '. /etc/cluster_env; printf %s "$POSTGRES_REPLICATION_PASSWORD"']).output.decode()
    login = dict(host=BASE_NODES[node].ip, port=PG_PORT, user="replicator", password=password,
                 dbname="replication", replication="true", connect_timeout=10)
    with pytest.raises(psycopg2.OperationalError, match="no pg_hba.conf entry"):
        psycopg2.connect(sslmode="disable", **login)
    with pytest.raises(psycopg2.OperationalError, match="requires a valid client certificate"):
        psycopg2.connect(sslmode="require", **login)

    certificate = {}
    for kind in ("crt", "key"):
        path = tmp_path / f"client.{kind}"
        path.write_bytes(container.exec_run(["cat", f"/etc/ssl/cluster/postgres/client.{kind}"]).output)
        path.chmod(0o600)
        certificate[f"ssl{'cert' if kind == 'crt' else 'key'}"] = str(path)
    psycopg2.connect(sslmode="require", **certificate, **login).close()
