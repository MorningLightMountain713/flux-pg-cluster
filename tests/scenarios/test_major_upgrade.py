"""An in-place major upgrade, run by the agents once the spec names a higher major.

The cluster is created at ``--postgres-major`` (default 15 here) with the
workload running; each member is then recreated with ``POSTGRES_MAJOR`` set to
the target, as a spec update delivers it. The agents take it from there: a
dump, replicas stopped, pg_upgrade --link on the leader, the new major started,
replicas recloned with one kept on the old data until the rest have.

Afterwards every member runs the target major under one new system identifier,
the old identifier is in the cluster's lineage, no member holds the old data,
and no acknowledged write was lost.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import node_for_member
from tests.helpers.shell import sh
from tests.helpers.upgrade import run_major_upgrade, TARGET


@pytest.fixture(scope="module")
def source_major(request):
    major = request.config.getoption("--postgres-major")
    if int(major) >= int(TARGET):
        pytest.skip(f"run with --postgres-major below {TARGET}")
    return major


@pytest.mark.timeout(3600)
def test_in_place_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major):
    old_id = cluster.get_pg_system_id("postgres-node1")
    run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, image=None)
    # The new cluster started beside the old one's archive, timeline histories
    # included, and archives into its own.
    archive = "/var/lib/postgresql/data/wal-archive"
    old_histories = [sh(cluster, n, f"ls {archive}/{old_id}/ 2>/dev/null | grep -c history || true") for n in BASE_NODES]
    assert any(c not in ("", "0") for c in old_histories), f"no member archived the old system's timeline history: {old_histories}"
    new_id = cluster.get_pg_system_id("postgres-node1")
    leader = node_for_member(cluster.get_leader())
    cluster.exec_sql("INSERT INTO upgrade_sentinel VALUES ('after')")
    cluster.exec_sql("SELECT pg_switch_wal()")
    deadline = time.time() + 120
    while sh(cluster, leader, f"ls {archive}/{new_id}/ 2>/dev/null | wc -l") in ("", "0"):
        assert time.time() < deadline, "the upgraded cluster archives nothing"
        time.sleep(5)


