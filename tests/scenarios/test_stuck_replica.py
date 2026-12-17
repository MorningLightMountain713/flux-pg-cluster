"""A replica whose WAL no member holds any more is cloned again.

A replica is stopped; on the leader nothing keeps its WAL (no slot for an
absent member, the minimum wal_keep_size), enough is written and
checkpointed that the segments it needs are recycled, and every member's
archive is emptied. Started again, it
cannot catch up. After the agent's window it must be cloned again from the
leader through Patroni's reinitialize API and stream under the same system
identifier.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import member_name, node_for_member
from tests.scenarios.test_major_upgrade import _scope


def _sh(cluster, node: str, script: str) -> str:
    out = cluster._container(node).exec_run(["sh", "-c", script])
    return out.output.decode(errors="replace").strip()


def _set_dcs(cluster, node: str, **values) -> None:
    key = f"/patroni/{_scope(cluster)}/config"
    config = json.loads(cluster.etcd_cmd(node, "get", "--print-value-only", key))
    config.update({k: v for k, v in values.items() if k != "parameters"})
    config.setdefault("postgresql", {}).setdefault("parameters", {}).update(values.get("parameters", {}))
    cluster.etcd_cmd(node, "put", key, json.dumps(config))


@pytest.mark.timeout(3000)
def test_replica_without_its_wal_is_cloned_again(cluster, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    system_id = cluster.get_pg_system_id("postgres-node1")
    leader = node_for_member(cluster.get_leader())
    replica = next(n for n in BASE_NODES if n != leader)

    _set_dcs(cluster, leader, member_slots_ttl=0, parameters={"wal_keep_size": "16MB"})
    time.sleep(15)  # every Patroni applies the DCS config within a loop
    _sh(cluster, replica, "supervisorctl stop patroni")

    # No slot may keep the stopped replica's WAL.
    slot = member_name(BASE_NODES[replica].ip).replace("-", "_")
    deadline = time.time() + 120
    while cluster.exec_sql(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{slot}'") != [(0,)]:
        cluster.exec_sql(f"SELECT pg_drop_replication_slot('{slot}') FROM pg_replication_slots "
                         f"WHERE slot_name = '{slot}' AND NOT active")
        assert time.time() < deadline, f"the leader kept slot {slot} for the stopped replica"
        time.sleep(5)

    cluster.exec_sql("CREATE TABLE IF NOT EXISTS stuck_probe (v int, pad text)")
    for _ in range(3):
        cluster.exec_sql("INSERT INTO stuck_probe SELECT g, repeat('x', 200) FROM generate_series(1, 400000) g")
        cluster.exec_sql("CHECKPOINT")
    # WAL older than every member's archive retention: emptied here.
    for n in BASE_NODES:
        _sh(cluster, n, "rm -rf /var/lib/postgresql/data/wal-archive/*")
    _sh(cluster, replica, "supervisorctl start patroni")

    # The replica must be starved: the leader no longer has the WAL it asks for.
    deadline = time.time() + 300
    while _sh(cluster, replica, "grep -c 'has already been removed' /var/log/supervisor/patroni.err.log") in ("", "0"):
        assert time.time() < deadline, "the replica was never refused WAL: the test proved nothing"
        time.sleep(5)

    deadline = time.time() + 2400
    reinit = ""
    while time.time() < deadline:
        state = (cluster.patroni_status(replica) or {}).get("replication_state")
        reinit = _sh(cluster, replica, "grep -c 'REPLICA RECLONE' /var/log/supervisor/updater.out.log")
        if state == "streaming" and reinit not in ("", "0"):
            break
        time.sleep(15)
    assert reinit not in ("", "0"), "the replica was never cloned again"
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    assert cluster.get_pg_system_id(replica) == system_id
    assert (cluster.patroni_status(replica) or {}).get("replication_state") == "streaming"
