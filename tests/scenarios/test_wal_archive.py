"""A replica whose WAL the leader recycled restores it from the members' archives.

A replica is stopped; on the leader nothing keeps its WAL (no slot for an
absent member, the minimum wal_keep_size), and enough is written and
checkpointed that the segments it needs are recycled. Started again, it must
restore segments the leader no longer holds from a peer's archive and stream
again, without being cloned.
"""
from __future__ import annotations

import json
import re
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.layout import DATA_DIR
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
def test_replica_restores_recycled_wal_from_the_archives(cluster, pg_password):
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
    _sh(cluster, replica, "supervisorctl start patroni")

    deadline = time.time() + 600
    while (cluster.patroni_status(replica) or {}).get("replication_state") != "streaming":
        assert time.time() < deadline, "the replica never streamed again from the archives"
        time.sleep(5)
    restored = re.findall(r"wal-restore ([0-9A-F]{24}) from \S+'s archive",
                          _sh(cluster, replica, "cat /var/log/supervisor/patroni.err.log"))
    assert restored, "the replica caught up without restoring from a peer's archive"
    gone = [name for name in restored if _sh(cluster, leader, f"D=$({DATA_DIR}); test -f $D/pg_wal/{name} || echo gone") == "gone"]
    assert gone, f"every restored segment was still on the leader, so streaming could have served it: {restored}"
    assert _sh(cluster, replica, "grep -c 'REPLICA RECLONE' /var/log/supervisor/updater.out.log") in ("", "0")
    assert cluster.get_pg_system_id(replica) == system_id
