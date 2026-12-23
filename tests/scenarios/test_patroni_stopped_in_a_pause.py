"""A standby's PostgreSQL outlives a Patroni that is stopped while failover is paused.

Patroni stopped in a pause leaves PostgreSQL running, and the supervisor then
closes the log PostgreSQL inherited from it. A standby whose primary is gone
asks restore_command for the next WAL file every few seconds, and that command
writes to the closed log. The standby keeps running, and stops with a
restartpoint when it is told to: the major upgrade stops every replica this way.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import node_for_member
from tests.scenarios.test_stuck_replica import _set_dcs

POLLS = "grep -c wal-restore /var/log/supervisor/patroni.out.log"
BIN = f"/usr/lib/postgresql/$(cat $({DATA_DIR})/PG_VERSION)/bin"


def _as_postgres(cluster, node: str, script: str) -> tuple[int, str]:
    out = cluster._container(node).exec_run(["sh", "-c", script], user="postgres")
    return out.exit_code, out.output.decode(errors="replace").strip()


def _wait(what: str, done, timeout: float = 120) -> None:
    deadline = time.time() + timeout
    while not done():
        assert time.time() < deadline, what
        time.sleep(1)


@pytest.mark.timeout(900)
def test_a_standby_outlives_patroni_stopped_in_a_pause(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = node_for_member(cluster.get_leader())
    standby = next(n for n in BASE_NODES if n != leader)

    _set_dcs(cluster, leader, pause=True)
    _wait("every Patroni reports the pause",
          lambda: all((cluster.patroni_status(n) or {}).get("pause") is True for n in BASE_NODES))

    # The primary goes as the upgrade's leader does: Patroni, then PostgreSQL.
    assert cluster._container(leader).exec_run(["supervisorctl", "stop", "patroni"]).exit_code == 0
    code, out = _as_postgres(cluster, leader, f"{BIN}/pg_ctl stop -D $({DATA_DIR}) -m fast -w -t 120")
    assert code == 0, out

    # The standby now asks restore_command; its Patroni still reads the answers.
    polls = int(_as_postgres(cluster, standby, POLLS)[1])
    _wait("the standby asks restore_command once its primary is gone",
          lambda: int(_as_postgres(cluster, standby, POLLS)[1]) >= polls + 2)

    code, pid = _as_postgres(cluster, standby, f"head -n 1 $({DATA_DIR})/postmaster.pid")
    assert code == 0 and pid.isdigit(), pid
    assert cluster._container(standby).exec_run(["supervisorctl", "stop", "patroni"]).exit_code == 0

    # Four more requests at PostgreSQL's 5 s between them.
    stopped = time.time()
    while time.time() < stopped + 20:
        code, _ = _as_postgres(cluster, standby, f"kill -0 {pid}")
        assert code == 0, f"the standby's PostgreSQL ended {time.time() - stopped:.0f} s after its Patroni was stopped"
        time.sleep(1)
    code, out = _as_postgres(cluster, standby, "psql -X -h /var/run/postgresql -d postgres -Atc 'SELECT pg_is_in_recovery()'")
    assert (code, out) == (0, "t"), out

    code, out = _as_postgres(cluster, standby, f"{BIN}/pg_ctl stop -D $({DATA_DIR}) -m fast -w -t 120")
    assert code == 0, out
    code, out = _as_postgres(cluster, standby, f"{BIN}/pg_controldata $({DATA_DIR}) | grep 'Database cluster state'")
    assert code == 0 and out.endswith("shut down in recovery"), out
