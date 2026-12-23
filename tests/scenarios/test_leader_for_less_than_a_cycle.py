"""A leader that ends within its first cycle, and the leader before it.

Under quorum commit a member that takes over writes itself into Patroni's
/sync key only in its next cycle; until then /sync names the leader before it,
which Patroni lets promote with no other member answering. Here the primary is
stopped, the member that takes over acknowledges a row and is killed with the
third member before that next cycle, and the first primary comes back while
the other's Patroni does not yet run. It must not promote on its own word: the
member that holds the row takes over once its Patroni runs, and the row is
there.

Patroni learns within a second that its promotion is done, and writes /sync
in the cycle after; it writes it too once it has waited long enough for a
promotion that is slow. Each replica carries a watcher that stops its Patroni
the moment its PostgreSQL has been told to promote or has left recovery, which
is before either.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import PATRONI_COMMAND_LINE
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import member_name, node_for_member
from tests.helpers.waiting import wait_until
from tests.scenarios.test_major_upgrade import _scope

PSQL = "psql -X -h /var/run/postgresql -d postgres -Atc"
# Stops Patroni as soon as this member's PostgreSQL is a primary or has been
# told to become one. A promotion that waits on the stopped primary's address
# takes longer than Patroni waits for it, and Patroni then writes /sync while
# PostgreSQL is still in recovery: the promote file PostgreSQL has not yet
# taken up shows that promotion early enough. It runs as root, which may
# signal Patroni, and asks PostgreSQL as the postgres user.
FREEZE_ON_PROMOTION = (
    f"D=$({DATA_DIR}); "
    f"until [ -e $D/promote ] || [ \"$(runuser -u postgres -- {PSQL} 'SELECT pg_is_in_recovery()' 2>/dev/null)\" = f ]; "
    "do sleep 0.02; done; "
    f"kill -STOP $(pgrep -fx '{PATRONI_COMMAND_LINE}')"
)


def _sql(cluster, node: str, statement: str) -> tuple[int, str]:
    out = cluster._container(node).exec_run(["sh", "-c", f'{PSQL} "{statement}"'], user="postgres")
    return out.exit_code, out.output.decode(errors="replace").strip()


def _reads(cluster, node: str, key: str) -> bool:
    """Whether node's etcd answers a read of key, which takes a quorum."""
    try:
        return bool(cluster.etcd_cmd(node, "get", "--print-value-only", key, retries=1))
    except Exception:
        return False


def _role(cluster, node: str) -> str:
    return (cluster.patroni_status(node) or {}).get("role", "")


@pytest.mark.timeout(1500)
def test_the_leader_before_a_short_lived_one_does_not_promote_on_its_own_word(cluster, faults):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    first = node_for_member(cluster.get_leader())
    others = [n for n in BASE_NODES if n != first]
    cluster.exec_sql("CREATE TABLE short_lived_leader (v int PRIMARY KEY)")
    cluster.exec_sql("INSERT INTO short_lived_leader VALUES (1)")
    sync_key = f"/patroni/{_scope(cluster)}/sync"
    # Patroni takes the replicas into /sync one after the other: wait for both.
    names = sorted(member_name(BASE_NODES[n].ip) for n in others)
    before = wait_until("/sync names the primary and both replicas", lambda: next(
        (k for k in [json.loads(cluster.etcd_cmd(first, "get", "--print-value-only", sync_key) or "{}")]
         if k.get("leader") == member_name(BASE_NODES[first].ip) and k.get("quorum") == 1
         and sorted((k.get("sync_standby") or "").split(",")) == names), None), timeout=180, every=2)

    # The primary goes; the member that takes over has its Patroni stopped
    # before the cycle that writes it into /sync.
    for n in others:
        cluster._container(n).exec_run(["sh", "-c", FREEZE_ON_PROMOTION], detach=True)
    cluster._container(first).stop(timeout=30)
    second = wait_until("another member's PostgreSQL takes over",
                        lambda: next((n for n in others if _sql(cluster, n, "SELECT pg_is_in_recovery()") == (0, "f")), None),
                        timeout=120, every=0.2)
    third = next(n for n in others if n != second)
    code, out = _sql(cluster, second, "INSERT INTO short_lived_leader VALUES (2)")
    assert code == 0, f"the member that took over did not acknowledge the row: {out}"
    still = json.loads(cluster.etcd_cmd(second, "get", "--print-value-only", sync_key))
    assert still["leader"] == before["leader"], f"/sync already names the new leader, the case tests nothing: {still}"
    faults.kill(cluster._container(third).name)
    faults.kill(cluster._container(second).name)

    # The first primary comes back, and the second member's etcd with it, so
    # etcd has its quorum; the second member's Patroni is held.
    faults.start(cluster._container(first).name)
    faults.start(cluster._container(second).name)
    wait_until("the second member's Patroni is held",
               lambda: cluster._container(second).exec_run(["supervisorctl", "stop", "patroni"]).exit_code == 0, timeout=60, every=1)
    wait_until("the first primary's Patroni answers", lambda: cluster.patroni_status(first), timeout=300, every=1)
    wait_until("etcd has its quorum again", lambda: _reads(cluster, first, sync_key), timeout=180, every=2)
    # Patroni tries a refused promotion again after 30 s, and an attempt reads
    # what the one before it left in etcd: the watch spans a second attempt.
    watched = time.time()
    while time.time() < watched + 90:
        assert _role(cluster, first) not in ("primary", "master"), \
            f"the first primary promoted on its own word {time.time() - watched:.0f} s after etcd had its quorum, without row 2"
        time.sleep(1)
    refused = cluster._container(first).exec_run(
        ["sh", "-c", "cat /var/log/supervisor/patroni.*.log | grep -c 'promotion refused: .* took the leader key after'"]).output.decode().strip()
    assert refused.isdigit() and int(refused) >= 2, \
        f"the first primary did not promote, and was refused {refused} times: without a second refusal the case tests nothing"

    # With its Patroni running, the member that holds the row takes over.
    assert cluster._container(second).exec_run(["supervisorctl", "start", "patroni"]).exit_code == 0
    wait_until("the member that held the row leads", lambda: _role(cluster, second) in ("primary", "master"), timeout=300, every=2)
    assert _sql(cluster, second, "SELECT v FROM short_lived_leader ORDER BY v") == (0, "1\n2")
    faults.start(cluster._container(third).name)
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    assert cluster.exec_sql("SELECT v FROM short_lived_leader ORDER BY v") == [(1,), (2,)]
