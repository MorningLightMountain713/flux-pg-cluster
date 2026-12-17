"""§7 #5 and #6: etcd's space quota, compaction, and the cluster at NOSPACE.

Run with a small quota and a short compaction retention so the effects show in
minutes, for example:

    --etcd-env ETCD_QUOTA_BACKEND_BYTES=67108864 --etcd-env ETCD_AUTO_COMPACTION_RETENTION=1m

``test_rewritten_history_stays_under_quota`` rewrites one key far past the quota
in total: compaction must keep the backend below the quota with no alarm.

``test_nospace_and_recovery`` fills the keyspace with live keys, which no
compaction can free, and records what PostgreSQL, Patroni and the agent do
while etcd refuses writes; then it recovers etcd by the documented steps
(delete, compact, defragment, disarm) and checks no acknowledged write was lost
and no member forced a new etcd cluster.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun

ETCDCTL_ENV = {
    "ETCDCTL_ENDPOINTS": "https://127.0.0.1:2379",
    "ETCDCTL_CERT": "/etc/ssl/cluster/etcd/client.crt",
    "ETCDCTL_KEY": "/etc/ssl/cluster/etcd/client.key",
    "ETCDCTL_CACERT": "/etc/ssl/cluster/ca/ca.crt",
}
NODE = "postgres-node1"


@pytest.fixture
def quota_bytes(request) -> int:
    env = dict(item.split("=", 1) for item in request.config.getoption("--etcd-env"))
    if "ETCD_QUOTA_BACKEND_BYTES" not in env:
        pytest.skip("needs --etcd-env ETCD_QUOTA_BACKEND_BYTES=<small quota>")
    return int(env["ETCD_QUOTA_BACKEND_BYTES"])


def _sh(cluster, node: str, script: str) -> tuple[int, str]:
    code, output = cluster._container(node).exec_run(["sh", "-c", script], environment=ETCDCTL_ENV)
    return code, output.decode(errors="replace")


def _status(cluster, node: str) -> dict:
    code, output = _sh(cluster, node, "etcdctl endpoint status -w json")
    assert code == 0, output
    return json.loads(output)[0]["Status"]


def _alarms(cluster, node: str) -> str:
    return _sh(cluster, node, "etcdctl alarm list")[1].strip()


def _member_ids(cluster) -> set[str]:
    code, output = _sh(cluster, NODE, "etcdctl member list -w json")
    assert code == 0, output
    return {format(m["ID"], "x") for m in json.loads(output)["members"]}


@pytest.mark.timeout(1800)
def test_rewritten_history_stays_under_quota(cluster, pg_password, quota_bytes):
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    value_kb = 100
    total = 4 * quota_bytes
    writes = total // (value_kb * 1024)
    # ~24 MB of history a minute: several quotas in total, never one quota inside a retention window.
    script = (
        f"v=$(head -c {value_kb * 768} /dev/urandom | base64 -w0); i=0; "
        f"while [ $i -lt {writes} ]; do etcdctl put /harness/rewritten \"$v$i\" >/dev/null || exit 1; i=$((i+1)); sleep 0.25; done"
    )
    sizes = []
    with MeasuredRun(cluster, pg_password, "etcd-rewritten-history") as run:
        run.timeline.mark("rewriting", writes=writes, value_kb=value_kb, quota_bytes=quota_bytes)
        code, output = _sh(cluster, NODE, script)
        for name in BASE_NODES:
            status = _status(cluster, name)
            sizes.append({"member": name, "dbSize": status["dbSize"], "dbSizeInUse": status["dbSizeInUse"]})
        run.extra.update(fill_exit=code, fill_output=output[-500:], sizes=sizes, alarms=_alarms(cluster, NODE))
    assert code == 0, f"a rewrite was refused: {output[-500:]}"
    assert run.extra["alarms"] == "", run.extra["alarms"]
    assert all(s["dbSize"] < quota_bytes for s in sizes), sizes
    for result in run.results.values():
        assert not result.lost


@pytest.mark.timeout(2400)
def test_nospace_and_recovery(cluster, pg_password, quota_bytes):
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    members_before = _member_ids(cluster)
    # The value goes on stdin: as an argument it would pass the kernel's
    # 128 KiB limit on one argument.
    script = (
        "head -c 393216 /dev/urandom | base64 -w0 > /tmp/harness-filler; i=0; "
        "while out=$(etcdctl put /harness/filler/$i < /tmp/harness-filler 2>&1); do i=$((i+1)); done; "
        "rm -f /tmp/harness-filler; echo \"$i $out\""
    )
    with MeasuredRun(cluster, pg_password, "etcd-nospace") as run:
        run.settle(10)
        t_fill = run.timeline.mark("filling keyspace with live keys")
        _, output = _sh(cluster, NODE, script)
        t_nospace = run.timeline.mark("NOSPACE", fill=output.strip()[-300:], alarms=_alarms(cluster, NODE))
        run.extra["fill_seconds"] = round(t_nospace - t_fill, 1)
        assert "NOSPACE" in _alarms(cluster, NODE), f"etcd never reached its quota: {output.strip()[-300:]}"
        # Hold NOSPACE for longer than the agent's three-cycle quorum probe and Patroni's ttl.
        run.settle(300)
        run.extra["agent_log_during_nospace"] = {
            name: _sh(cluster, name, "grep -iE 'quorum|dead|force-new|recover|nospace|space' /var/log/supervisor/updater.out.log | tail -40")[1]
            for name in BASE_NODES
        }
        t_recover = run.timeline.mark("recovering: delete, compact, defragment, disarm")
        recovery = _sh(cluster, NODE, (
            "etcdctl del --prefix /harness/filler/ >/dev/null && "
            "rev=$(etcdctl endpoint status -w json | sed -n 's/.*\"revision\":\\([0-9]*\\).*/\\1/p') && "
            "etcdctl compaction --physical $rev && "
            "etcdctl defrag --cluster && etcdctl alarm disarm && etcdctl alarm list"
        ))
        run.extra["recovery"] = recovery[1][-1000:]
        run.wait_for_writes_after(t_recover, timeout=300)
        run.settle(20)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    assert recovery[0] == 0, recovery[1]
    assert _member_ids(cluster) == members_before, "a member left or a new etcd cluster was forced during NOSPACE"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
