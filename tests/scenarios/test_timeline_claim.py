"""A promotion never takes a timeline ID another member has taken.

A member that promoted and went away before any peer held its history file
leaves a timeline ID that PostgreSQL would choose again. The case writes the
claim such a member leaves for the next timeline ID (in etcd, under the
cluster's system identifier), then kills the primary. The replica that
promotes must skip the claimed ID, and every member must rejoin on its
timeline: the history files written for the claimed IDs must not stop a
replica following, or the old primary rewinding. No acknowledged write may be
lost.
"""
from __future__ import annotations

import re
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member

SELECTED = re.compile(r"selected new timeline ID: (\d+)")

ETCDCTL = (
    ". /etc/cluster_env; "
    "if [ \"$TLS_ENABLED\" = true ]; then "
    "  T='--cacert=/etc/ssl/cluster/ca/ca.crt --cert=/etc/ssl/cluster/etcd/client.crt --key=/etc/ssl/cluster/etcd/client.key'; "
    "  E=https://127.0.0.1:$ETCD_CLIENT_PORT; "
    "else T=''; E=http://127.0.0.1:$ETCD_CLIENT_PORT; fi; "
    "etcdctl $T --endpoints=$E "
)


def _selected(cluster, node: str) -> list[int]:
    out = cluster._container(node).exec_run(
        ["sh", "-c", "grep -h 'selected new timeline ID' /var/log/supervisor/patroni.err.log || true"]
    ).output.decode(errors="replace")
    return [int(m.group(1)) for m in SELECTED.finditer(out)]


@pytest.mark.timeout(1800)
def test_a_promotion_skips_a_claimed_timeline_id(cluster, faults, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    first = node_for_member(cluster.get_leader())
    status = cluster.patroni_status(first) or {}
    timeline, system_id = status.get("timeline"), status.get("database_system_identifier")
    assert timeline and system_id, f"no timeline or system identifier from {first}: {status}"
    claimed = timeline + 1
    replicas = [n for n in BASE_NODES if n != first]
    before = {n: _selected(cluster, n) for n in replicas}
    out = cluster._container(replicas[0]).exec_run(["sh", "-c", ETCDCTL + (
        f"put /flux-pg/$PATRONI_SCOPE/timeline/{system_id}/{claimed} node-gone")]).output.decode(errors="replace")
    assert "OK" in out, f"claim not written: {out}"
    with MeasuredRun(cluster, pg_password, "timeline-claim") as run:
        run.settle(10)
        run.timeline.mark(f"timeline {claimed} claimed by a member that is gone; primary killed", member=first)
        faults.kill(BASE_NODES[first].container_name)
        chosen, chooser = None, None
        deadline = time.time() + 180
        while chosen is None:
            assert time.time() < deadline, "no replica promoted after the primary was killed"
            for n in replicas:
                new = _selected(cluster, n)[len(before[n]):]
                if new:
                    chosen, chooser = new[0], n
                    break
            else:
                time.sleep(1)
        run.extra["timelines"] = {"before": timeline, "claimed": claimed, "chosen": chosen, "chooser": chooser}
        assert chosen > claimed, f"{chooser} selected timeline {chosen}, which another member had claimed"
        faults.start(BASE_NODES[first].container_name)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        run.settle(20)
        on = {n: (cluster.patroni_status(n) or {}).get("timeline") for n in BASE_NODES}
        assert set(on.values()) == {chosen}, f"members' timelines {on}, want all on {chosen}"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
