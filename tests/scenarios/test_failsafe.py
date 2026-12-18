"""The primary keeps taking writes while etcd has no quorum, on slow lossy links.

With DCS failsafe mode, a primary that cannot update its leader key keeps
running if every member answers its POST /failsafe; Patroni gives each call
2 s and one retry. Every link between members is shaped, then etcd traffic
between members is dropped on every member (each etcd stays up with no
quorum; PostgreSQL replication and Patroni's REST API still flow). For longer
than the leader key's TTL the primary must stay primary and keep
acknowledging writes, and nothing acknowledged may be lost.
"""
from __future__ import annotations

import json

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.scenarios.test_major_upgrade import _scope

ETCD_PORTS = "2379:2384"  # client and peer ports, container and host mappings
OUTAGE_SECONDS = 120
MAX_GAP_SECONDS = 15

CELLS = [pytest.param(1, 0, id="rtt1ms-loss0pct"), pytest.param(300, 5, id="rtt300ms-loss5pct")]


def _cut_etcd(faults, name: str) -> None:
    peers = [peer.ip for other, peer in BASE_NODES.items() if other != name]
    lines = []
    for peer in peers:
        lines += [f"iptables -I INPUT -s {peer} -p tcp --dport {ETCD_PORTS} -j DROP",
                  f"iptables -I OUTPUT -d {peer} -p tcp --dport {ETCD_PORTS} -j DROP"]
    faults._in_netns(BASE_NODES[name].container_name, "\n".join(lines))


def _uncut_etcd(faults, name: str) -> None:
    faults._in_netns(BASE_NODES[name].container_name, "iptables -F INPUT\niptables -F OUTPUT")


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("rtt_ms,loss_pct", CELLS)
def test_primary_survives_etcd_without_quorum(cluster, faults, pg_password, rtt_ms, loss_pct):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    config = json.loads(cluster.etcd_cmd("postgres-node1", "get", "--print-value-only", f"/patroni/{_scope(cluster)}/config"))
    assert config.get("failsafe_mode") is True, f"failsafe_mode is not on: {config.get('failsafe_mode')!r}"
    link = Link(delay_ms=rtt_ms / 2, jitter_ms=rtt_ms / 20, loss_pct=loss_pct)
    leader = cluster.get_leader()
    try:
        for name, cfg in BASE_NODES.items():
            faults.shape(cfg.container_name, [p.ip for o, p in BASE_NODES.items() if o != name], link)
        with MeasuredRun(cluster, pg_password, f"failsafe-rtt{rtt_ms}ms-loss{loss_pct}pct") as run:
            run.settle(20)
            run.timeline.mark("etcd cut", rtt_ms=rtt_ms, loss_pct=loss_pct)
            for name in BASE_NODES:
                _cut_etcd(faults, name)
            run.settle(OUTAGE_SECONDS)
            run.timeline.mark("etcd restored")
            run.extra["leader_during"] = (cluster.patroni_status(node_for_member(leader)) or {}).get("role")
            for name in BASE_NODES:
                _uncut_etcd(faults, name)
            run.settle(20)
    finally:
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)
        cluster.wait_for_healthy(expected_members=3, timeout=600)

    demoted = [e for e in run.timeline.events
               if e.get("kind") == "member" and e.get("member") == leader and e.get("role") not in (None, "primary")]
    assert not demoted, f"the primary was demoted while etcd had no quorum: {demoted[:3]}"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
        assert result.rto_seconds is not None and result.rto_seconds <= MAX_GAP_SECONDS, (
            f"{result.writer}: writes stopped for {result.rto_seconds} s while etcd had no quorum")
