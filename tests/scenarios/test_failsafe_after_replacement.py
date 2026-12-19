"""The primary keeps taking writes while etcd has no quorum, after a member was replaced.

FluxOS moves a replica to another node: the Flux API lists the new member set,
the old member stops, and a fresh one starts at a new address and joins. Every
member must keep requiring the cluster's certificate on Patroni's REST API
writes throughout, and Patroni's failsafe topology must name the new member,
not the old one: with etcd traffic between the members cut for longer than the
leader key's TTL, the primary must stay primary, keep acknowledging writes,
and lose nothing.

Production timers; run with ``--timers production``.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.measure import MeasuredRun, member_name, node_for_member
from tests.scenarios.test_failsafe import ETCD_PORTS, MAX_GAP_SECONDS, OUTAGE_SECONDS
from tests.scenarios.test_major_upgrade import _scope

NEW = "test-node4"


def _cut_etcd(faults, members: dict, name: str) -> None:
    lines = []
    for other, cfg in members.items():
        if other != name:
            lines += [f"iptables -I INPUT -s {cfg.ip} -p tcp --dport {ETCD_PORTS} -j DROP",
                      f"iptables -I OUTPUT -d {cfg.ip} -p tcp --dport {ETCD_PORTS} -j DROP"]
    faults._in_netns(members[name].container_name, "\n".join(lines))


def _uncut_etcd(faults, members: dict, name: str) -> None:
    faults._in_netns(members[name].container_name, "iptables -F INPUT\niptables -F OUTPUT")


def _patroni_yml(cluster, name: str) -> str:
    return cluster._container(name).exec_run(["cat", "/etc/patroni/patroni.yml"]).output.decode(errors="replace")


@pytest.mark.timeout(3600)
def test_primary_survives_etcd_without_quorum_after_a_replacement(cluster, faults, mock_api, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = node_for_member(cluster.get_leader())
    victim = next(n for n in BASE_NODES if n != leader)
    members = {n: cfg for n, cfg in BASE_NODES.items() if n != victim} | {NEW: EXTRA_NODES[NEW]}
    try:
        mock_api.set_nodes([cfg.ip for cfg in members.values()])
        cluster.kill_node(victim)
        cluster.spawn_fresh_node(NEW)
        deadline = time.time() + 900
        while True:
            listed = cluster.etcd_cmd(leader, "member", "list")
            if member_name(BASE_NODES[victim].ip) not in listed and member_name(EXTRA_NODES[NEW].ip) in listed:
                break
            assert time.time() < deadline, f"etcd membership did not move to the new member:\n{listed}"
            time.sleep(10)
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        # Each member's REST access settles once it has seen every member's advert.
        deadline = time.time() + 300
        while not all("\n  verify_client: optional\n" in _patroni_yml(cluster, n) for n in members):
            assert time.time() < deadline, "the members did not all require the cluster's certificate"
            time.sleep(5)
        failsafe = json.loads(cluster.etcd_cmd(leader, "get", "--print-value-only", f"/patroni/{_scope(cluster)}/failsafe"))

        with MeasuredRun(cluster, pg_password, "failsafe-after-replacement") as run:
            run.extra["failsafe_topology"] = failsafe
            run.settle(20)
            run.timeline.mark("etcd cut")
            for name in members:
                _cut_etcd(faults, members, name)
            run.settle(OUTAGE_SECONDS)
            run.timeline.mark("etcd restored")
            for name in members:
                _uncut_etcd(faults, members, name)
            run.settle(20)
        # Every member runs this release: none may ever drop the certificate
        # requirement, whether a member is joining or the replaced one is down.
        flips = {n: cluster._container(n).exec_run(["grep", "-c", "a member does not present a certificate",
                                                    "/var/log/supervisor/updater.out.log"]).output.decode().strip()
                 for n in members}
    finally:
        for name in members:
            _uncut_etcd(faults, members, name)
        cluster.remove_fresh_node(NEW)
        mock_api.set_nodes([cfg.ip for cfg in BASE_NODES.values()])

    assert all(v == "0" for v in flips.values()), f"a member dropped the certificate requirement: {flips}"
    assert member_name(EXTRA_NODES[NEW].ip) in failsafe and member_name(BASE_NODES[victim].ip) not in failsafe, \
        f"the failsafe topology does not name the new member set: {failsafe}"
    primary = member_name(BASE_NODES[leader].ip)
    demoted = [e for e in run.timeline.events
               if e.get("kind") == "member" and e.get("member") == primary and e.get("role") not in (None, "primary")]
    assert not demoted, f"the primary was demoted while etcd had no quorum: {demoted[:3]}"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
        assert result.rto_seconds is not None and result.rto_seconds <= MAX_GAP_SECONDS, (
            f"{result.writer}: writes stopped for {result.rto_seconds} s while etcd had no quorum")
