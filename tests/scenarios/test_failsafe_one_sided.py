"""A primary cut off from etcd while its replicas keep etcd's quorum never overlaps a new primary.

Only the primary's etcd traffic is dropped: the replicas still hold etcd's
quorum and see the leader key expire, and they keep the primary as leader only
for ttl after each POST /failsafe they accept. A replica may promote only after
the old primary has stopped taking writes: the old primary's shutdown request,
or its fence's kill, is logged before the new primary selects its timeline
(all on the host's clock). No acknowledged write may be lost.

On slow links, lossy or not, the primary's failsafe calls sometimes fail. With its REST
API also cut from the replicas (requests time out), the primary cannot hold on
and a replica must take over once the primary's last accepted round has
expired.

Production timers; run with ``--timers production``.
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timezone

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.scenarios.test_failsafe import ETCD_PORTS

OUTAGE_SECONDS = 120

REST_PORT = "8008"

STAMP = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC")


def _pg_log_times(cluster, name: str, needle: str) -> list[datetime]:
    out = cluster._container(name).exec_run(
        ["sh", "-c", f"grep -h -- '{needle}' /var/log/supervisor/patroni.err.log || true"]).output.decode(errors="replace")
    return [datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S.%f")
            for m in (STAMP.match(line) for line in out.splitlines()) if m]


FENCE_KILL = re.compile(r"fence: killed ([1-9]\d*) PostgreSQL processes at (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC")


def stops(cluster, name: str, since: datetime) -> list[datetime]:
    """When PostgreSQL on ``name`` stopped taking writes after ``since``: each shutdown request Patroni made, and
    each time the fence killed it (no shutdown request is logged then)."""
    out = cluster._container(name).exec_run(
        ["sh", "-c", "cat /var/log/supervisor/fence.out.log /var/log/supervisor/fence.err.log 2>/dev/null || true"]
    ).output.decode(errors="replace")
    kills = [datetime.strptime(m.group(2), "%Y-%m-%d %H:%M:%S.%f") for m in FENCE_KILL.finditer(out)]
    return sorted(t for t in _pg_log_times(cluster, name, "shutdown request") + kills if t >= since)


def _cut(peers: list[str], ports: str) -> str:
    return "\n".join(f"iptables -I INPUT -s {ip} -p tcp --dport {ports} -j DROP\n"
                     f"iptables -I OUTPUT -d {ip} -p tcp --dport {ports} -j DROP\n"
                     f"iptables -I INPUT -s {ip} -p tcp --sport {ports} -j DROP\n"
                     f"iptables -I OUTPUT -d {ip} -p tcp --sport {ports} -j DROP" for ip in peers)


def _one_sided_outage(cluster, faults, pg_password, label: str, link, rest_cut: bool):
    """Cut the primary's etcd (and with rest_cut its REST API) from the replicas
    for OUTAGE_SECONDS; return the run, the old primary, its shutdown requests
    and each replica's promotions during the outage."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    peers = [cfg.ip for name, cfg in BASE_NODES.items() if name != primary]
    try:
        if link is not None:
            for name, cfg in BASE_NODES.items():
                faults.shape(cfg.container_name, [p.ip for o, p in BASE_NODES.items() if o != name], link)
        with MeasuredRun(cluster, pg_password, label) as run:
            run.settle(20)
            cut_at = datetime.fromtimestamp(run.timeline.mark("primary's etcd cut", member=primary), timezone.utc)
            cut_at = cut_at.replace(tzinfo=None)
            run.extra["cut_at"] = str(cut_at)
            faults._in_netns(BASE_NODES[primary].container_name, _cut(peers, ETCD_PORTS))
            if rest_cut:
                # Only once a failsafe round has been accepted: the first round of an outage is never repeated.
                deadline = time.time() + 60
                while not (cluster.patroni_status(primary) or {}).get("failsafe_mode_is_active"):
                    assert time.time() < deadline, "the primary never ran on failsafe"
                    time.sleep(0.5)
                run.timeline.mark("primary's REST API cut", member=primary)
                faults._in_netns(BASE_NODES[primary].container_name, _cut(peers, REST_PORT))
            run.settle(OUTAGE_SECONDS)
            restored = run.timeline.mark("primary's etcd restored")
            run.extra["restored_at"] = str(datetime.fromtimestamp(restored, timezone.utc).replace(tzinfo=None))
            faults._in_netns(BASE_NODES[primary].container_name, "iptables -F INPUT\niptables -F OUTPUT")
            for cfg in BASE_NODES.values():
                faults.heal(cfg.container_name)
            cluster.wait_for_healthy(expected_members=3, timeout=600)
            run.settle(20)
            stopped = stops(cluster, primary, cut_at)
            promoted = {n: [t for t in _pg_log_times(cluster, n, "selected new timeline ID") if t >= cut_at]
                        for n in BASE_NODES if n != primary}
            run.extra["old_primary_shutdown_requests"] = [str(t) for t in stopped]
            run.extra["promotions"] = {n: [str(t) for t in ts] for n, ts in promoted.items()}
    finally:
        faults._in_netns(BASE_NODES[primary].container_name, "iptables -F INPUT\niptables -F OUTPUT")
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)

    return run, primary, stopped, promoted


def _assert_no_overlap(run, primary, stopped, promoted) -> None:
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    for name, times in promoted.items():
        for t in times:
            assert any(s <= t for s in stopped), (
                f"{name} promoted at {t} while the old primary {primary} was still running "
                f"(its shutdown requests: {stopped})")


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("loss_pct", [5, 0])
def test_cut_off_primary_on_slow_links_never_overlaps_a_new_one(cluster, faults, pg_password, loss_pct):
    link = Link(delay_ms=150, jitter_ms=15, loss_pct=loss_pct)
    _assert_no_overlap(*_one_sided_outage(cluster, faults, pg_password,
                                          f"failsafe-one-sided-rtt300ms-loss{loss_pct}pct", link, rest_cut=False))


@pytest.mark.timeout(1800)
def test_unreachable_primary_hands_over_without_overlap(cluster, faults, pg_password):
    run, primary, stopped, promoted = _one_sided_outage(cluster, faults, pg_password, "failsafe-one-sided-unreachable",
                                                        None, rest_cut=True)
    assert any(promoted.values()), "no replica took over from the unreachable primary: the case proves nothing"
    _assert_no_overlap(run, primary, stopped, promoted)
