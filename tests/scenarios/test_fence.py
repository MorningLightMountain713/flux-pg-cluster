"""A primary whose Patroni stalls is stopped by its fence before a replica promotes.

Patroni on the primary is frozen (SIGSTOP, every thread) while etcd and the
network stay healthy: it renews neither the leader key nor the fence. The fence
stops PostgreSQL ``ttl`` − ``safety_margin`` after Patroni's last keepalive;
the leader key expires ``ttl`` after its last update, and only then may a
replica promote. Without a fence the old primary keeps running beside the new
one. The old primary's stop (its fence's kill or a shutdown request) must come
before the first promotion, all on the host's clock, and no acknowledged write
may be lost.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.scenarios.test_failsafe_one_sided import _pg_log_times, stops

PROMOTION_WAIT_SECONDS = 120


@pytest.mark.timeout(1200)
def test_stalled_patroni_on_the_primary_is_fenced_before_a_replica_promotes(cluster, faults, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    primary = node_for_member(cluster.get_leader())
    container = BASE_NODES[primary].container_name
    pid = None
    try:
        with MeasuredRun(cluster, pg_password, "fence-stalled-patroni") as run:
            run.settle(20)
            frozen_at = datetime.fromtimestamp(run.timeline.mark("primary's Patroni frozen", member=primary),
                                               timezone.utc).replace(tzinfo=None)
            pid = faults.freeze_patroni(container)
            promoted: dict[str, list[datetime]] = {}
            deadline = time.time() + PROMOTION_WAIT_SECONDS
            while time.time() < deadline and not any(promoted.values()):
                time.sleep(1)
                promoted = {n: [t for t in _pg_log_times(cluster, n, "selected new timeline ID") if t >= frozen_at]
                            for n in BASE_NODES if n != primary}
            run.settle(10)
            stopped = stops(cluster, primary, frozen_at)
            run.timeline.mark("primary's Patroni resumed", member=primary)
            faults.resume(container, pid)
            pid = None
            cluster.wait_for_healthy(expected_members=3, timeout=600)
            run.settle(10)
            run.extra["old_primary_stops"] = [str(t) for t in stopped]
            run.extra["promotions"] = {n: [str(t) for t in ts] for n, ts in promoted.items()}
    finally:
        if pid is not None:
            faults.resume(container, pid)

    assert any(promoted.values()), "no replica took over from the frozen primary: the case proves nothing"
    first = min(t for ts in promoted.values() for t in ts)
    assert stopped and stopped[0] <= first, (
        f"a replica promoted at {first} while the old primary {primary} was still running "
        f"(its stops after the freeze: {stopped})")
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
