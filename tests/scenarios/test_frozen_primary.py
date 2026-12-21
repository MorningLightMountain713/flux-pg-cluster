"""A primary frozen whole past ttl does not take the cluster back when it wakes.

The primary's container is paused (the cgroup freezer: PostgreSQL, Patroni,
etcd and the fence together) until a replica has promoted and taken writes.
The new primary's Patroni is then frozen (its etcd member keeps etcd's quorum)
and its lease revoked, as a woken etcd raft leader does to leases renewed with
the new leader meanwhile (etcd-io/etcd#22714), and the old primary is woken
while the new one cannot take its key back (patroni#3875's reproduction): the leader key is absent when
the old primary's Patroni renews from its stale view, and Patroni's DCS
recreates an absent key for it. Past its fence deadline the old primary must neither take the
key nor start PostgreSQL as primary again, and no acknowledged write may be
lost.
"""
from __future__ import annotations

import base64
import json
import time
from datetime import datetime, timezone

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member
from tests.scenarios.test_failsafe_one_sided import _pg_log_times

PROMOTION_WAIT_SECONDS = 180
WATCH_SECONDS = 90
WOKEN_ALONE_SECONDS = 10  # the woken primary's first cycles, with the new primary unable to answer
REJOIN_SECONDS = 15 * 60 + 600  # above the agent's stuck window plus a clone


def _scope(cluster, node: str) -> str:
    env = cluster._container(node).attrs["Config"]["Env"]
    return next((item.split("=", 1)[1] for item in env if item.startswith("PATRONI_SCOPE=")), "postgres-cluster")


def _leader_key(cluster, node: str, scope: str) -> tuple[str, int]:
    """The leader key's holder and lease, read through ``node``'s etcd; ("", 0) when absent."""
    out = json.loads(cluster.etcd_cmd(node, "get", f"/patroni/{scope}/leader", "-w", "json"))
    kvs = out.get("kvs") or []
    if not kvs:
        return "", 0
    return base64.b64decode(kvs[0]["value"]).decode(), int(kvs[0].get("lease", 0))


@pytest.mark.timeout(PROMOTION_WAIT_SECONDS + WATCH_SECONDS + REJOIN_SECONDS + 900)
def test_a_primary_frozen_past_ttl_does_not_take_the_cluster_back(cluster, faults, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_member = cluster.get_leader()
    old = node_for_member(old_member)
    container = BASE_NODES[old].container_name
    survivors = [n for n in BASE_NODES if n != old]
    scope = _scope(cluster, survivors[0])
    paused = False
    holders: list[str] = []
    try:
        with MeasuredRun(cluster, pg_password, "frozen-primary") as run:
            run.settle(20)
            run.timeline.mark("primary paused", member=old)
            faults.pause(container)
            paused = True
            new = None
            deadline = time.time() + PROMOTION_WAIT_SECONDS
            while new is None and time.time() < deadline:
                time.sleep(2)
                new = next((n for n in survivors
                            if (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")), None)
            assert new is not None, "no replica took over from the paused primary: the case proves nothing"
            run.settle(15)  # the new primary acknowledges writes
            holder, lease = _leader_key(cluster, survivors[0], scope)
            assert holder and holder != old_member and lease, f"leader key {holder!r} lease {lease}"
            reader = next(n for n in survivors if n != new)
            new_container = BASE_NODES[new].container_name
            # Only its Patroni: pausing its whole container too would leave two of three etcd members frozen.
            frozen_patroni = faults.freeze_patroni(new_container)
            try:
                cluster.etcd_cmd(reader, "lease", "revoke", format(lease, "x"))
                woke = datetime.now(timezone.utc).replace(tzinfo=None)
                run.timeline.mark("new primary's Patroni frozen and its lease revoked, old primary woken", member=old)
                faults.unpause(container)
                paused = False
                alone = time.time() + WOKEN_ALONE_SECONDS
                while time.time() < alone:
                    try:
                        holders.append(_leader_key(cluster, reader, scope)[0])
                    except RuntimeError:
                        pass
                    time.sleep(0.5)
            finally:
                faults.resume(new_container, frozen_patroni)
            run.timeline.mark("new primary's Patroni resumed", member=new)
            end = time.time() + WATCH_SECONDS
            while time.time() < end:
                try:
                    holders.append(_leader_key(cluster, reader, scope)[0])
                except RuntimeError:
                    pass
                time.sleep(0.5)
            cluster.wait_for_healthy(expected_members=3, timeout=REJOIN_SECONDS)
            run.settle(10)
            run.extra["leader_key_holders_after_wake"] = sorted(set(holders))
    finally:
        if paused:
            faults.unpause(container)

    assert old_member not in holders, (
        f"the woken primary {old_member} took the leader key back (holders seen: {sorted(set(holders))})")
    restarted = [t for t in _pg_log_times(cluster, old, "starting primary after failure") if t >= woke]
    assert not restarted, f"the woken primary started PostgreSQL as primary again at {restarted}"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
