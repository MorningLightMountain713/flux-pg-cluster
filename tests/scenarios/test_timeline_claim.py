"""Two promotions never take the same timeline ID.

With the claims removed (``claim=removed``) the case is the one a member of an
earlier image leaves: it claims nothing, and only the leader key it took
records its promotion.

The primary is killed; the replica that promotes has its PostgreSQL killed
and its Patroni stopped the moment PostgreSQL logs the timeline it selected,
before the last replica can read that timeline's history file (its etcd member
stays up, so etcd keeps its quorum). The last replica then promotes. It must
select a higher timeline ID than the one taken, and both stopped members,
started again, must rejoin (a branch with the same ID would leave one unable to
stream, and pg_rewind could not see the divergence). No acknowledged write may
be lost.
"""
from __future__ import annotations

import re
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member

SELECTED = re.compile(r"selected new timeline ID: (\d+)")


def _selected(cluster, node: str) -> list[int]:
    out = cluster._container(node).exec_run(
        ["sh", "-c", "grep -h 'selected new timeline ID' /var/log/supervisor/patroni.err.log || true"]
    ).output.decode(errors="replace")
    return [int(m.group(1)) for m in SELECTED.finditer(out)]


CLEAR_CLAIMS = (
    ". /etc/cluster_env; "
    "if [ \"$SSL_ENABLED\" = true ]; then "
    "  T='--cacert=/etc/ssl/cluster/ca/ca.crt --cert=/etc/ssl/cluster/etcd/client.crt --key=/etc/ssl/cluster/etcd/client.key'; "
    "  E=https://127.0.0.1:$ETCD_CLIENT_PORT; "
    "else T=''; E=http://127.0.0.1:$ETCD_CLIENT_PORT; fi; "
    "etcdctl $T --endpoints=$E del --prefix /flux-pg/$PATRONI_SCOPE/timeline/"
)


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("claim", ["kept", "removed"])
def test_a_second_promotion_never_reuses_a_timeline_id(cluster, faults, pg_password, claim):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    first = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != first]
    before = {n: _selected(cluster, n) for n in replicas}
    with MeasuredRun(cluster, pg_password, "timeline-claim") as run:
        run.settle(10)
        run.timeline.mark("primary killed", member=first)
        faults.kill(BASE_NODES[first].container_name)
        promoted, taken = None, None
        deadline = time.time() + 120
        while promoted is None:
            assert time.time() < deadline, "no replica promoted after the primary was killed"
            for n in replicas:
                new = _selected(cluster, n)[len(before[n]):]
                if new:
                    promoted, taken = n, new[0]
                    break
            else:
                time.sleep(0.2)
        target = cluster._container(promoted)
        target.exec_run(["pkill", "-KILL", "-x", "postgres"])
        target.exec_run(["supervisorctl", "stop", "patroni"])
        run.timeline.mark(f"promoted replica's PostgreSQL killed and Patroni stopped after selecting timeline {taken}",
                          member=promoted)
        last = next(n for n in replicas if n != promoted)
        if claim == "removed":
            # As a member of an earlier image leaves it: no claim, only the leader key it took.
            out = cluster._container(last).exec_run(["sh", "-c", CLEAR_CLAIMS]).output.decode(errors="replace")
            run.timeline.mark(f"timeline claims removed: {out.strip()}", member=last)
        chosen = None
        deadline = time.time() + 180
        while chosen is None:
            assert time.time() < deadline, f"{last} never promoted"
            new = _selected(cluster, last)[len(before[last]):]
            if new:
                chosen = new[0]
            else:
                time.sleep(0.5)
        run.extra["timelines"] = {"taken": taken, "chosen": chosen, "first": first, "promoted": promoted, "last": last}
        assert chosen > taken, f"{last} selected timeline {chosen}, which {promoted} had already taken ({taken})"
        faults.start(BASE_NODES[first].container_name)
        target.exec_run(["supervisorctl", "start", "patroni"])
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        run.settle(20)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
