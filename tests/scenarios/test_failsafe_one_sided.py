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


import pytest

from tests.helpers.failsafe import assert_no_overlap, one_sided_outage
from tests.helpers.faults import Link


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("loss_pct", [5, 0])
def test_cut_off_primary_on_slow_links_never_overlaps_a_new_one(cluster, faults, pg_password, loss_pct):
    link = Link(delay_ms=150, jitter_ms=15, loss_pct=loss_pct)
    assert_no_overlap(*one_sided_outage(cluster, faults, pg_password,
                                        f"failsafe-one-sided-rtt300ms-loss{loss_pct}pct", link, rest_cut=False))


@pytest.mark.timeout(1800)
def test_unreachable_primary_hands_over_without_overlap(cluster, faults, pg_password):
    run, primary, stopped, promoted = one_sided_outage(cluster, faults, pg_password, "failsafe-one-sided-unreachable",
                                                       None, rest_cut=True)
    assert any(promoted.values()), "no replica took over from the unreachable primary: the case proves nothing"
    assert_no_overlap(run, primary, stopped, promoted)
