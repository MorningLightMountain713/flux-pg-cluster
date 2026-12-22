"""Failsafe availability and safety over lossy links, measured per outage.

Each run repeats the one-sided etcd outage of ``test_failsafe_one_sided`` (the
primary cut from etcd while its replicas keep etcd's quorum, every link shaped)
``--failsafe-outages`` times on one cluster, healing in between. Each outage is
one sample: the primary held while etcd was cut, or was demoted after some
seconds; when a replica promoted, the time from the old primary's stop to that
promotion; when the primary stopped after the DCS came back; and whether it was
kept, stopping neither during the cut nor after it.
Every outage must lose no acknowledged write and never overlap two primaries;
how often the primary is kept is the measurement, written to
``test-results/failsafe-evidence-<cell>-<time>.json`` with the Patroni the
members run (``patroni_patched``: the image's failsafe patch, or Patroni as
released).

Production timers; run with ``--timers production``.
"""
from __future__ import annotations

import json
import time
from datetime import datetime

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link
from tests.helpers.timeline import RESULTS_DIR
from tests.scenarios.test_failsafe_one_sided import OUTAGE_SECONDS, _assert_no_overlap, _one_sided_outage

# One-way delay per member (the round trip is twice it) and loss on every link.
CELLS = {
    "rtt300-loss1": Link(delay_ms=150, jitter_ms=15, loss_pct=1),
    "rtt300-loss2": Link(delay_ms=150, jitter_ms=15, loss_pct=2),
    "rtt300-loss5": Link(delay_ms=150, jitter_ms=15, loss_pct=5),
    "rtt300-loss10": Link(delay_ms=150, jitter_ms=15, loss_pct=10),
    "rtt700-loss5": Link(delay_ms=350, jitter_ms=35, loss_pct=5),
    "rtt50-loss5": Link(delay_ms=25, jitter_ms=3, loss_pct=5),
}


def _patroni_patched(cluster) -> bool:
    out = cluster._container(next(iter(BASE_NODES))).exec_run(
        ["sh", "-c", "grep -lE 'start_failsafe_round|PromiseKeeper' "
                     "/opt/patroni/lib/python3*/site-packages/patroni/ha.py || true"]).output.decode(errors="replace")
    return bool(out.strip())


def _sample(run, primary: str, stopped: list[datetime], promoted: dict[str, list[datetime]]) -> dict:
    cut_at = datetime.fromisoformat(run.extra["cut_at"])
    restored_at = datetime.fromisoformat(run.extra["restored_at"])
    during = [t for t in stopped if t < restored_at]
    first_stop = min(during) if during else None
    promotions = sorted(t for times in promoted.values() for t in times)
    outage_s = (restored_at - cut_at).total_seconds()
    return {
        "primary": primary,
        "kept": not stopped,
        "held": first_stop is None,
        "demoted_after_s": None if first_stop is None else round((first_stop - cut_at).total_seconds(), 1),
        "outage_minutes": round((outage_s if first_stop is None else (first_stop - cut_at).total_seconds()) / 60, 3),
        "stop_to_promotion_s": None if not (first_stop and promotions)
        else round((promotions[0] - first_stop).total_seconds(), 1),
        "stopped_after_restore_s": [round((t - restored_at).total_seconds(), 1) for t in stopped if t >= restored_at],
        "lost": {r.writer: len(r.lost) for r in run.results.values()},
        "longest_gap_s": {r.writer: round(r.longest_gap[1] - r.longest_gap[0], 1) if r.longest_gap else None
                          for r in run.results.values()},
    }


@pytest.mark.timeout(7200)
@pytest.mark.parametrize("cell", list(CELLS))
def test_failsafe_outages(cluster, faults, pg_password, request, cell):
    outages = int(request.config.getoption("--failsafe-outages"))
    patched = _patroni_patched(cluster)
    samples = []
    try:
        for i in range(outages):
            run, primary, stopped, promoted = _one_sided_outage(
                cluster, faults, pg_password, f"failsafe-evidence-{cell}-{i}", CELLS[cell], rest_cut=False)
            samples.append(_sample(run, primary, stopped, promoted))
            _assert_no_overlap(run, primary, stopped, promoted)
    finally:
        RESULTS_DIR.mkdir(exist_ok=True)
        (RESULTS_DIR / f"failsafe-evidence-{cell}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json").write_text(
            json.dumps({"cell": cell, "link": vars(CELLS[cell]), "patroni_patched": patched,
                        "outage_seconds": OUTAGE_SECONDS, "samples": samples}, indent=2))
