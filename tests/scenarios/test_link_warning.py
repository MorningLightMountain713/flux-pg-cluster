"""A link too long for etcd's election timeout is reported when it becomes so, once.

Every member's links go from 40 ms to 300 ms round trip and back. Each agent must
log each of its two links once as over a tenth of the election timeout, nothing
more while they stay slow, and once as within it again.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link

SLOW, CLEAR = "is over a tenth of etcd's election timeout", "within a tenth of etcd's election timeout"
# The agent judges a link on its last nine round trips, one per RECONCILE_INTERVAL_SECONDS (5).
WINDOW = 45


def _shape(faults, rtt_ms: int) -> None:
    for name, cfg in BASE_NODES.items():
        peers = [peer.ip for other, peer in BASE_NODES.items() if other != name]
        faults.shape(cfg.container_name, peers, Link(delay_ms=rtt_ms / 2, jitter_ms=rtt_ms / 20, loss_pct=0))


def _lines(cluster, text: str) -> dict[str, list[str]]:
    found = {}
    for name in BASE_NODES:
        out = cluster._container(name).exec_run(
            ["sh", "-c", "cat /var/log/supervisor/updater.out.log /var/log/supervisor/updater.err.log"]).output.decode()
        found[name] = [line for line in out.splitlines() if text in line]
    return found


def _counts(cluster) -> tuple[list[int], list[int]]:
    return tuple([len(lines) for lines in _lines(cluster, text).values()] for text in (SLOW, CLEAR))


def _wait_for(cluster, slow: int, clear: int, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    want = ([slow] * len(BASE_NODES), [clear] * len(BASE_NODES))
    while (got := _counts(cluster)) != want:
        assert time.monotonic() < deadline, f"slow and clear lines per member {got}, wanted {want}"
        time.sleep(5)


@pytest.mark.timeout(1500)
def test_a_slow_link_is_reported_once_when_it_starts_and_once_when_it_ends(cluster, faults):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    _shape(faults, 40)
    time.sleep(2 * WINDOW)
    assert _counts(cluster) == ([0, 0, 0], [0, 0, 0]), "a link was reported at 40 ms"

    _shape(faults, 300)
    _wait_for(cluster, slow=2, clear=0, timeout=4 * WINDOW)
    for name, lines in _lines(cluster, SLOW).items():
        print(name, lines)
        assert len({line.split("link to ")[1].split(":")[0] for line in lines}) == 2, f"{name} reported one link twice"
    time.sleep(2 * WINDOW)
    assert _counts(cluster) == ([2, 2, 2], [0, 0, 0]), "a link still slow was reported again"

    _shape(faults, 40)
    _wait_for(cluster, slow=2, clear=2, timeout=4 * WINDOW)
