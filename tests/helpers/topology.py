"""Members placed on links of different round trips."""
from __future__ import annotations

from tests.helpers.cluster import BASE_NODES
from tests.helpers.faults import Link


# Pair RTT (ms) and loss (%) for roles a, b, c: a and b are "near" each other.
TOPOLOGIES = {
    "two-near-one-far": {("a", "b"): (15, 0), ("a", "c"): (110, 0), ("b", "c"): (110, 0)},
    "triangle": {("a", "b"): (20, 0), ("a", "c"): (80, 0), ("b", "c"): (150, 0)},
    "far-and-lossy": {("a", "b"): (15, 0), ("a", "c"): (150, 2), ("b", "c"): (150, 2)},
    "near-and-overseas": {("a", "b"): (20, 0), ("a", "c"): (165, 1), ("b", "c"): (180, 1)},
    "intercontinental": {("a", "b"): (90, 0), ("a", "c"): (180, 0), ("b", "c"): (250, 0)},
}


def shape_topology(faults, roles: dict[str, str], topology) -> dict:
    links: dict[str, dict[str, Link]] = {node: {} for node in roles.values()}
    described = {}
    for (x, y), (rtt, loss) in topology.items():
        nx, ny = roles[x], roles[y]
        link = Link(delay_ms=rtt / 2, jitter_ms=rtt / 20, loss_pct=loss)
        links[nx][BASE_NODES[ny].ip] = link
        links[ny][BASE_NODES[nx].ip] = link
        described[f"{nx}<->{ny}"] = {"rtt_ms": rtt, "loss_pct": loss}
    for node, peers in links.items():
        faults.shape_links(BASE_NODES[node].container_name, peers)
    return described
