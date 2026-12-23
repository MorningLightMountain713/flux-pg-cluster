"""Commands run inside a member's container."""
from __future__ import annotations


def sh(cluster, node: str, script: str, user: str = "") -> str:
    """What ``script`` prints when ``sh`` runs it in ``node``, as the container's own user or as ``user``."""
    out = cluster._container(node).exec_run(["sh", "-c", script], user=user)
    return out.output.decode(errors="replace").strip()
