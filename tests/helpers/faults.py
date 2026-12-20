"""Faults injected into a member's network namespace and processes.

Network faults run ``tc`` and ``iptables`` from a short-lived helper container
that joins the member's network namespace with ``NET_ADMIN``; the rules stay on
the namespace after the helper exits. Shaping applies only to traffic towards
the named peers, so the runner's own connections (the client being measured)
are not shaped. ``netem`` shapes outgoing packets only: shape both ends of a
link for a symmetric RTT.
"""
from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

import docker

from tests.helpers.layout import DATA_DIR

TOOLS_IMAGE = "flux-pg-cluster-netns-tools"
TOOLS_DOCKERFILE = Path(__file__).resolve().parents[1] / "runner" / "Dockerfile.netns"
INTERFACE = "eth0"

KILL_POSTMASTER = f"kill -9 $(head -1 $({DATA_DIR})/postmaster.pid)"
STUCK_RECOVERY_WINDOW = 60
# Polls for PostgreSQL's startup process, SIGSTOPs it and prints its pid; exits 1 after
# STUCK_RECOVERY_WINDOW seconds. Anchored on the process title, so the polling shell, whose own
# command line holds the pattern, never matches.
STOP_NEXT_STARTUP_PROCESS = (
    f"(end=$(($(date +%s) + {STUCK_RECOVERY_WINDOW})); while [ $(date +%s) -lt $end ]; do "
    "p=$(pgrep -f '^postgres: .*startup') && kill -STOP $p && echo $p && exit 0; done; exit 1)"
)


def build_tools_image() -> None:
    subprocess.run(
        ["docker", "build", "-q", "-t", TOOLS_IMAGE, "-f", str(TOOLS_DOCKERFILE), str(TOOLS_DOCKERFILE.parent)],
        check=True, capture_output=True,
    )


@dataclass(frozen=True)
class Link:
    """netem parameters for traffic leaving a member towards its peers."""

    delay_ms: float = 0
    jitter_ms: float = 0
    loss_pct: float = 0
    rate_mbit: Optional[float] = None

    def netem(self) -> str:
        parts = ["netem"]
        if self.delay_ms:
            parts += ["delay", f"{self.delay_ms}ms"]
            if self.jitter_ms:
                parts += [f"{self.jitter_ms}ms", "distribution", "normal"]
        if self.loss_pct:
            parts += ["loss", f"{self.loss_pct}%"]
        if self.rate_mbit:
            parts += ["rate", f"{self.rate_mbit}mbit"]
        return " ".join(parts)


# Patroni's command line, as flux-agent patroni-start executes it.
PATRONI_COMMAND_LINE = "/opt/patroni/bin/python3 -m patroni /etc/patroni/patroni.yml"


class Faults:
    def __init__(self, docker_client: docker.DockerClient) -> None:
        self.docker = docker_client

    def _in_netns(self, container: str, script: str) -> str:
        return self.docker.containers.run(
            TOOLS_IMAGE, ["sh", "-ec", script],
            network_mode=f"container:{container}", cap_add=["NET_ADMIN"], remove=True,
        ).decode()

    def shape(self, container: str, peers: Iterable[str], link: Link) -> None:
        """Apply ``link`` to packets from ``container`` to each peer address."""
        lines = [
            f"tc qdisc del dev {INTERFACE} root 2>/dev/null || true",
            f"tc qdisc add dev {INTERFACE} root handle 1: prio bands 3 priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1",
            f"tc qdisc add dev {INTERFACE} parent 1:3 handle 30: {link.netem()}",
        ]
        lines += [f"tc filter add dev {INTERFACE} parent 1: protocol ip prio 1 u32 match ip dst {peer}/32 flowid 1:3" for peer in peers]
        self._in_netns(container, "\n".join(lines))

    def shape_links(self, container: str, links: dict[str, Link]) -> None:
        """Apply a Link of its own to packets from ``container`` to each peer.

        Each peer gets its own prio band and netem queue (prio allows 16 bands;
        the first two carry unshaped traffic)."""
        if len(links) > 14:
            raise ValueError("at most 14 shaped peers")
        bands = 2 + len(links)
        lines = [
            f"tc qdisc del dev {INTERFACE} root 2>/dev/null || true",
            f"tc qdisc add dev {INTERFACE} root handle 1: prio bands {bands} priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1",
        ]
        for i, (peer, link) in enumerate(links.items(), start=3):
            lines.append(f"tc qdisc add dev {INTERFACE} parent 1:{i} handle {i}0: {link.netem()}")
            lines.append(f"tc filter add dev {INTERFACE} parent 1: protocol ip prio 1 u32 match ip dst {peer}/32 flowid 1:{i}")
        self._in_netns(container, "\n".join(lines))

    def partition(self, container: str, peers: Iterable[str]) -> None:
        """Drop every packet between ``container`` and each peer, both directions."""
        lines = []
        for peer in peers:
            lines += [f"iptables -I INPUT -s {peer} -j DROP", f"iptables -I OUTPUT -d {peer} -j DROP"]
        self._in_netns(container, "\n".join(lines))

    def heal(self, container: str) -> None:
        """Remove every shaping rule and every partition from ``container``."""
        self._in_netns(container, "\n".join([
            f"tc qdisc del dev {INTERFACE} root 2>/dev/null || true",
            "iptables -F INPUT", "iptables -F OUTPUT",
        ]))

    def kill_postmaster(self, container: str) -> None:
        """SIGKILL PostgreSQL's postmaster; Patroni keeps running."""
        self.docker.containers.get(container).exec_run(["sh", "-c", KILL_POSTMASTER], user="postgres")

    def crash_with_stuck_recovery(self, container: str) -> str:
        """SIGKILL PostgreSQL's postmaster and SIGSTOP the startup process of the crash recovery
        Patroni starts next, so that recovery never finishes. Returns the stopped pid, for
        ``resume``; raises if no startup process appears within STUCK_RECOVERY_WINDOW seconds.

        The catch is armed before the kill: a small database recovers within milliseconds."""
        result = self.docker.containers.get(container).exec_run(
            ["sh", "-c", f"{STOP_NEXT_STARTUP_PROCESS} & catch=$!; {KILL_POSTMASTER}; wait $catch"],
            user="postgres",
        )
        pid = result.output.decode().strip()
        if result.exit_code != 0 or not pid.isdigit():
            raise RuntimeError(f"no startup process appeared in {container} within {STUCK_RECOVERY_WINDOW}s")
        return pid

    def freeze_patroni(self, container: str) -> str:
        """SIGSTOP Patroni (every thread of it); PostgreSQL keeps running. Returns its pid, for ``resume``.

        pgrep runs without a shell and matches the whole command line exactly, so it cannot match itself."""
        result = self.docker.containers.get(container).exec_run(["pgrep", "-fx", PATRONI_COMMAND_LINE])
        pid = result.output.decode().strip()
        if result.exit_code != 0 or not pid.isdigit():
            raise RuntimeError(f"no single Patroni process in {container}: {pid!r}")
        self.docker.containers.get(container).exec_run(["kill", "-STOP", pid])
        return pid

    def resume(self, container: str, pid: str) -> None:
        """SIGCONT a process ``crash_with_stuck_recovery`` or ``freeze_patroni`` stopped."""
        self.docker.containers.get(container).exec_run(["kill", "-CONT", pid], user="postgres")

    def kill(self, container: str) -> None:
        self.docker.containers.get(container).kill()

    def pause(self, container: str) -> None:
        self.docker.containers.get(container).pause()

    def unpause(self, container: str) -> None:
        self.docker.containers.get(container).unpause()

    def start(self, container: str) -> None:
        self.docker.containers.get(container).start()
