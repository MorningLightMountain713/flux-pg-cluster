"""Layer 3: the cluster's isolation under random faults, checked by Elle.

Ten workers (half through the proxy, half direct) run list-append transactions
at REPEATABLE READ while a nemesis injects one fault after another: the
primary killed, its postmaster killed, the primary partitioned from its peers,
a member paused. Afterwards the history goes to elle-cli, which must find it
snapshot-isolated: no acknowledged append lost or reordered, no read of a state
no serial order explains. The fault log is kept beside the history.

``--elle-seconds`` sets how long the faults run (default 300).
"""
from __future__ import annotations

import itertools
import random
import threading
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.elle import History, Worker, build_elle_image, ensure_table, run_elle
from tests.helpers.measure import node_for_member
from tests.helpers.timeline import RESULTS_DIR
from tests.helpers.workload import dsn

KEYS = 8


def _peers(node: str) -> list[str]:
    return [cfg.ip for name, cfg in BASE_NODES.items() if name != node]


class Nemesis(threading.Thread):
    def __init__(self, cluster, faults, stop: threading.Event, seed: int = 1) -> None:
        super().__init__(daemon=True)
        self.cluster, self.faults, self.stop_event = cluster, faults, stop
        self.rng = random.Random(seed)
        self.log: list[tuple[float, str]] = []

    def _note(self, what: str) -> None:
        self.log.append((time.time(), what))

    def run(self) -> None:
        while not self.stop_event.wait(self.rng.uniform(15, 30)):
            leader = self.cluster.get_leader()
            if not leader:
                continue
            node = node_for_member(leader)
            container = BASE_NODES[node].container_name
            fault = self.rng.choice(["kill", "postmaster", "partition", "pause"])
            self._note(f"{fault} {node}")
            try:
                if fault == "kill":
                    self.faults.kill(container)
                    self.stop_event.wait(30)
                    self.faults.start(container)
                elif fault == "postmaster":
                    self.faults.kill_postmaster(container)
                elif fault == "partition":
                    self.faults.partition(container, _peers(node))
                    self.stop_event.wait(40)
                    self.faults.heal(container)
                else:
                    victim = self.rng.choice(list(BASE_NODES))
                    self.faults.pause(BASE_NODES[victim].container_name)
                    self.stop_event.wait(20)
                    self.faults.unpause(BASE_NODES[victim].container_name)
            except Exception as exc:  # noqa: BLE001 - a fault on a member mid-restart
                self._note(f"fault error: {exc}")
            self._note("healed")

    def heal_all(self) -> None:
        for name, cfg in BASE_NODES.items():
            container = self.cluster._container(name)
            container.reload()
            if container.status == "paused":
                self.faults.unpause(cfg.container_name)
            elif container.status != "running":
                self.faults.start(cfg.container_name)
                continue
            self.faults.heal(cfg.container_name)


@pytest.mark.timeout(3600)
def test_history_is_snapshot_isolated_under_faults(cluster, faults, pg_password, request):
    seconds = int(request.config.getoption("--elle-seconds"))
    build_elle_image()
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    ips = [cfg.ip for cfg in BASE_NODES.values()]
    direct = dsn(ips, 5432, pg_password)
    proxied = dsn(ips, 5433, pg_password)
    ensure_table(direct)

    history, counter, stop = History(), itertools.count(1), threading.Event()
    workers = [Worker(p, proxied if p % 2 else direct, history, counter, KEYS, stop) for p in range(10)]
    nemesis = Nemesis(cluster, faults, stop)
    for w in workers:
        w.start()
    nemesis.start()
    try:
        time.sleep(seconds)
    finally:
        stop.set()
        nemesis.join(timeout=120)
        nemesis.heal_all()
        for w in workers:
            w.join(timeout=60)
    cluster.wait_for_healthy(expected_members=3, timeout=900)

    # Final reads, so every acknowledged append has a later read to be checked against.
    stop.clear()
    final = Worker(99999, direct, history, counter, KEYS, stop)
    for k in range(KEYS):
        txn = [("r", k, None)]
        history.record(final.process, "invoke", txn)
        history.record(final.process, "ok", final._run(txn))

    RESULTS_DIR.mkdir(exist_ok=True)
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    path = RESULTS_DIR / f"elle-{stamp}.edn"
    history.write(path)
    (RESULTS_DIR / f"elle-{stamp}-faults.txt").write_text("\n".join(f"{t:.3f} {w}" for t, w in nemesis.log) + "\n")
    valid, output = run_elle(path)
    print(f"\n[elle] {len(history)} operations, {len(nemesis.log) // 2} faults, valid={valid}\n{output}")
    assert valid, output
