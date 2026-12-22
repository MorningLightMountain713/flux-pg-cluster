"""A measured run: a workload and a timeline on one clock, written to test-results/.

    with MeasuredRun(cluster, pg_password, "kill-primary") as run:
        run.settle(10)
        run.timeline.mark("fault", action="docker kill", member=leader)
        ...
        run.wait_for_writes_after(t_fault, timeout=180)
    run.results   # per-writer RTO / RPO
    run.path      # the JSON report

Two writers run for the whole run: ``proxy`` connects through every base member's
primary-routing proxy (port 5433) and ``direct`` to every member's PostgreSQL
(port 5432); each takes the first host, in order, that accepts writes. ``first``
puts one member at the head of both lists; ``also`` adds the addresses of members
beyond the base three.
"""
from __future__ import annotations

import time
from typing import Optional

from tests.helpers.cluster import BASE_NODES, ClusterManager
from tests.helpers.timeline import Timeline
from tests.helpers.workload import Workload, WriterResult, dsn, ensure_table

PROXY_PORT = 5433
PG_PORT = 5432


def member_name(ip: str) -> str:
    return "node-" + ip.replace(".", "-")


def node_for_member(member: str) -> str:
    """The compose service name of the Patroni member ``member``."""
    ip = member.replace("node-", "").replace("-", ".")
    return next(name for name, cfg in BASE_NODES.items() if cfg.ip == ip)


class MeasuredRun:
    def __init__(self, cluster: ClusterManager, password: str, name: str, *, interval: float = 0.1,
                 first: Optional[str] = None, also: tuple[str, ...] = ()) -> None:
        self.cluster = cluster
        self.name = name
        ips = [*(cfg.ip for cfg in BASE_NODES.values()), *also]
        if first is not None:
            ips = [first] + [ip for ip in ips if ip != first]
        self.direct = dsn(ips, PG_PORT, password)
        ensure_table(self.direct)
        self.timeline = Timeline({member_name(ip): ip for ip in ips})
        self.workload = Workload({"proxy": dsn(ips, PROXY_PORT, password), "direct": self.direct}, interval)
        self.results: dict[str, WriterResult] = {}
        self.path = None
        self.extra: dict = {}

    def __enter__(self) -> "MeasuredRun":
        self.timeline.start()
        self.workload.start()
        self.timeline.mark("workload started")
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.timeline.mark("workload stopping")
        self.workload.stop()
        self.timeline.stop()
        try:
            self.results = self.workload.analyse(self.direct)
        finally:
            self.path = self.timeline.report(self.name, results=self.results, **self.extra)
        print(f"\n[{self.name}] report {self.path}")
        for result in self.results.values():
            print(f"[{self.name}] {result.writer}: rto={result.rto_seconds}s lost={len(result.lost)} "
                  f"acked={result.acknowledged}/{result.attempted} errors={result.errors}")

    def settle(self, seconds: float) -> None:
        time.sleep(seconds)

    def wait_for_writes_after(self, since: float, *, writers: Optional[list[str]] = None,
                              timeout: float = 300, steady: float = 2.0) -> float:
        """Wait until every named writer has written for ``steady`` seconds with no
        failure since its last failure after ``since``. Returns when the last
        writer got there. A fault that takes effect later than ``steady`` seconds
        after ``since`` needs its own wait first."""
        names = writers or list(self.workload.writers)
        deadline = time.time() + timeout
        while time.time() < deadline:
            done = []
            for name in names:
                ops = [op for op in self.workload.writers[name].ops if op.sent > since]
                failures = [op.sent for op in ops if not op.ok]
                after = max(failures) if failures else since
                run = [op for op in ops if op.sent > after]
                if run and all(op.ok for op in run) and run[-1].done - run[0].sent >= steady:
                    done.append(run[-1].done)
            if len(done) == len(names):
                return max(done)
            time.sleep(0.5)
        raise TimeoutError(f"writers {names} did not write steadily after the fault within {timeout}s")
