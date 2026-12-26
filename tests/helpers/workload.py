"""A client that writes a numbered row on a fixed tick and logs every outcome.

Each writer inserts ``(writer, seq)`` every ``interval`` seconds over its own
connection and records when each insert was sent and whether it was
acknowledged. After the cluster recovers, ``analyse`` reads the table back from
the primary:

- RTO is the longest time between two consecutive acknowledged inserts.
- RPO is the acknowledged inserts that are missing from the table.

Every timestamp is ``time.time()`` on the runner, the clock the timeline uses.
"""
from __future__ import annotations

from contextlib import closing
import threading
import time
from dataclasses import dataclass, field
from typing import Iterable, Optional

import psycopg2

TABLE = "harness_writes"


@dataclass
class Op:
    writer: str
    seq: int
    sent: float
    done: float
    ok: bool
    error: str = ""


def dsn(hosts: Iterable[str], port: int, password: str, *, dbname: str = "postgres") -> str:
    """A libpq DSN that tries every host in turn and accepts only a writable one."""
    hostlist = ",".join(hosts)
    return (
        f"host={hostlist} port={port} dbname={dbname} user=postgres password={password} "
        "sslmode=prefer connect_timeout=2 target_session_attrs=read-write "
        "keepalives=1 keepalives_idle=1 keepalives_interval=1 keepalives_count=2 "
        "tcp_user_timeout=3000 options='-c statement_timeout=2000'"
    )


def ensure_table(conninfo: str) -> None:
    with closing(psycopg2.connect(conninfo)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE TABLE IF NOT EXISTS {TABLE} ("
                "writer text NOT NULL, seq bigint NOT NULL, "
                "written_at timestamptz NOT NULL DEFAULT clock_timestamp(), "
                "PRIMARY KEY (writer, seq))"
            )
            cur.execute(f"TRUNCATE {TABLE}")


class Writer(threading.Thread):
    def __init__(self, name: str, conninfo: str, interval: float = 0.1) -> None:
        super().__init__(name=f"writer-{name}", daemon=True)
        self.writer = name
        self.conninfo = conninfo
        self.interval = interval
        self.ops: list[Op] = []
        self._stop = threading.Event()
        self._conn: Optional[psycopg2.extensions.connection] = None

    def stop(self) -> None:
        self._stop.set()

    def _connection(self):
        if self._conn is None or self._conn.closed:
            self._conn = psycopg2.connect(self.conninfo)
            self._conn.autocommit = True
        return self._conn

    def _drop(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
        self._conn = None

    def run(self) -> None:
        seq = 0
        next_tick = time.monotonic()
        while not self._stop.is_set():
            seq += 1
            sent = time.time()
            try:
                with self._connection().cursor() as cur:
                    cur.execute(f"INSERT INTO {TABLE} (writer, seq) VALUES (%s, %s)", (self.writer, seq))
                self.ops.append(Op(self.writer, seq, sent, time.time(), True))
            except Exception as exc:  # noqa: BLE001
                self.ops.append(Op(self.writer, seq, sent, time.time(), False, type(exc).__name__ + ": " + str(exc).strip()[:200]))
                self._drop()
            next_tick += self.interval
            delay = next_tick - time.monotonic()
            if delay > 0:
                self._stop.wait(delay)
            else:
                next_tick = time.monotonic()
        self._drop()


@dataclass
class WriterResult:
    writer: str
    attempted: int
    acknowledged: int
    failed: int
    lost: list[int]
    unacknowledged_present: int
    rto_seconds: float
    longest_gap: tuple[float, float]
    latency_p50_ms: float
    latency_p99_ms: float
    errors: dict[str, int] = field(default_factory=dict)
    error_samples: list[str] = field(default_factory=list)


class Workload:
    """Writers started together and analysed together."""

    def __init__(self, writers: dict[str, str], interval: float = 0.1) -> None:
        self.writers = {name: Writer(name, conninfo, interval) for name, conninfo in writers.items()}

    def start(self) -> "Workload":
        for writer in self.writers.values():
            writer.start()
        return self

    def stop(self) -> None:
        for writer in self.writers.values():
            writer.stop()
        for writer in self.writers.values():
            writer.join(timeout=30)

    def analyse(self, conninfo: str) -> dict[str, WriterResult]:
        with closing(psycopg2.connect(conninfo)) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT writer, seq FROM {TABLE}")
                present: dict[str, set[int]] = {}
                for writer, seq in cur.fetchall():
                    present.setdefault(writer, set()).add(seq)
        return {name: _analyse(writer.ops, present.get(name, set())) for name, writer in self.writers.items()}


def _analyse(ops: list[Op], present: set[int]) -> WriterResult:
    acked = [op for op in ops if op.ok]
    acked_seqs = {op.seq for op in acked}
    errors: dict[str, int] = {}
    samples: list[str] = []
    for op in ops:
        if not op.ok:
            key = op.error.split(":", 1)[0]
            errors[key] = errors.get(key, 0) + 1
            if op.error not in samples and len(samples) < 8:
                samples.append(op.error)
    latencies = sorted((op.done - op.sent) * 1000 for op in acked)
    gap, span = 0.0, (0.0, 0.0)
    for before, after in zip(acked, acked[1:]):
        if after.done - before.done > gap:
            gap, span = after.done - before.done, (before.done, after.done)
    return WriterResult(
        writer=ops[0].writer if ops else "",
        attempted=len(ops),
        acknowledged=len(acked),
        failed=len(ops) - len(acked),
        lost=sorted(acked_seqs - present),
        unacknowledged_present=len(present - acked_seqs),
        rto_seconds=round(gap, 3),
        longest_gap=span,
        latency_p50_ms=round(_percentile(latencies, 50), 1),
        latency_p99_ms=round(_percentile(latencies, 99), 1),
        errors=errors,
        error_samples=samples,
    )


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    return values[min(len(values) - 1, int(len(values) * pct / 100))]
