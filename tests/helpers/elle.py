"""List-append transactions recorded as a Jepsen history and checked by Elle.

Workers run small transactions over a handful of keys at REPEATABLE READ
(PostgreSQL's snapshot isolation): each appends a unique value to some keys and
reads others. Every operation is logged as an invoke and its completion (ok,
fail, or info when the outcome is unknown) in the EDN that elle-cli reads.
Elle then infers the transactions' dependency graph and reports any anomaly the
claimed model forbids: a lost or reordered append, a read that saw a state no
serial order explains, and so on.
"""
from __future__ import annotations

from contextlib import closing
import itertools
import os
import random
import subprocess
import threading
import time
from pathlib import Path

import psycopg2

TABLE = "elle_lists"
ELLE_IMAGE = "flux-pg-cluster-elle"
ELLE_DOCKERFILE = Path(__file__).resolve().parents[1] / "runner" / "Dockerfile.elle"


def build_elle_image() -> None:
    subprocess.run(["docker", "build", "-q", "-t", ELLE_IMAGE, "-f", str(ELLE_DOCKERFILE), str(ELLE_DOCKERFILE.parent)],
                   check=True, capture_output=True)


def ensure_table(conninfo: str) -> None:
    with closing(psycopg2.connect(conninfo)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE IF NOT EXISTS {TABLE} (k int PRIMARY KEY, v int[] NOT NULL DEFAULT '{{}}')")
            cur.execute(f"TRUNCATE {TABLE}")


def _edn_value(txn) -> str:
    ops = []
    for f, k, v in txn:
        if f == "append":
            ops.append(f"[:append {k} {v}]")
        elif v is None:
            ops.append(f"[:r {k} nil]")
        else:
            ops.append(f"[:r {k} [{' '.join(str(x) for x in v)}]]")
    return "[" + " ".join(ops) + "]"


class History:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._lines: list[str] = []
        self._index = itertools.count()
        self._t0 = time.monotonic_ns()

    def record(self, process: int, kind: str, txn) -> None:
        with self._lock:
            self._lines.append(
                "{:index %d :type :%s :process %d :time %d :f :txn :value %s}"
                % (next(self._index), kind, process, time.monotonic_ns() - self._t0, _edn_value(txn)))

    def write(self, path: Path) -> None:
        with self._lock:
            path.write_text("\n".join(self._lines) + "\n")

    def __len__(self) -> int:
        return len(self._lines)


class Keys:
    """The keys the workers share: ``active`` of them at a time, each replaced by
    a new one once it has been given ``appends`` appends. A read returns its
    key's whole list, so a list's length bounds what one read adds to the history."""

    def __init__(self, active: int, appends: int) -> None:
        self._lock = threading.Lock()
        self._appends = appends
        self._active = list(range(active))
        self._left = dict.fromkeys(self._active, appends)
        self._next = active

    def pick(self, rng: random.Random, append: bool) -> int:
        with self._lock:
            slot = rng.randrange(len(self._active))
            k = self._active[slot]
            if append:
                self._left[k] -= 1
                if self._left[k] == 0:
                    del self._left[k]
                    self._active[slot] = self._next
                    self._left[self._next] = self._appends
                    self._next += 1
            return k

    def used(self) -> range:
        """Every key handed out so far."""
        with self._lock:
            return range(self._next)


class Worker(threading.Thread):
    def __init__(self, process: int, conninfo: str, history: History, counter, keys: Keys, stop: threading.Event) -> None:
        super().__init__(daemon=True)
        self.process, self.conninfo, self.history, self.counter = process, conninfo, history, counter
        self.keys, self.stop_event = keys, stop
        self.rng = random.Random(process)
        self.conn = None

    def _txn(self):
        ops = []
        for _ in range(self.rng.randint(1, 4)):
            append = self.rng.random() < 0.5
            k = self.keys.pick(self.rng, append)
            ops.append(("append", k, next(self.counter)) if append else ("r", k, None))
        return ops

    def _run(self, txn):
        if self.conn is None or self.conn.closed:
            self.conn = psycopg2.connect(self.conninfo)
            self.conn.set_session(isolation_level="REPEATABLE READ")
        done = []
        with self.conn.cursor() as cur:
            for f, k, v in txn:
                if f == "append":
                    cur.execute(f"INSERT INTO {TABLE} (k, v) VALUES (%s, ARRAY[%s]) "
                                f"ON CONFLICT (k) DO UPDATE SET v = {TABLE}.v || %s", (k, v, v))
                    done.append((f, k, v))
                else:
                    cur.execute(f"SELECT v FROM {TABLE} WHERE k = %s", (k,))
                    row = cur.fetchone()
                    done.append((f, k, list(row[0]) if row else []))
        self.conn.commit()
        return done

    def run(self) -> None:
        while not self.stop_event.is_set():
            txn = self._txn()
            # A process with an unknown outcome is retired: Elle requires a
            # process never to have two operations in flight.
            self.history.record(self.process, "invoke", txn)
            try:
                done = self._run(txn)
                self.history.record(self.process, "ok", done)
            except psycopg2.errors.SerializationFailure:
                self._reset()
                self.history.record(self.process, "fail", txn)
            except psycopg2.OperationalError:
                # The commit may or may not have taken effect.
                self._reset()
                self.history.record(self.process, "info", txn)
                self.process += 1000
            except psycopg2.Error:
                self._reset()
                self.history.record(self.process, "fail", txn)
            time.sleep(0.02)

    def _reset(self) -> None:
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass
        self.conn = None


def run_elle(history_path: Path, model: str = "snapshot-isolation") -> tuple[bool, str]:
    """Check the history; returns (valid, elle-cli's output)."""
    out_dir = history_path.parent / (history_path.stem + "-elle")
    out_dir.mkdir(exist_ok=True)
    result = subprocess.run(
        # As the caller, whose directory this is: files of another user would stay when it is removed.
        ["docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp",
         "-v", f"{history_path.parent}:{history_path.parent}", ELLE_IMAGE,
         "--model", "list-append", "-c", model, "-d", str(out_dir), str(history_path)],
        capture_output=True, text=True)
    (out_dir / "elle-cli.txt").write_text(result.stdout + result.stderr)
    return result.returncode == 0, (result.stdout + result.stderr)[-4000:]
