"""One clock for a measured run: fault marks and every member's observed state.

``Timeline`` polls each member's Patroni API on a fixed interval and records a
transition whenever a member's role, state or timeline changes, or the member
stops or starts answering. Tests add marks (``fault``, ``healed``) on the same
clock (``time.time()`` on the runner), and ``report`` writes the whole run to
``test-results/``.
"""
from __future__ import annotations

import dataclasses
import json
import threading
import time
from pathlib import Path
from typing import Any, Optional

import requests

RESULTS_DIR = Path(__file__).resolve().parents[2] / "test-results"


class Timeline(threading.Thread):
    def __init__(self, members: dict[str, str], interval: float = 0.25) -> None:
        super().__init__(name="timeline", daemon=True)
        self.members = dict(members)
        self.interval = interval
        self.events: list[dict[str, Any]] = []
        self._last: dict[str, Optional[tuple]] = {}
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._session = requests.Session()
        self._session.verify = False

    def add_member(self, name: str, ip: str) -> None:
        with self._lock:
            self.members[name] = ip

    def mark(self, what: str, **detail: Any) -> float:
        now = time.time()
        with self._lock:
            self.events.append({"t": now, "kind": "mark", "what": what, **detail})
        return now

    def first(self, *, member: Optional[str] = None, after: float = 0.0, **match: Any) -> Optional[dict[str, Any]]:
        """The first observation after ``after`` whose fields equal ``match``."""
        with self._lock:
            for event in self.events:
                if event["t"] < after or event["kind"] != "member":
                    continue
                if member is not None and event["member"] != member:
                    continue
                if all(event.get(k) == v for k, v in match.items()):
                    return event
        return None

    def longest_with_two_down(self) -> float:
        """For how many seconds at most two members or more answered nothing at the same time."""
        down: set[str] = set()
        since, longest = None, 0.0
        with self._lock:
            for event in self.events:
                if event["kind"] != "member":
                    continue
                (down.discard if event["answering"] else down.add)(event["member"])
                if len(down) > 1:
                    since = event["t"] if since is None else since
                elif since is not None:
                    longest, since = max(longest, event["t"] - since), None
            if since is not None:
                longest = max(longest, time.time() - since)
        return longest

    def _observe(self, name: str, ip: str) -> Optional[tuple]:
        try:
            body = self._session.get(f"https://{ip}:8008/patroni", timeout=0.5).json()
        except Exception:  # noqa: BLE001
            return None
        return body.get("role"), body.get("state"), body.get("timeline")

    def run(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                members = dict(self.members)
            for name, ip in members.items():
                seen = self._observe(name, ip)
                if seen != self._last.get(name, ()):
                    self._last[name] = seen
                    event = {"t": time.time(), "kind": "member", "member": name, "answering": seen is not None}
                    if seen is not None:
                        event.update(role=seen[0], state=seen[1], timeline=seen[2])
                    with self._lock:
                        self.events.append(event)
            self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()
        self.join(timeout=10)

    def report(self, test_name: str, **extra: Any) -> Path:
        RESULTS_DIR.mkdir(exist_ok=True)
        path = RESULTS_DIR / f"{test_name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
        with self._lock:
            events = sorted(self.events, key=lambda e: e["t"])
        path.write_text(json.dumps({"test": test_name, "events": events, **_plain(extra)}, indent=1, default=str))
        return path


def _plain(value: Any) -> Any:
    if dataclasses.is_dataclass(value):
        return dataclasses.asdict(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value
