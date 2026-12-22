from __future__ import annotations

import time
from typing import Callable, TypeVar

T = TypeVar("T")


def wait_until(what: str, check: Callable[[], T], timeout: float = 180, every: float = 3) -> T:
    """What ``check`` returns once it is true; fails with ``what`` after ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while not (found := check()):
        assert time.monotonic() < deadline, f"{what} (waited {timeout:.0f} s)"
        time.sleep(every)
    return found
