"""WAL positions."""
from __future__ import annotations


def lsn_to_int(text: str) -> int:
    """The position ``text``, as PostgreSQL prints it (``0/3000060``), in bytes."""
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)
