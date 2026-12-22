"""A member's REST API waits for a slow client as long as the primary's try of POST /failsafe lasts."""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


def _only(pattern: str, text: str) -> int:
    found = re.findall(pattern, text, re.MULTILINE)
    assert len(found) == 1, f"{pattern}: {found}"
    return int(found[0])


def test_the_handshake_limit_covers_a_try_of_the_primary():
    patches = "".join(p.read_text() for p in sorted((ROOT / "patches/patroni").glob("*.patch")))
    try_time = _only(r"^\+TRY_TIME = (\d+)$", patches)
    handshake = _only(r"^  handshake_timeout: (\d+)$", (ROOT / "patroni.yml.tpl").read_text())
    assert handshake >= try_time
